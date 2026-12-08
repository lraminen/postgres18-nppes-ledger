-- Each source row has one disposition. Payload is deliberately excluded from
-- business identity: archive metadata and formatting can change between files.
WITH normalized AS MATERIALIZED (
    SELECT s.*,
        CASE WHEN s.npi ~ '^[0-9]{10}$' THEN s.npi::char(10) END AS valid_npi,
        ROW(s.npi, s.payment_date, s.program_year, s.manufacturer_id,
            s.manufacturer_name, s.amount_usd, s.payment_nature, s.payment_form,
            s.product_category, s.product_name, s.recipient_state_reported,
            s.dispute_status) AS payment_identity
    FROM pg_temp.nppes_open_payment_stage AS s
), identities AS (
    SELECT record_id, count(DISTINCT payment_identity) AS variants
    FROM normalized WHERE record_id IS NOT NULL
    GROUP BY record_id
), checked AS MATERIALIZED (
    SELECT s.*, i.variants,
        f.record_id IS NOT NULL AS fact_exists,
        ROW(s.npi, s.payment_date, s.program_year, s.manufacturer_id,
            s.manufacturer_name, s.amount_usd, s.payment_nature, s.payment_form,
            s.product_category, s.product_name, s.recipient_state_reported,
            s.dispute_status) IS NOT DISTINCT FROM
        ROW(f.npi::text, f.payment_date, f.program_year, f.manufacturer_id,
            f.manufacturer_name, f.amount_usd, f.payment_nature, f.payment_form,
            f.product_category, f.product_name, f.recipient_state_reported,
            f.dispute_status) AS matches_fact,
        CASE WHEN s.record_id IS NULL OR s.record_id <= 0
            OR s.payment_date IS NULL OR NOT isfinite(s.payment_date)
            OR s.program_year IS NULL OR s.program_year <> %(year)s
            OR extract(year FROM s.payment_date) <> s.program_year
            OR s.manufacturer_name IS NULL OR btrim(s.manufacturer_name) = ''
            OR s.amount_usd IS NULL OR s.amount_usd::text = 'NaN'
            OR (s.recipient_state_reported IS NOT NULL
                AND s.recipient_state_reported::text !~ '^[A-Z]{2}$')
            THEN true ELSE false END AS invalid_payment
    FROM normalized AS s
    LEFT JOIN identities AS i USING (record_id)
    LEFT JOIN fact_open_payment AS f USING (record_id)
), candidate_dates AS MATERIALIZED (
    SELECT DISTINCT valid_npi, payment_date
    FROM checked
    WHERE NOT invalid_payment AND valid_npi IS NOT NULL
        AND NOT fact_exists AND variants = 1
), temporal AS MATERIALIZED (
    SELECT c.valid_npi, c.payment_date,
        EXISTS (SELECT FROM dim_provider AS d
                WHERE d.npi = c.valid_npi AND d.valid_period @> c.payment_date) AS covered,
        h.earliest_enumeration, h.has_provider, h.known_inactive,
        p.deactivation_date = p.end_date AS closed_by_deactivation
    FROM candidate_dates AS c
    CROSS JOIN LATERAL (
        SELECT min(d.enumeration_date) FILTER (WHERE isfinite(d.enumeration_date)) AS earliest_enumeration,
               count(*) > 0 AS has_provider,
               bool_or(d.deactivation_date <= c.payment_date
                   AND c.payment_date < d.reactivation_date) AS known_inactive
        FROM dim_provider AS d WHERE d.npi = c.valid_npi
    ) AS h
    LEFT JOIN LATERAL (
        SELECT upper(d.valid_period) AS end_date, d.deactivation_date
        FROM dim_provider AS d
        WHERE d.npi = c.valid_npi AND NOT upper_inf(d.valid_period)
            AND upper(d.valid_period) <= c.payment_date
        ORDER BY upper(d.valid_period) DESC
        LIMIT 1
    ) AS p ON true
), classified AS MATERIALIZED (
    SELECT c.*,
        CASE
            WHEN c.fact_exists AND c.matches_fact THEN 'DUPLICATE'
            WHEN c.fact_exists OR (c.record_id IS NOT NULL AND c.variants > 1)
                THEN 'DUPLICATE_RECORD'
            WHEN c.invalid_payment THEN 'INVALID_PAYMENT'
            WHEN c.valid_npi IS NULL OR NOT t.has_provider THEN 'UNKNOWN_NPI'
            WHEN t.covered THEN 'INSERT'
            WHEN c.payment_date < t.earliest_enumeration THEN 'PRE_ENUMERATION'
            WHEN t.closed_by_deactivation OR t.known_inactive THEN 'POST_DEACTIVATION'
            ELSE 'OUT_OF_SCOPE_GAP'
        END AS disposition
    FROM checked AS c
    LEFT JOIN temporal AS t ON t.valid_npi = c.valid_npi AND t.payment_date = c.payment_date
), ranked AS MATERIALIZED (
    SELECT c.*, row_number() OVER (PARTITION BY record_id ORDER BY stage_id) AS record_rank
    FROM classified AS c
), inserted AS (
    INSERT INTO fact_open_payment (
        record_id, npi, payment_date, program_year, manufacturer_id, manufacturer_name,
        amount_usd, payment_nature, payment_form, product_category, product_name,
        recipient_state_reported, dispute_status, source_batch_id
    )
    SELECT record_id, valid_npi, payment_date, program_year, manufacturer_id, manufacturer_name,
        amount_usd, payment_nature, payment_form, product_category, product_name,
        recipient_state_reported, dispute_status, %(batch_id)s
    FROM ranked WHERE disposition = 'INSERT' AND record_rank = 1
    RETURNING 1
), quarantined AS (
    INSERT INTO fact_open_payment_quarantine (
        source_batch_id, record_id, npi, payment_date, rejection_reason, source_payload
    )
    SELECT %(batch_id)s, record_id, npi, payment_date, disposition, source_payload
    FROM ranked WHERE disposition NOT IN ('INSERT', 'DUPLICATE')
    RETURNING 1
)
SELECT (SELECT count(*) FROM inserted) AS rows_inserted,
       (SELECT count(*) FROM quarantined) AS rows_quarantined,
       (SELECT count(*) FROM ranked
        WHERE disposition = 'DUPLICATE' OR (disposition = 'INSERT' AND record_rank > 1)) AS rows_duplicates;
