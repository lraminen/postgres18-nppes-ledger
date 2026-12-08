-- All taxonomy slots describe the active main-file provider observation.
WITH closed AS (
    UPDATE dim_provider_taxonomy AS d
    SET valid_period = daterange(lower(d.valid_period), %(as_of)s, '[)'),
        source_batch_id = %(batch_id)s
    FROM pg_temp.nppes_provider_stage AS p
    WHERE d.npi = p.npi AND p.computed_status = 'ACTIVE'
        AND d.valid_period @> %(as_of)s::date
        AND NOT EXISTS (
            SELECT FROM pg_temp.nppes_taxonomy_stage AS s
            WHERE s.npi = d.npi AND s.taxonomy_code = d.taxonomy_code
                AND coalesce(s.license_state::text, '') = d.license_state_key
                AND ROW(s.is_primary, s.license_number)
                    IS NOT DISTINCT FROM ROW(d.is_primary, d.license_number)
        )
    RETURNING d.npi, d.taxonomy_code, d.license_state_key, upper(d.valid_period) AS end_date
), inserted AS (
    INSERT INTO dim_provider_taxonomy (
        npi, taxonomy_code, is_primary, license_number, license_state, source_batch_id, valid_period
    )
    SELECT s.npi, s.taxonomy_code, s.is_primary, s.license_number, s.license_state, %(batch_id)s,
        daterange(greatest(lower(w.valid_period), c.end_date), upper(w.valid_period), '[)')
    FROM pg_temp.nppes_taxonomy_stage AS s
    JOIN pg_temp.nppes_child_windows AS w USING (npi)
    LEFT JOIN closed AS c
        ON c.npi = s.npi AND c.taxonomy_code = s.taxonomy_code
        AND c.license_state_key = coalesce(s.license_state::text, '')
    WHERE c.npi IS NOT NULL OR NOT EXISTS (
        SELECT FROM dim_provider_taxonomy AS d
        WHERE d.npi = s.npi AND d.taxonomy_code = s.taxonomy_code
            AND d.license_state_key = coalesce(s.license_state::text, '')
            AND d.valid_period && w.valid_period
    )
    RETURNING 1
)
SELECT (SELECT count(*) FROM inserted) AS rows_inserted,
       (SELECT count(*) FROM closed) AS rows_closed;
