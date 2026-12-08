-- Reconcile rows present in the archive. Full snapshots also run the absence
-- reconciliation in merge_provider_full.sql within the same transaction.
WITH incoming AS (
    SELECT s.*, b.batch_id, b.as_of_date,
        CASE
            WHEN %(baseline)s THEN
                CASE WHEN s.computed_status = 'ACTIVE' AND s.deactivation_date < s.reactivation_date
                    THEN greatest(s.enumeration_date, s.reactivation_date)
                    ELSE coalesce(s.enumeration_date, b.as_of_date) END
            WHEN s.computed_status = 'ACTIVE' AND s.deactivation_date < s.reactivation_date
                AND EXISTS (
                    SELECT FROM dim_provider AS history
                    WHERE history.npi = s.npi AND upper(history.valid_period) = s.deactivation_date
                        AND history.deactivation_date = s.deactivation_date
                ) AND NOT EXISTS (
                    SELECT FROM dim_provider AS history
                    WHERE history.npi = s.npi AND NOT upper_inf(history.valid_period)
                        AND upper(history.valid_period) > s.reactivation_date
                ) THEN s.reactivation_date
            ELSE b.as_of_date
        END AS first_day
    FROM pg_temp.nppes_provider_stage AS s
    CROSS JOIN ingest_batch_log AS b
    WHERE b.batch_id = %(batch_id)s
),
merged AS (
    MERGE INTO dim_provider AS tgt
    USING incoming AS src
    ON tgt.npi = src.npi AND upper_inf(tgt.valid_period)
    WHEN MATCHED AND src.deactivation_date < src.reactivation_date
        AND lower(tgt.valid_period) < src.deactivation_date
        AND ROW(tgt.deactivation_date, tgt.reactivation_date)
            IS DISTINCT FROM ROW(src.deactivation_date, src.reactivation_date)
    THEN UPDATE SET
        valid_period = daterange(lower(tgt.valid_period), src.deactivation_date, '[)'),
        deactivation_date = src.deactivation_date,
        source_batch_id = src.batch_id
    WHEN MATCHED AND (
        src.computed_status <> 'ACTIVE'
        OR ROW(tgt.entity_type_code, tgt.primary_practice_state,
               tgt.primary_taxonomy_code, tgt.is_sole_proprietor)
            IS DISTINCT FROM
           ROW(src.entity_type_code, src.primary_practice_state,
               src.primary_taxonomy_code, src.is_sole_proprietor)
    ) THEN UPDATE SET
        valid_period = daterange(lower(tgt.valid_period),
            CASE WHEN src.computed_status = 'DEACTIVATED' THEN src.deactivation_date
                ELSE src.as_of_date END, '[)'),
        deactivation_date = CASE WHEN src.computed_status = 'DEACTIVATED' THEN src.deactivation_date
            ELSE tgt.deactivation_date END,
        source_batch_id = src.batch_id
    WHEN MATCHED AND (
        ROW(tgt.legal_name, tgt.doing_business_as, tgt.credential_text,
            tgt.enumeration_date, tgt.deactivation_date, tgt.reactivation_date)
            IS DISTINCT FROM
        ROW(src.legal_name, src.doing_business_as, src.credential_text,
            src.enumeration_date, src.deactivation_date, src.reactivation_date)
    ) THEN UPDATE SET
        legal_name = src.legal_name,
        doing_business_as = src.doing_business_as,
        credential_text = src.credential_text,
        enumeration_date = src.enumeration_date,
        deactivation_date = src.deactivation_date,
        reactivation_date = src.reactivation_date,
        source_batch_id = src.batch_id
    WHEN NOT MATCHED AND (
        src.computed_status = 'ACTIVE'
        OR (%(baseline)s AND src.computed_status = 'DEACTIVATED'
            AND src.primary_practice_state IS NOT NULL
            AND src.enumeration_date < src.deactivation_date)
    ) THEN INSERT (
        npi, entity_type_code, legal_name, doing_business_as, credential_text,
        provider_status, primary_practice_state, primary_taxonomy_code,
        is_sole_proprietor, enumeration_date, deactivation_date, reactivation_date,
        source_batch_id, valid_period
    ) VALUES (
        src.npi, src.entity_type_code, src.legal_name, src.doing_business_as,
        src.credential_text, 'ACTIVE', src.primary_practice_state, src.primary_taxonomy_code,
        src.is_sole_proprietor, src.enumeration_date, src.deactivation_date,
        src.reactivation_date, src.batch_id,
        daterange(src.first_day, CASE WHEN src.computed_status = 'DEACTIVATED'
            THEN src.deactivation_date END, '[)')
    )
    RETURNING WITH (OLD AS o, NEW AS n)
        src.*, o.primary_practice_state AS prior_state,
        o.primary_taxonomy_code AS prior_taxonomy,
        o.previous_practice_state AS saved_previous_state,
        o.previous_primary_taxonomy_code AS saved_previous_taxonomy,
        CASE WHEN upper(n.valid_period) = src.deactivation_date
                AND src.deactivation_date < src.reactivation_date THEN src.reactivation_date
            ELSE src.as_of_date END AS next_day,
        to_jsonb(o) AS old_payload, to_jsonb(n) AS merged_payload,
        CASE
            WHEN src.computed_status <> 'ACTIVE' THEN src.computed_status
            WHEN merge_action() = 'INSERT' THEN 'NEW_PROVIDER'
            WHEN o.valid_period <> n.valid_period THEN 'SCD2_SPLIT'
            ELSE 'SCD1_PATCH'
        END AS category
),
new_versions AS (
    INSERT INTO dim_provider AS d (
        npi, entity_type_code, legal_name, doing_business_as, credential_text,
        provider_status, primary_practice_state, primary_taxonomy_code,
        is_sole_proprietor, previous_primary_taxonomy_code, previous_practice_state,
        last_major_change_date, enumeration_date, deactivation_date,
        reactivation_date, source_batch_id, valid_period
    )
    SELECT npi, entity_type_code, legal_name, doing_business_as, credential_text,
        'ACTIVE', primary_practice_state, primary_taxonomy_code, is_sole_proprietor,
        CASE WHEN prior_taxonomy IS DISTINCT FROM primary_taxonomy_code
            THEN prior_taxonomy ELSE saved_previous_taxonomy END,
        CASE WHEN prior_state IS DISTINCT FROM primary_practice_state
            THEN prior_state ELSE saved_previous_state END,
        next_day, enumeration_date, deactivation_date, reactivation_date,
        batch_id, daterange(next_day, NULL, '[)')
    FROM merged
    WHERE category = 'SCD2_SPLIT'
    RETURNING d.npi, to_jsonb(d) AS payload
),
baseline_history AS (
    INSERT INTO dim_provider (
        npi, entity_type_code, legal_name, doing_business_as, credential_text,
        provider_status, primary_practice_state, primary_taxonomy_code,
        is_sole_proprietor, enumeration_date, deactivation_date, source_batch_id, valid_period
    )
    SELECT npi, entity_type_code, legal_name, doing_business_as, credential_text,
        'ACTIVE', primary_practice_state, primary_taxonomy_code,
        is_sole_proprietor, enumeration_date, deactivation_date, batch_id,
        daterange(enumeration_date, deactivation_date, '[)')
    FROM merged
    WHERE %(baseline)s AND category = 'NEW_PROVIDER'
        AND enumeration_date < deactivation_date AND deactivation_date < reactivation_date
    RETURNING npi, valid_period
),
audit AS (
    INSERT INTO provider_change_audit (batch_id, npi, change_category, old_payload, new_payload)
    SELECT m.batch_id, m.npi, m.category, m.old_payload,
        CASE WHEN m.category IN ('DEACTIVATED', 'MOVED_OUT_OF_STATE') THEN
            m.merged_payload || jsonb_build_object(
                'observed_status', m.computed_status,
                'observed_state', m.primary_practice_state,
                'observed_deactivation_date', m.deactivation_date
            )
        WHEN h.npi IS NOT NULL THEN
            m.merged_payload || jsonb_build_object('prior_valid_period', h.valid_period)
        ELSE coalesce(v.payload, m.merged_payload) END
    FROM merged AS m
    LEFT JOIN new_versions AS v USING (npi)
    LEFT JOIN baseline_history AS h USING (npi)
    RETURNING change_category
)
SELECT change_category, count(*) FROM audit GROUP BY change_category;
