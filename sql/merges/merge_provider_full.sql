-- A weekly delta says nothing about omitted NPIs. Only a full archive
-- may close a provider that was absent from the scoped staging set.
WITH missing AS (
    MERGE INTO dim_provider AS tgt
    USING pg_temp.nppes_provider_stage AS src
    ON tgt.npi = src.npi AND upper_inf(tgt.valid_period)
    WHEN NOT MATCHED BY SOURCE AND upper_inf(tgt.valid_period) THEN
        UPDATE SET valid_period = daterange(lower(tgt.valid_period), %(as_of)s, '[)'),
            source_batch_id = %(batch_id)s
    RETURNING WITH (OLD AS o, NEW AS n)
        n.npi, to_jsonb(o) AS old_payload,
        to_jsonb(n) || '{"observed_status": "MISSING_FROM_FULL"}'::jsonb AS new_payload
),
audit AS (
    INSERT INTO provider_change_audit (batch_id, npi, change_category, old_payload, new_payload)
    SELECT %(batch_id)s, npi, 'MISSING_FROM_FULL', old_payload, new_payload
    FROM missing
    RETURNING change_category
)
SELECT change_category, count(*) FROM audit GROUP BY change_category;
