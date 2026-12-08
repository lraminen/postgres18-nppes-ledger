-- Active main-file observations are authoritative for primary and mailing
-- addresses. A present secondary file supplies each observed NPI's secondary set.
WITH closed AS (
    UPDATE dim_provider_location AS d
    SET valid_period = daterange(lower(d.valid_period), %(as_of)s, '[)'),
        source_batch_id = %(batch_id)s
    FROM pg_temp.nppes_provider_stage AS p
    WHERE d.npi = p.npi AND p.computed_status = 'ACTIVE'
        AND d.valid_period @> %(as_of)s::date
        AND (d.location_role <> 'SECONDARY_PRACTICE' OR %(secondary_available)s)
        AND NOT EXISTS (
            SELECT FROM pg_temp.nppes_location_stage AS s
            WHERE s.npi = d.npi AND s.location_role = d.location_role
                AND s.address_hash = d.address_hash
                AND ROW(s.address_line_1, s.address_line_2, s.city, s.state,
                        s.postal_code, s.country_code, s.phone)
                    IS NOT DISTINCT FROM
                    ROW(d.address_line_1, d.address_line_2, d.city, d.state,
                        d.postal_code, d.country_code, d.phone)
        )
    RETURNING d.npi, d.location_role, d.address_hash, upper(d.valid_period) AS end_date
), inserted AS (
    INSERT INTO dim_provider_location (
        npi, location_role, address_hash, address_line_1, address_line_2,
        city, state, postal_code, country_code, phone, source_batch_id, valid_period
    )
    SELECT s.npi, s.location_role, s.address_hash, s.address_line_1, s.address_line_2,
        s.city, s.state, s.postal_code, s.country_code, s.phone, %(batch_id)s,
        daterange(greatest(lower(w.valid_period), c.end_date), upper(w.valid_period), '[)')
    FROM pg_temp.nppes_location_stage AS s
    JOIN pg_temp.nppes_child_windows AS w USING (npi)
    LEFT JOIN closed AS c USING (npi, location_role, address_hash)
    WHERE c.npi IS NOT NULL OR NOT EXISTS (
        SELECT FROM dim_provider_location AS d
        WHERE d.npi = s.npi AND d.location_role = s.location_role
            AND d.address_hash = s.address_hash AND d.valid_period && w.valid_period
    )
    RETURNING 1
)
SELECT (SELECT count(*) FROM inserted) AS rows_inserted,
       (SELECT count(*) FROM closed) AS rows_closed;
