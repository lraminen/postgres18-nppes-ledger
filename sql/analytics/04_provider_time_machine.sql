-- One normalized profile for the covered day, or zero rows during a coverage gap.
-- Child collections are independent to avoid multiplying locations, licenses or dollars.
CREATE OR REPLACE FUNCTION get_provider_as_of(target_npi char(10), target_date date)
RETURNS TABLE (
    npi char(10),
    as_of_date date,
    valid_period daterange,
    provider jsonb,
    locations jsonb,
    taxonomies jsonb,
    ytd_payment_count bigint,
    ytd_amount_usd numeric
)
LANGUAGE sql STABLE STRICT
AS $function$
    SELECT p.npi, target_date, p.valid_period, to_jsonb(p),
           coalesce(locations.rows, '[]'::jsonb), coalesce(taxonomies.rows, '[]'::jsonb),
           payments.payment_count, coalesce(payments.amount_usd, 0)
    FROM dim_provider AS p
    CROSS JOIN LATERAL (
        SELECT jsonb_agg(to_jsonb(l) ORDER BY l.location_role, l.address_hash) AS rows
        FROM dim_provider_location AS l
        WHERE l.npi = p.npi AND l.valid_period @> target_date
    ) AS locations
    CROSS JOIN LATERAL (
        SELECT jsonb_agg(to_jsonb(t) - 'license_state_key'
                         ORDER BY t.is_primary DESC NULLS LAST, t.taxonomy_code, t.license_state_key) AS rows
        FROM dim_provider_taxonomy AS t
        WHERE t.npi = p.npi AND t.valid_period @> target_date
    ) AS taxonomies
    CROSS JOIN LATERAL (
        SELECT count(*) AS payment_count, sum(f.amount_usd) AS amount_usd
        FROM fact_open_payment AS f
        WHERE f.npi = p.npi
          AND f.payment_date >= target_date - (extract(doy FROM target_date)::integer - 1)
          AND f.payment_date <= target_date
    ) AS payments
    WHERE p.npi = target_npi AND isfinite(target_date) AND p.valid_period @> target_date;
$function$;
