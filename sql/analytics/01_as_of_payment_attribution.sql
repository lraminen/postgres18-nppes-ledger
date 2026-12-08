-- One row per accepted payment. Historical attributes follow the ledger's observed history.
SELECT f.record_id, f.npi, f.payment_date, f.program_year, f.amount_usd,
       f.recipient_state_reported,
       p.legal_name, p.primary_practice_state AS payment_practice_state,
       payment_location.city AS payment_practice_city,
       p.primary_taxonomy_code AS payment_primary_taxonomy,
       current_provider.npi IS NOT NULL AS currently_covered,
       current_provider.primary_practice_state AS current_practice_state,
       current_location.city AS current_practice_city,
       current_provider.primary_taxonomy_code AS current_primary_taxonomy,
       CASE WHEN current_provider.npi IS NOT NULL THEN
           p.primary_practice_state IS DISTINCT FROM current_provider.primary_practice_state
       END AS practice_state_changed,
       CASE WHEN payment_location.address_hash IS NOT NULL AND current_location.address_hash IS NOT NULL THEN
           payment_location.address_hash <> current_location.address_hash
       END AS practice_address_changed,
       CASE WHEN current_provider.npi IS NOT NULL THEN
           p.primary_taxonomy_code IS DISTINCT FROM current_provider.primary_taxonomy_code
       END AS primary_taxonomy_changed
FROM fact_open_payment AS f
JOIN dim_provider AS p ON p.npi = f.npi AND p.valid_period @> f.payment_date
LEFT JOIN dim_provider AS current_provider
    ON current_provider.npi = f.npi AND current_provider.valid_period @> CURRENT_DATE
LEFT JOIN LATERAL (
    SELECT l.city, l.address_hash
    FROM dim_provider_location AS l
    WHERE l.npi = f.npi AND l.location_role = 'PRIMARY_PRACTICE'
      AND l.valid_period @> f.payment_date
    ORDER BY lower(l.valid_period) DESC NULLS LAST, l.address_hash
    LIMIT 1
) AS payment_location ON true
LEFT JOIN LATERAL (
    SELECT l.city, l.address_hash
    FROM dim_provider_location AS l
    WHERE l.npi = current_provider.npi AND l.location_role = 'PRIMARY_PRACTICE'
      AND l.valid_period @> CURRENT_DATE
    ORDER BY lower(l.valid_period) DESC NULLS LAST, l.address_hash
    LIMIT 1
) AS current_location ON true
ORDER BY f.record_id;
