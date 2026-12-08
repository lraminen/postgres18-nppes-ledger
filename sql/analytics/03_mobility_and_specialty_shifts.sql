-- A stored "previous" value can carry through multiple versions. Confirm each
-- change against its actual adjacent slice, so a later unrelated split is not a move.
WITH history AS (
    SELECT p.*,
           lag(p.valid_period) OVER timeline AS prior_period,
           lag(p.primary_practice_state) OVER timeline AS prior_state,
           lag(p.primary_taxonomy_code) OVER timeline AS prior_taxonomy
    FROM dim_provider AS p
    WINDOW timeline AS (PARTITION BY p.npi ORDER BY lower(p.valid_period) NULLS FIRST)
),
events AS (
    SELECT npi, lower(valid_period) AS changed_on, 'IN_SCOPE_CHANGE' AS event,
           prior_state AS from_state, primary_practice_state AS to_state,
           prior_taxonomy AS from_taxonomy, primary_taxonomy_code AS to_taxonomy,
           previous_practice_state, previous_primary_taxonomy_code,
           upper(prior_period) - lower(prior_period) AS prior_slice_days,
           prior_state IS NOT NULL AND primary_practice_state IS NOT NULL
               AND prior_state <> primary_practice_state AS interstate_move,
           prior_taxonomy IS DISTINCT FROM primary_taxonomy_code AS specialty_changed
    FROM history
    WHERE upper(prior_period) = lower(valid_period)
    UNION ALL
    -- Out-of-scope moves close the old slice and record the observed destination
    -- in the audit. The scoped ledger has no successor provider slice for them.
    SELECT npi, upper((new_payload ->> 'valid_period')::daterange), 'SCOPE_EXIT',
           (old_payload ->> 'primary_practice_state')::char(2),
           (new_payload ->> 'observed_state')::char(2),
           old_payload ->> 'primary_taxonomy_code', NULL,
           (old_payload ->> 'previous_practice_state')::char(2),
           old_payload ->> 'previous_primary_taxonomy_code',
           upper((new_payload ->> 'valid_period')::daterange)
               - lower((old_payload ->> 'valid_period')::daterange),
           (old_payload ->> 'primary_practice_state') <> (new_payload ->> 'observed_state'),
           NULL::boolean
    FROM provider_change_audit
    WHERE change_category = 'MOVED_OUT_OF_STATE'
)
SELECT *
FROM events
WHERE interstate_move OR specialty_changed OR event = 'SCOPE_EXIT'
ORDER BY changed_on, npi, event;
