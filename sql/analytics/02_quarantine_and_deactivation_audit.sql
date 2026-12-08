-- Count loader dispositions by release batch. A record ID can occur in multiple batches.
SELECT q.source_batch_id, b.program_year, q.rejection_reason, count(*) AS quarantined_rows
FROM fact_open_payment_quarantine AS q
LEFT JOIN open_payment_batch_log AS b ON b.batch_id = q.source_batch_id
GROUP BY q.source_batch_id, b.program_year, q.rejection_reason
ORDER BY q.source_batch_id, quarantined_rows DESC, q.rejection_reason;

-- An NPI deactivation closes coverage on the recorded end date.
-- Include payments exactly 30 days before it and exclude the deactivation date.
SELECT f.record_id, f.npi, f.program_year, f.payment_date, f.amount_usd,
       p.deactivation_date AS npi_deactivation_date,
       p.deactivation_date - f.payment_date AS days_before_deactivation
FROM dim_provider AS p
JOIN fact_open_payment AS f ON f.npi = p.npi
    AND f.payment_date >= p.deactivation_date - 30
    AND f.payment_date < p.deactivation_date
WHERE upper(p.valid_period) = p.deactivation_date
ORDER BY p.deactivation_date, f.record_id;
