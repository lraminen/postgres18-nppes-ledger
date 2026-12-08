ALTER TABLE fact_open_payment_quarantine
    DROP CONSTRAINT fact_open_payment_quarantine_rejection_reason_check,
    ADD CONSTRAINT fact_open_payment_quarantine_rejection_reason_check CHECK (rejection_reason IN (
        'UNKNOWN_NPI', 'PRE_ENUMERATION', 'POST_DEACTIVATION', 'OUT_OF_SCOPE_GAP',
        'TEMPORAL_FK_VIOLATION', 'INVALID_PAYMENT', 'DUPLICATE_RECORD'
    ));

CREATE TABLE open_payment_batch_log (
    batch_id BIGINT PRIMARY KEY REFERENCES ingest_batch_log (batch_id),
    program_year SMALLINT NOT NULL,
    rows_quarantined BIGINT NOT NULL CHECK (rows_quarantined >= 0),
    rows_duplicates BIGINT NOT NULL CHECK (rows_duplicates >= 0)
);

CREATE INDEX idx_open_payment_quarantine_batch_reason
    ON fact_open_payment_quarantine (source_batch_id, rejection_reason);
