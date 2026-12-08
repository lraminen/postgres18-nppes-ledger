CREATE TABLE fact_open_payment (
    record_id BIGINT PRIMARY KEY,
    npi CHAR(10) NOT NULL,
    payment_date DATE NOT NULL CHECK (isfinite(payment_date)),
    payment_period DATERANGE GENERATED ALWAYS AS (
        daterange(payment_date, payment_date + 1, '[)')
    ) STORED NOT NULL,
    program_year SMALLINT NOT NULL,
    manufacturer_id TEXT,
    manufacturer_name TEXT NOT NULL,
    amount_usd NUMERIC(12, 2) NOT NULL,
    payment_nature TEXT,
    payment_form TEXT,
    product_category TEXT,
    product_name TEXT,
    recipient_state_reported CHAR(2),
    dispute_status TEXT,
    source_batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    CONSTRAINT fk_payment_provider_temporal
        FOREIGN KEY (npi, PERIOD payment_period)
        REFERENCES dim_provider (npi, PERIOD valid_period)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE INDEX idx_fact_payment_npi_date ON fact_open_payment (npi, payment_date);

CREATE TABLE fact_open_payment_quarantine (
    quarantine_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    record_id BIGINT,
    npi TEXT,
    payment_date DATE,
    rejection_reason TEXT NOT NULL CHECK (rejection_reason IN (
        'UNKNOWN_NPI', 'PRE_ENUMERATION', 'POST_DEACTIVATION', 'OUT_OF_SCOPE_GAP',
        'TEMPORAL_FK_VIOLATION'
    )),
    source_payload JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
