CREATE TABLE nppes_child_batch_log (
    batch_id BIGINT PRIMARY KEY REFERENCES ingest_batch_log (batch_id),
    location_rows_inserted BIGINT NOT NULL,
    location_rows_closed BIGINT NOT NULL,
    taxonomy_rows_inserted BIGINT NOT NULL,
    taxonomy_rows_closed BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE nppes_child_coverage_audit (
    correction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    dimension TEXT NOT NULL CHECK (dimension IN ('location', 'taxonomy')),
    npi CHAR(10) NOT NULL,
    prior_version JSONB NOT NULL
);

CREATE TABLE nppes_child_observation (
    npi CHAR(10) NOT NULL,
    observed_on DATE NOT NULL,
    batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    PRIMARY KEY (npi, observed_on)
);
