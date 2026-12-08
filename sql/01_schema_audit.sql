CREATE TABLE ingest_batch_log (
    batch_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_type TEXT NOT NULL CHECK (source_type IN (
        'NPPES_FULL', 'NPPES_INCREMENTAL', 'NPPES_DEACTIVATION', 'OPEN_PAYMENTS'
    )),
    as_of_date DATE NOT NULL,
    target_states TEXT[] NOT NULL,
    source_url TEXT,
    source_version TEXT,
    source_checksum_sha256 TEXT,
    rows_staged BIGINT NOT NULL DEFAULT 0,
    rows_inserted BIGINT NOT NULL DEFAULT 0,
    rows_scd1_patched BIGINT NOT NULL DEFAULT 0,
    rows_scd2_split BIGINT NOT NULL DEFAULT 0,
    rows_deactivated BIGINT NOT NULL DEFAULT 0,
    rows_moved_out BIGINT NOT NULL DEFAULT 0,
    duration_ms BIGINT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE provider_change_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    npi CHAR(10) NOT NULL,
    change_category TEXT NOT NULL,
    old_payload JSONB,
    new_payload JSONB,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
