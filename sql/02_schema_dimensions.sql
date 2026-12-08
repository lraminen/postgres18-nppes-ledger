CREATE TABLE dim_provider (
    npi CHAR(10) NOT NULL,
    entity_type_code SMALLINT,
    legal_name TEXT,
    doing_business_as TEXT,
    credential_text TEXT,
    provider_status TEXT NOT NULL CHECK (provider_status IN (
        'ACTIVE', 'DEACTIVATED', 'MOVED_OUT_OF_STATE', 'MISSING_FROM_FULL'
    )),
    primary_practice_state CHAR(2),
    primary_taxonomy_code TEXT,
    is_sole_proprietor BOOLEAN,
    previous_primary_taxonomy_code TEXT,
    previous_practice_state CHAR(2),
    last_major_change_date DATE,
    enumeration_date DATE,
    deactivation_date DATE,
    reactivation_date DATE,
    source_batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    valid_period DATERANGE NOT NULL,
    CONSTRAINT dim_provider_pk PRIMARY KEY (npi, valid_period WITHOUT OVERLAPS)
);

CREATE INDEX idx_dim_provider_active_npi ON dim_provider (npi)
    WHERE upper_inf(valid_period);

CREATE TABLE dim_provider_location (
    npi CHAR(10) NOT NULL,
    location_role TEXT NOT NULL CHECK (location_role IN (
        'PRIMARY_PRACTICE', 'SECONDARY_PRACTICE', 'MAILING'
    )),
    address_hash TEXT NOT NULL,
    address_line_1 TEXT,
    address_line_2 TEXT,
    city TEXT,
    state CHAR(2),
    postal_code TEXT,
    country_code CHAR(2),
    phone TEXT,
    source_batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    valid_period DATERANGE NOT NULL,
    CONSTRAINT dim_provider_location_pk
        PRIMARY KEY (npi, location_role, address_hash, valid_period WITHOUT OVERLAPS)
);

CREATE TABLE dim_provider_taxonomy (
    npi CHAR(10) NOT NULL,
    taxonomy_code TEXT NOT NULL,
    is_primary BOOLEAN,
    license_number TEXT,
    license_state CHAR(2),
    -- A missing license state is a single identity for temporal overlap checks.
    license_state_key TEXT GENERATED ALWAYS AS (coalesce(license_state::text, '')) STORED,
    source_batch_id BIGINT NOT NULL REFERENCES ingest_batch_log (batch_id),
    valid_period DATERANGE NOT NULL,
    CONSTRAINT dim_provider_taxonomy_pk
        PRIMARY KEY (npi, taxonomy_code, license_state_key, valid_period WITHOUT OVERLAPS)
);
