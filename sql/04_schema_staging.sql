-- Normalized COPY inputs. Indexes and fact constraints belong on the target tables.
CREATE UNLOGGED TABLE stg_provider (
    npi CHAR(10) NOT NULL,
    entity_type_code SMALLINT,
    legal_name TEXT,
    doing_business_as TEXT,
    credential_text TEXT,
    primary_practice_state CHAR(2),
    primary_taxonomy_code TEXT,
    is_sole_proprietor BOOLEAN,
    enumeration_date DATE,
    last_update_date DATE,
    deactivation_date DATE,
    reactivation_date DATE,
    computed_status TEXT
);

CREATE UNLOGGED TABLE stg_provider_location (
    npi CHAR(10) NOT NULL,
    location_role TEXT NOT NULL,
    address_hash TEXT NOT NULL,
    address_line_1 TEXT,
    address_line_2 TEXT,
    city TEXT,
    state CHAR(2),
    postal_code TEXT,
    country_code CHAR(2),
    phone TEXT
);

CREATE UNLOGGED TABLE stg_provider_taxonomy (
    npi CHAR(10) NOT NULL,
    taxonomy_code TEXT NOT NULL,
    is_primary BOOLEAN,
    license_number TEXT,
    license_state CHAR(2)
);

CREATE UNLOGGED TABLE stg_open_payment (
    record_id BIGINT,
    npi TEXT,
    payment_date DATE,
    program_year SMALLINT,
    manufacturer_id TEXT,
    manufacturer_name TEXT,
    amount_usd NUMERIC(12, 2),
    payment_nature TEXT,
    payment_form TEXT,
    product_category TEXT,
    product_name TEXT,
    recipient_state_reported CHAR(2),
    dispute_status TEXT,
    source_payload JSONB NOT NULL
);
