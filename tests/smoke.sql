BEGIN;

DO $$
BEGIN
    IF current_setting('server_version_num')::integer / 10000 <> 18 THEN
        RAISE EXCEPTION 'Expected PostgreSQL 18, got %', current_setting('server_version');
    END IF;
END
$$;

CREATE TEMP TABLE smoke_provider (
    npi text NOT NULL,
    valid_period daterange NOT NULL,
    PRIMARY KEY (npi, valid_period WITHOUT OVERLAPS)
);

CREATE TEMP TABLE smoke_payment (
    npi text NOT NULL,
    payment_period daterange NOT NULL,
    CONSTRAINT smoke_payment_provider_fk
        FOREIGN KEY (npi, PERIOD payment_period)
        REFERENCES smoke_provider (npi, PERIOD valid_period)
        DEFERRABLE INITIALLY DEFERRED
);

INSERT INTO smoke_provider VALUES ('fixture-provider', '[2025-01-01,)');

DO $$
BEGIN
    BEGIN
        INSERT INTO smoke_provider VALUES ('fixture-provider', '[2025-02-01,)');
        RAISE EXCEPTION 'Expected overlapping provider periods to be rejected';
    EXCEPTION WHEN exclusion_violation OR unique_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO smoke_payment VALUES ('fixture-provider', '[2024-12-31,2025-01-01)');
        SET CONSTRAINTS smoke_payment_provider_fk IMMEDIATE;
        RAISE EXCEPTION 'Expected payment outside provider coverage to be rejected';
    EXCEPTION WHEN foreign_key_violation THEN
        NULL;
    END;
END
$$;

INSERT INTO smoke_payment VALUES ('fixture-provider', '[2025-06-01,2025-06-02)');
UPDATE smoke_provider
SET valid_period = '[2025-01-01,2025-06-01)'
WHERE npi = 'fixture-provider';
INSERT INTO smoke_provider VALUES ('fixture-provider', '[2025-06-01,)');
SET CONSTRAINTS smoke_payment_provider_fk IMMEDIATE;

ROLLBACK;
\echo PostgreSQL 18 temporal smoke test passed.
