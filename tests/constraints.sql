BEGIN;

-- These identifiers are synthetic. Explicit IDs keep fixture inserts from advancing sequences.
INSERT INTO ingest_batch_log (batch_id, source_type, as_of_date, target_states)
OVERRIDING SYSTEM VALUE
VALUES (-1, 'NPPES_FULL', '2025-04-01', ARRAY['VA', 'MD']),
       (-2, 'OPEN_PAYMENTS', '2025-12-31', ARRAY['VA', 'MD']);

INSERT INTO dim_provider (npi, provider_status, source_batch_id, valid_period)
VALUES ('0000000001', 'ACTIVE', -1, '[2025-01-01,2025-03-01)'),
       ('0000000001', 'ACTIVE', -1, '[2025-04-01,)');

CREATE FUNCTION pg_temp.expect_constraint(
    description TEXT, statement TEXT, expected_state TEXT, expected_constraint TEXT
) RETURNS VOID
LANGUAGE plpgsql AS $$
DECLARE
    actual_constraint TEXT;
BEGIN
    EXECUTE statement;
    RAISE EXCEPTION 'Expected rejection: %', description;
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS actual_constraint = CONSTRAINT_NAME;
    IF SQLSTATE <> expected_state OR actual_constraint IS DISTINCT FROM expected_constraint THEN
        RAISE;
    END IF;
    RAISE NOTICE 'PASS: %', description;
END
$$;

DO $$
BEGIN
    PERFORM pg_temp.expect_constraint('overlapping provider periods', $sql$
        INSERT INTO dim_provider (npi, provider_status, source_batch_id, valid_period)
        VALUES ('0000000001', 'ACTIVE', -1, '[2025-02-28,2025-03-02)')
    $sql$, '23P01', 'dim_provider_pk');
END
$$;

INSERT INTO dim_provider_location (
    npi, location_role, address_hash, source_batch_id, valid_period
) VALUES ('0000000001', 'PRIMARY_PRACTICE', 'fixture-address', -1, '[2025-01-01,2025-03-01)');

DO $$
BEGIN
    PERFORM pg_temp.expect_constraint('overlapping periods for one address', $sql$
        INSERT INTO dim_provider_location (
            npi, location_role, address_hash, source_batch_id, valid_period
        ) VALUES ('0000000001', 'PRIMARY_PRACTICE', 'fixture-address', -1, '[2025-02-01,)')
    $sql$, '23P01', 'dim_provider_location_pk');
END
$$;

INSERT INTO dim_provider_taxonomy (
    npi, taxonomy_code, license_state, source_batch_id, valid_period
) VALUES ('0000000001', '207Q00000X', 'VA', -1, '[2025-01-01,2025-03-01)'),
         ('0000000001', '207Q00000X', 'MD', -1, '[2025-01-01,2025-03-01)'),
         ('0000000001', '207Q00000X', NULL, -1, '[2025-01-01,2025-03-01)');
\echo PASS: taxonomy periods may coincide across license states

DO $$
BEGIN
    PERFORM pg_temp.expect_constraint('overlapping taxonomy periods when license state is missing', $sql$
        INSERT INTO dim_provider_taxonomy (
            npi, taxonomy_code, license_state, source_batch_id, valid_period
        ) VALUES ('0000000001', '207Q00000X', NULL, -1, '[2025-02-01,)')
    $sql$, '23P01', 'dim_provider_taxonomy_pk');
END
$$;

INSERT INTO fact_open_payment (
    record_id, npi, payment_date, program_year, manufacturer_name, amount_usd, source_batch_id
) VALUES (-1, '0000000001', '2025-01-01', 2025, 'Synthetic manufacturer', 1.00, -2),
         (-2, '0000000001', '2025-02-28', 2025, 'Synthetic manufacturer', 1.00, -2),
         (-3, '0000000001', '2025-04-01', 2025, 'Synthetic manufacturer', 1.00, -2),
         (-4, '0000000001', '2025-06-01', 2025, 'Synthetic manufacturer', 1.00, -2);

-- A 1 June payment loses coverage between the two statements. Force the same deferred
-- checks used at commit once the replacement range is present, then roll back the fixtures.
UPDATE dim_provider
SET valid_period = '[2025-04-01,2025-06-01)'
WHERE npi = '0000000001' AND valid_period = '[2025-04-01,)'::daterange;

INSERT INTO dim_provider (npi, provider_status, source_batch_id, valid_period)
VALUES ('0000000001', 'ACTIVE', -1, '[2025-06-01,)');

SET CONSTRAINTS fk_payment_provider_temporal IMMEDIATE;
\echo PASS: payments on the first and last covered days and on reactivation
\echo PASS: deferred payment coverage survives an atomic split at the payment date

DO $$
DECLARE
    payment_insert CONSTANT TEXT := $sql$
        INSERT INTO fact_open_payment (
            record_id, npi, payment_date, program_year, manufacturer_name, amount_usd, source_batch_id
        ) VALUES (-99, %L, %L, 2025, 'Synthetic manufacturer', 1.00, -2)
    $sql$;
BEGIN
    PERFORM pg_temp.expect_constraint(
        'payment before enumeration',
        format(payment_insert, '0000000001', '2024-12-31'), '23503', 'fk_payment_provider_temporal'
    );
    PERFORM pg_temp.expect_constraint(
        'payment on the excluded deactivation date',
        format(payment_insert, '0000000001', '2025-03-01'), '23503', 'fk_payment_provider_temporal'
    );
    PERFORM pg_temp.expect_constraint(
        'payment inside the reactivation gap',
        format(payment_insert, '0000000001', '2025-03-31'), '23503', 'fk_payment_provider_temporal'
    );
    PERFORM pg_temp.expect_constraint(
        'payment for an unknown NPI on a covered date',
        format(payment_insert, '0000000002', '2025-02-28'), '23503', 'fk_payment_provider_temporal'
    );
END
$$;

ROLLBACK;
\echo Temporal constraints: 10 checks passed.
