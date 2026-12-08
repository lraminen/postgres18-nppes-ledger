-- Run in a single transaction. Serialize concurrent bootstrap attempts for this database.
SELECT pg_advisory_xact_lock(18, 1);

CREATE TABLE IF NOT EXISTS nppes_schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

SELECT NOT EXISTS (
    SELECT FROM nppes_schema_migrations WHERE version = 1
) AS apply_phase_one
\gset

\if :apply_phase_one
    \ir ../00_extensions.sql
    \ir ../01_schema_audit.sql
    \ir ../02_schema_dimensions.sql
    \ir ../03_schema_facts.sql
    \ir ../04_schema_staging.sql
    INSERT INTO nppes_schema_migrations (version) VALUES (1);
\else
    \echo Phase 1 schema is already applied.
\endif

SELECT NOT EXISTS (
    SELECT FROM nppes_schema_migrations WHERE version = 2
) AS apply_child_batch_log
\gset

\if :apply_child_batch_log
    \ir ../05_schema_child_batches.sql
    INSERT INTO nppes_schema_migrations (version) VALUES (2);
\endif

SELECT NOT EXISTS (
    SELECT FROM nppes_schema_migrations WHERE version = 3
) AS apply_open_payment_batch_log
\gset

\if :apply_open_payment_batch_log
    \ir ../06_schema_open_payment_batches.sql
    INSERT INTO nppes_schema_migrations (version) VALUES (3);
\endif

SELECT NOT EXISTS (
    SELECT FROM nppes_schema_migrations WHERE version = 4
) AS apply_provider_time_machine
\gset

\if :apply_provider_time_machine
    \ir ../analytics/04_provider_time_machine.sql
    INSERT INTO nppes_schema_migrations (version) VALUES (4);
\endif
