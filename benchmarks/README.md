# Benchmarks

Load the official NPPES archives and the 2025 CMS General Payments bulk CSV into two separate PostgreSQL 18 databases, one scoped to VA and one to VA, MD and DC. Use the same monthly archive and three weekly archives for both. Keep the original monthly ZIP and raw payment CSV outside Git. [NPPES ingestion](../ingestion/README.md) · [Open Payments ingestion](../ingestion/open-payments.md)

To create both benchmark databases on the local Compose service, run `make up` and then run the following from the repository root.

```sh
for database in phase5_va phase5_corridor; do
  docker compose exec -T db sh -ec '
    export PGPASSWORD="$POSTGRES_PASSWORD"
    createdb -h 127.0.0.1 -U "$POSTGRES_USER" "$1"
    psql -X -h 127.0.0.1 -U "$POSTGRES_USER" -d "$1" -v ON_ERROR_STOP=1 \
      -1 -f /opt/nppes/sql/migrations/apply.sql
  ' sh "$database"
done
```

Use the libpq settings from the ingestion runbook. Set `PGDATABASE=phase5_va` and `--states VA` for the first load, then `PGDATABASE=phase5_corridor` and `--states VA,MD,DC` for the second. Use the same scope for NPPES and Open Payments within each database. Unset `NPPES_DATABASE_URL` if it overrides those settings. After loading, run the benchmarks from the repository root.

```sh
export PYTHONPATH=src
archive=data/NPPES_Data_Dissemination_November_2026_V2.zip
PGDATABASE=phase5_va uv run --no-sync python benchmarks/run_benchmarks.py \
  --states VA --nppes-archive "$archive" > data/bench-va.json
PGDATABASE=phase5_corridor uv run --no-sync python benchmarks/run_benchmarks.py \
  --states VA,MD,DC --nppes-archive "$archive" > data/bench-corridor.json
```

- **NPPES streaming.** The runner verifies the original monthly ZIP against the initial load receipt, then runs the loader's staging function in a temporary workspace. The timer covers decompression, normalization, provider and child COPY, and construction of the child stage. It excludes download, checksum, and reconciliation. Peak RSS covers the Python client process. The original load receipts also report end-to-end database load durations.
- **Active-provider matching.** Resolve the latest weekly batch's changed NPIs against open provider ranges. Run the same join with and without the partial NPI B-tree on a temporary copy of the provider keys. The copy retains the temporal GiST primary key. The audit-derived set represents changed NPIs and omits staged no-ops.
- **Full-snapshot absence.** Exercise `MERGE ... WHEN NOT MATCHED BY SOURCE` using the initial snapshot's covered NPI set against the last replay's provider versions. The runner measures the absence branch in isolation at 4 MB and 64 MB of `work_mem`. Each execution updates a temporary marker in a freshly rebuilt target.
- **Point-in-time joins.** Join the same year's payments to equivalent temporary provider-history projections, both for the entire year and for its first 500 facts by CMS record ID. The GiST projection uses `valid_period @> payment_date`. The B-tree projection uses `payment_date >= valid_from AND payment_date < valid_to` and maps unbounded endpoints to PostgreSQL's negative and positive date infinity. Check both counts and amounts against the source facts before timing. The planner can choose an index probe for the selective query and a scan for the full year.

The runner records PostgreSQL settings, source checksums, row counts and complete `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plans. It disables JIT and parallel query so both point-in-time projections run under the same planner constraints. By default, one warm-up precedes three measured executions per workload. The report includes all three timings and their median. Run both scopes on the same idle machine and record hardware, cache state and any setting changes alongside the results.
