# Benchmarks

Load the [official NPPES archives](../ingestion/README.md) and the [2025 CMS General Payments bulk CSV](../ingestion/open-payments.md) into two separate PostgreSQL 18 databases, one scoped to VA and one to VA, MD and DC. Use the same monthly archive and three weekly archives for both. Keep the original monthly ZIP and raw payment CSV outside Git.

Run from the repository root with the libpq connection settings from the ingestion runbook. Set `PGDATABASE` to the corresponding loaded database and unset `NPPES_DATABASE_URL` if it overrides those settings. The example database names are `phase5_va` and `phase5_corridor`.

```sh
export PYTHONPATH=src
archive=data/NPPES_Data_Dissemination_November_2026_V2.zip
PGDATABASE=phase5_va uv run --no-sync python benchmarks/run_benchmarks.py \
  --states VA --nppes-archive "$archive" > data/bench-va.json
PGDATABASE=phase5_corridor uv run --no-sync python benchmarks/run_benchmarks.py \
  --states VA,MD,DC --nppes-archive "$archive" > data/bench-corridor.json
```

- **NPPES streaming.** The runner verifies the original monthly ZIP against the initial load receipt, then runs the loader's staging function in a temporary workspace. The timer covers decompression, normalization, provider and child COPY, and construction of the child stage. It excludes download, checksum, and reconciliation. Peak RSS covers the Linux Python client process. The original load receipts also report end-to-end database load durations.
- **Active-provider matching.** Resolve the latest weekly batch's changed NPIs against open provider ranges. Run the same join with and without the partial NPI B-tree on a temporary copy of the provider keys. The copy retains the temporal GiST primary key. The audit-derived set represents changed NPIs and omits staged no-ops.
- **Full-snapshot absence.** Exercise `MERGE ... WHEN NOT MATCHED BY SOURCE` using the initial snapshot's covered NPI set against the last replay's provider versions. The runner measures the absence branch in isolation at 4 MB and 64 MB of `work_mem`. Each execution updates a temporary marker in a freshly rebuilt target.
- **Point-in-time joins.** Join the same year's payments to equivalent temporary provider-history projections. The GiST projection uses `valid_period @> payment_date`. The B-tree projection uses `payment_date >= valid_from AND payment_date < valid_to` and maps an open end to PostgreSQL's date infinity. Check both counts and amounts against the source facts before timing.

The runner records PostgreSQL settings, source checksums, row counts and complete `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` plans. It disables JIT and parallel query so both point-in-time projections run under the same planner constraints. By default, one warm-up precedes three measured executions per workload. The report includes all three timings and their median. Run both scopes on the same idle machine and record hardware, cache state and any setting changes alongside the results.
