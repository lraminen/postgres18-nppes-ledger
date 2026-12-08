# CMS NPPES modernization

A state-scoped PostgreSQL 18 ledger for CMS provider history and Open Payments. The project aims to answer which practice location and specialty a provider held on the date of a payment, whether the NPI was active that day, and whether an apparent disappearance was a deactivation or a move out of scope.

The ledger ingests state-scoped NPPES V.2 provider, location, and taxonomy history. It loads CMS General Payments into temporal fact and quarantine tables. The analytics queries use those tables to attribute payments, audit anomalies, and reconstruct provider profiles. [NPPES ingestion runbook](ingestion/README.md) · [Open Payments runbook](ingestion/open-payments.md)

## Local setup

Use Bash, GNU Make, Docker with Compose v2, and [uv](https://docs.astral.sh/uv/getting-started/installation/) with Python 3.12. Run from the repository root.

```sh
make up && make test-constraints
make db-down
```

| Command | What it does |
| --- | --- |
| `make setup` | Syncs Python dependencies from `uv.lock` and creates `.env` from `.env.example` with a generated local password on first run. |
| `make up` | Runs setup, waits for PostgreSQL, and applies pending migrations. |
| `make db-up` | Starts PostgreSQL 18.7 and waits for the service health check. |
| `make migrate` | Applies pending migrations in a single transaction and records their versions. Existing bootstrap volumes retain their data. |
| `make test-constraints` | Checks overlap rejection, payment-date coverage, and deferred range splits against the migrated tables. Synthetic fixtures roll back at the end. |
| `make test` | Runs the original PostgreSQL 18 smoke test using temporary tables. |
| `make db-down` | Stops and removes the Compose containers. The named PostgreSQL volume persists. |

PostgreSQL listens on `127.0.0.1:55432` by default. Set `POSTGRES_PORT` in `.env` for a different local port. PostgreSQL applies `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` when it initializes an empty volume. Keep `.env` out of Git.

The commands also work in Codex Cloud when the environment exposes Docker and Compose. If Docker is unavailable there, validate the database on a local PostgreSQL 18 instance or in CI, and record the environment and commands in the handoff.

## Architecture

```mermaid
flowchart LR
    NPPES["CMS NPPES monthly and weekly ZIPs"] --> Stage["State filter and COPY staging"]
    Stage --> Provider["Temporal provider history"]
    Stage --> Children["Temporal locations and taxonomies"]
    Stage --> Audit["Batch receipts and change audit"]
    CMS["CMS Open Payments API or CSV"] --> Loader["Scoped payment loader"]
    Provider --> Loader
    Loader --> Facts["Accepted payments with PERIOD foreign key"]
    Loader --> Quarantine["Quarantine and reasons"]
    Loader --> Audit
    Provider --> Analytics["Point-in-time analytics"]
    Children --> Analytics
    Facts --> Analytics
    Quarantine --> Analytics
    Audit --> Analytics
```

- Stream NPPES V.2 full and weekly ZIP snapshots into PostgreSQL staging with psycopg COPY. The loader retains open provider NPIs in the filter to reconcile blank-state deactivations and out-of-scope moves.
- Store provider, practice-location, and taxonomy history in half-open `daterange` values. Use `WITHOUT OVERLAPS` for temporal keys, a `PERIOD` foreign key for payment-date coverage, and categorized quarantine for invalid or out-of-scope payments.
- Use the CMS V.2 quickstart to compare a single-state Virginia ledger with a VA, MD, and DC ledger.

See the [architecture and dataset notes](docs/architecture.md).

## Analytics

After applying migrations and loading a scoped ledger, export the reports with `psql -X -v ON_ERROR_STOP=1 --csv -f sql/analytics/<file>` using the same libpq settings as the loaders.

| Script | Result |
| --- | --- |
| [Payment attribution](sql/analytics/01_as_of_payment_attribution.sql) | One row per accepted payment, with historical practice city and specialty on its payment date, current coverage, and drift. Drift is blank without current coverage or, for addresses, without both locations. |
| [Quarantine and deactivation](sql/analytics/02_quarantine_and_deactivation_audit.sql) | Counts by payment batch and rejection reason, followed by accepted payments in the 30 calendar days before an NPI deactivation. |
| [Mobility and specialty](sql/analytics/03_mobility_and_specialty_shifts.sql) | Interstate and taxonomy changes between adjacent covered slices, plus out-of-scope moves recorded by the audit. A return after a coverage gap has no inferred migration path. |
| [Provider time machine](sql/analytics/04_provider_time_machine.sql) | Installs `get_provider_as_of(npi, date)` through `make migrate`. Each covered date returns provider identity, active locations and taxonomies, and accepted calendar-year-to-date payment totals. Dates outside coverage return zero rows. |

```sql
SELECT npi, as_of_date, provider ->> 'primary_practice_state' AS state,
       ytd_payment_count, ytd_amount_usd
FROM get_provider_as_of('1538763081', DATE '2025-01-09');
```

The baseline projects first-observed attributes back to enumeration. Point-in-time results represent the state-scoped ledger's covered history. A payment covered by the native `PERIOD` foreign key can still have missing child data. The attribution query keeps it and leaves the practice city blank. The time machine aggregates locations, taxonomies and payments independently to keep payment counts and amounts stable when a provider has multiple child rows.

### Virginia output

These rows came from the November 2026 NPPES replay and the full official 2025 General Payments load. Current attributes reflect the ledger after the weekly archive ending November 22, 2026.

| CMS record ID | Payment date | Amount | Practice city at payment | Current practice city | Primary taxonomy at payment | Current primary taxonomy |
| --- | --- | ---: | --- | --- | --- | --- |
| 1188437475 | 2025-05-01 | $22.14 | Petersburg | Chesterfield | `363LF0000X` | `363LF0000X` |
| 1238587234 | 2025-12-15 | $15.11 | Fairfax | Dulles | `367A00000X` | `367A00000X` |
| 1242117527 | 2025-01-09 | $56.86 | Virginia Beach | Virginia Beach | `363A00000X` | `363AS0400X` |

The time machine query above returns one covered profile in VA with one year-to-date payment totaling $56.86. Across the Virginia release, 376,956 payments passed temporal coverage and 20,946 went to quarantine. The largest category was `UNKNOWN_NPI` with 20,669 rows. [Virginia load reconciliation](ingestion/open-payments.md#virginia-validation)

The compliance report flagged 14 payment and deactivation pairs in the 30 days before an NPI deactivation. The mobility report found 149 scope exits and 150 primary taxonomy changes between adjacent covered slices.

## Testing and benchmarks

GitHub Actions runs migrations, SQL smoke and constraint checks, and pytest against the pinned PostgreSQL 18.7 image. The Virginia fixture combines selected public payment fields with matching practice fields. The tests supply synthetic values for the remaining input fields and run without downloading CMS files. [CMS 2025 bulk release](ingestion/open-payments.md) · [CMS November 16–22, 2026 NPPES weekly archive](https://download.cms.gov/nppes/NPPES_Data_Dissemination_111626_112226_Weekly_V2.zip)

The benchmark runner captures ingestion throughput and query plans for each state scope. [Benchmark commands and methodology](benchmarks/README.md) · [Measured results](benchmarks/results.md)

```mermaid
xychart-beta
    title "500-payment attribution workload"
    x-axis ["VA range", "VA bounds", "Corridor range", "Corridor bounds"]
    y-axis "Median execution time (ms)" 0 --> 60
    bar [37.80, 4.08, 25.04, 56.07]
```

PostgreSQL probed the temporal GiST key for the 500-payment range queries and chose hash joins for full-year attribution. The partial B-tree sped up weekly open-provider lookups in both scopes. Increasing `work_mem` from 4 MB to 64 MB eliminated hash spill in the full-snapshot absence workload. [Plans and buffer counts](benchmarks/results.md#streaming-and-postgresql-plans)

## Repository layout

| Path | Purpose |
| --- | --- |
| `docs/` | Architecture, dataset provenance, decisions, and contributor notes. |
| `sql/00_extensions.sql`–`sql/06_schema_open_payment_batches.sql` | Ordered extension, audit, dimension, fact, and staging SQL. |
| `sql/migrations/` | Transactional migration entry point. |
| `sql/merges/` | Full and incremental reconciliation and validated payment-load SQL. |
| `sql/analytics/` | Point-in-time attribution, compliance, mobility, and timeline queries. |
| `src/nppes_ledger/` | Python CLI, downloaders, streaming loaders, and database code. |
| `ingestion/` | Dataset-specific ingestion and replay notes. |
| `tests/` | SQL smoke tests, temporal constraints, and pytest coverage for ingestion and analytics. |
| `extensions/` | Optional Rust FDW and Arrow Flight SQL experiments. |
| `benchmarks/` | Controlled workloads and benchmark methodology. |
| `scripts/` | Local and Cloud environment commands. |
| `.github/` | PostgreSQL 18 CI workflow and pull request template. |

## Contributing

If helping or forking, start from a bounded GitHub issue with an owner, dependencies, acceptance criteria, and expected checks. Use an isolated branch or worktree from the default branch and ask the repository owner to confirm the branch name after creation. Link the issue in the pull request and record the commands, results, schema or data impact, and any blockers. The planned merge gates require passing CI and human approval. Record material decisions and integration results in the linked issue or pull request.
