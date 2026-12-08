# CMS NPPES modernization

A state-scoped PostgreSQL 18 ledger for CMS provider history and Open Payments. The project aims to answer which practice location and specialty a provider held on the date of a payment, whether the NPI was active that day, and whether an apparent disappearance was a deactivation or a move out of scope.

Phase 1 provides the PostgreSQL 18 environment and temporal schema. Phase 2 adds state-scoped NPPES V.2 provider ingestion. Phase 3 adds temporal practice locations, mailing addresses, and taxonomy and license records. Phase 4 loads CMS General Payments into the temporal fact and quarantine tables. See the [NPPES ingestion runbook](ingestion/README.md) and the [Open Payments runbook](ingestion/open-payments.md).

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

## Project design

- Stream NPPES V.2 full and weekly ZIP snapshots into PostgreSQL staging with psycopg COPY. The loader retains open provider NPIs in the filter to reconcile blank-state deactivations and out-of-scope moves.
- Store provider, practice-location, and taxonomy history in half-open `daterange` values. Use `WITHOUT OVERLAPS` for temporal keys, a `PERIOD` foreign key for payment-date coverage, and categorized quarantine for invalid or out-of-scope payments.
- Start with the CMS V.2 quickstart scoped to VA and then VA, MD, and DC. The baseline assumes the observed provider attributes from enumeration until the first observed change. Use the optional NBER replay for earlier observed history.
- Deliver fixture-backed ingestion and point-in-time queries first. Keep Rust FDW and Arrow Flight SQL experiments independent of the core milestone.

See the [architecture and dataset notes](docs/architecture.md).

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
| `tests/` | SQL smoke and temporal constraint tests. |
| `extensions/` | Optional Rust FDW and Arrow Flight SQL experiments. |
| `benchmarks/` | Controlled workloads and benchmark methodology. |
| `scripts/` | Local and Cloud environment commands. |
| `.github/` | Pull request template and space for CI workflows. |

## Contributing

If helping or forking, start from a bounded GitHub issue with an owner, dependencies, acceptance criteria, and expected checks. Use an isolated branch or worktree from the default branch and ask the repository owner to confirm the branch name after creation. Link the issue in the pull request and record the commands, results, schema or data impact, and any blockers. The planned merge gates require passing CI and human approval. Record material decisions and integration results in the linked issue or pull request.
