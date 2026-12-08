# CMS NPPES modernization

A state-scoped PostgreSQL 18 ledger for CMS provider history and Open Payments. The project aims to answer which practice location and specialty a provider held on the date of a payment, whether the NPI was active that day, and whether an apparent disappearance was a deactivation or a move out of scope.

The bootstrap includes a pinned PostgreSQL container, a locked Python environment, the bundled `btree_gist` extension migration, and a database smoke test. Domain migrations, data loaders, payment analytics, and benchmarks are planned work.

## Local setup

Use Bash, GNU Make, Docker with Compose v2, and [uv](https://docs.astral.sh/uv/getting-started/installation/) with Python 3.12. Run from the repository root.

```sh
make setup
make db-up
make migrate
make test
make db-down
```

| Command | What it does |
| --- | --- |
| `make setup` | Syncs Python dependencies from `uv.lock` and creates `.env` from `.env.example` with a generated local password on first run. |
| `make db-up` | Starts PostgreSQL 18.7 and waits for the service health check. |
| `make migrate` | Applies the idempotent `btree_gist` bootstrap migration to the Compose database. |
| `make test` | Checks PostgreSQL 18, rejects invalid temporal records, and verifies a deferred temporal foreign key across an atomic range split. The fixture runs inside a rolled-back transaction. |
| `make db-down` | Stops and removes the Compose containers. The named PostgreSQL volume persists. |

PostgreSQL listens on `127.0.0.1:55432` by default. Set `POSTGRES_PORT` in `.env` for a different local port. PostgreSQL applies `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` when it initializes an empty volume. Keep `.env` out of Git.

The commands also work in Codex Cloud when the environment exposes Docker and Compose. If Docker is unavailable there, validate the database on a local PostgreSQL 18 instance or in CI, and record the environment and commands in the handoff.

## Project design

- Stream NPPES V.2 full and weekly ZIP snapshots into PostgreSQL staging with psycopg COPY. Retain already-tracked NPIs in the filter so blank-state deactivations and interstate moves can be reconciled correctly.
- Store provider, practice-location, and taxonomy history in half-open `daterange` values. Use `WITHOUT OVERLAPS` for temporal keys, a `PERIOD` foreign key for payment-date coverage, and categorized quarantine for invalid or out-of-scope payments.
- Start with the CMS V.2 quickstart scoped to VA and then VA, MD, and DC. The baseline assumes the observed provider attributes from enumeration until the first observed change. Use the optional NBER replay for earlier observed history.
- Deliver fixture-backed ingestion and point-in-time queries first. Keep Rust FDW and Arrow Flight SQL experiments independent of the core milestone.

See the [architecture and dataset notes](docs/architecture.md).

## Repository layout

| Path | Purpose |
| --- | --- |
| `docs/` | Architecture, dataset provenance, decisions, and contributor notes. |
| `sql/migrations/` | Ordered schema migrations. |
| `sql/merges/` | Full and incremental reconciliation and validated payment-load SQL. |
| `sql/analytics/` | Point-in-time attribution, compliance, mobility, and timeline queries. |
| `src/nppes_ledger/` | Python CLI, downloaders, streaming loaders, and database code. |
| `ingestion/` | Dataset-specific ingestion and replay notes. |
| `tests/` | SQL smoke checks and planned ingestion and temporal regression tests. |
| `extensions/` | Optional Rust FDW and Arrow Flight SQL experiments. |
| `benchmarks/` | Controlled workloads and benchmark methodology. |
| `scripts/` | Local and Cloud environment commands. |
| `.github/` | Pull request template and space for CI workflows. |

## Contributing

If helping or forking, start from a bounded GitHub issue with an owner, dependencies, acceptance criteria, and expected checks. Use an isolated branch or worktree from the default branch and ask the repository owner to confirm the branch name after creation. Link the issue in the pull request and record the commands, results, schema or data impact, and any blockers. The planned merge gates require passing CI and human approval. Record material decisions and integration results in the linked issue or pull request.
