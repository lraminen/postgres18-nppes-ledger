# Architecture and datasets

## Source and replay

| Input | Scope and use |
| --- | --- |
| CMS NPPES V.2 monthly full replacement | Provider baseline and periodic full reconciliation. [CMS NPPES dissemination](https://download.cms.gov/nppes/NPI_Files.html) |
| CMS NPPES V.2 weekly incremental updates | Replay consecutive releases in order. An NPI absent from a weekly file is unchanged by that batch. [CMS NPPES dissemination](https://download.cms.gov/nppes/NPI_Files.html) |
| CMS NPPES monthly deactivation file | Cross-check the deactivation date, including rows whose public practice address was removed. [CMS NPPES dissemination](https://download.cms.gov/nppes/NPI_Files.html) |
| CMS Open Payments PY 2025 General Payments | Ingest state-filtered results from the public datastore API, with CSV streaming as a fallback. [CMS Open Payments](https://openpaymentsdata.cms.gov/) |
| NBER historical NPPES snapshots | Optional chronological 2025 replay using an explicit V.1/V.2 mapping for the transition to current archives. [NBER NPPES archive](https://data.nber.org/npi/) |

The quickstart projects the first observed V.2 provider attributes back to the enumeration date. Historical replay can establish earlier observations at the cadence of the available snapshots. Record which track produced each result, as well as release and effective dates, download URL, checksum, selected states, schema mapping version, and applicable data-use terms. Store downloads under ignored `data/` or in approved storage.

## Ingestion and reconciliation

1. Read the tracked NPIs before each NPPES batch. Stream the ZIP's main CSV and secondary location CSV without extracting the archive. Admit rows for in-scope practice states or tracked NPIs. Treat an explicit deactivation with a blank address separately from a provider moving out of scope.
2. Normalize blanks and dates, map the source schema, unpack the 15 taxonomy/license slots, and stream into unlogged staging with psycopg COPY. Record the batch checksum and effective date. An exact batch replay should produce zero mutations and audit events. Reject a changed batch that would create a same-day or retroactive empty range.
3. Use PostgreSQL MERGE for SCD Type 1 text corrections, Type 2 history, and Type 3 previous values. A missing provider can close coverage in full mode. Weekly mode handles only changes carried by the batch. Capture old and new values in a batch-linked audit trail.
4. Represent payment dates as single-day ranges. Load covered payments through the temporal foreign key. Route unknown NPIs, pre-enumeration and post-deactivation dates, out-of-scope gaps, and other integrity violations to the quarantine ledger with reasons.

## Temporal schema and queries

The Phase 1 schema includes provider, location, and taxonomy dimensions, Open Payments facts and quarantine, batch and change-audit tables, and unlogged staging tables. The bundled `btree_gist` extension supports scalar identifiers alongside ranges in temporal keys. The taxonomy key includes license state, so a provider can hold the same taxonomy in multiple states at once. Rows with a missing state share one key for overlap checks.

Payment dates generate single-day, half-open `daterange` values. The `PERIOD` foreign key checks date coverage for the matching NPI. Ingestion must leave gaps for deactivation and scope exits, since coverage is determined by the stored ranges. The foreign key is deferred by default so an atomic split can replace a range covering existing payments. Staging tables are shared and must be used by one batch at a time until the ingestion workflow defines batch isolation.

The initial analytics cover payment-date attribution, quarantine and deactivation, interstate mobility and specialty shifts, and an as-of provider timeline. Validate the same query results against fixture and replay data. For controlled benchmarks, capture the dataset scale (VA or VA/MD/DC), hardware, PostgreSQL settings, cache state, ingestion throughput and memory, and `EXPLAIN (ANALYZE, BUFFERS)` results.

## Delivery sequence

Phase 1 supplies the local environment, schema, and temporal constraint checks. The core milestone adds stateful NPPES replay, child-dimension reconciliation, Open Payments and quarantine loading, and temporal queries. Validate duplicate batches and interstate moves when the loaders are in place. Run Rust FDW and Arrow Flight SQL experiments separately. Use local or dedicated infrastructure for larger replays and performance measurements.
