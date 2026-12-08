# CMS Open Payments ingestion

Phase 4 loads Program Year 2025 General Payments from the CMS release published June 30, 2026. The source is the [CMS General Payment dataset](https://openpaymentsdata.cms.gov/dataset/fb0b1734-1410-429d-92f6-3f4b35218e5e), [catalog metadata](https://openpaymentsdata.cms.gov/api/1/metastore/schemas/dataset/items/fb0b1734-1410-429d-92f6-3f4b35218e5e), and [CMS data dictionary](https://openpaymentsdata.cms.gov/api/1/metastore/schemas/data-dictionary/items/71ec19df-f5ef-5b99-b43b-e566e22670b7). The catalog identifies the release as public U.S. government data.

## Run the loader

Run `make up` and load the provider history with the [NPPES ingestion runbook](README.md). Payments use the NPPES ledger's state scope or a subset. The loader connects through `NPPES_DATABASE_URL` or standard libpq settings.

```sh
. ./.env
export PGHOST=127.0.0.1 PGPORT="$POSTGRES_PORT"
export PGDATABASE="$POSTGRES_DB" PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"
export PYTHONPATH=src

uv run --no-sync python -m nppes_ledger.load_payments --states VA
```

The API filters by recipient state and program year on the server and pages by record ID against the published distribution. It checks page ordering, scope, publication date, and count. For large or reproducible runs, download the [official release CSV](https://download.cms.gov/openpayments/PGYR2025_P06302026_06032026/OP_DTL_GNRL_PGYR2025_P06302026_06032026.csv) under ignored `data/` and load it locally. The API checks detect common forms of drift. The archived CSV is the source for a byte-for-byte reproduction.

```sh
source_url=https://download.cms.gov/openpayments/PGYR2025_P06302026_06032026/OP_DTL_GNRL_PGYR2025_P06302026_06032026.csv
uv run --no-sync python -m nppes_ledger.load_payments --states VA \
  --csv data/cms-open-payments-2025/general-payments.csv \
  --source-url "$source_url" --as-of 2026-06-30
```

The bulk reader streams rows and normalizes CMS header names. Use the official columns even when a value is blank. The loader uses the first populated product category/name slot in the fact and retains the source fields of rejected rows. The CSV retains all columns in the quarantine payload. The API retains the columns it requested.

## Reconciliation and quarantine

A payment's date is one PostgreSQL day range. Covered recipients are matched by the published NPI and the provider's date range. PostgreSQL validates accepted rows with the native `PERIOD` foreign key. The NPPES quickstart's historical projection still applies to any payment linked to that provider history. A later NPPES revision that would invalidate an accepted payment rolls back under the same temporal constraint and requires reviewed reconciliation.

| Reason | Meaning |
| --- | --- |
| `UNKNOWN_NPI` | The NPI is missing, malformed, or absent from the scoped provider ledger. |
| `PRE_ENUMERATION` | The date precedes the provider's known enumeration. |
| `POST_DEACTIVATION` | The date is in a documented inactive interval or follows coverage closed on a deactivation date. |
| `OUT_OF_SCOPE_GAP` | The provider is known and the payment date has no covered range or more specific lifecycle reason. |
| `INVALID_PAYMENT` | A required fact field is missing or unusable, such as the record ID, payment date, manufacturer, program year, or exact amount in cents. |
| `DUPLICATE_RECORD` | The same record ID carries incompatible payment fields. Existing accepted facts retain their original values. |

Matching fact duplicates are counted separately. Load receipts report staged, inserted, quarantined, and skipped duplicate counts. The batch checksum hashes the selected source rows as sorted-key UTF-8 JSON lines in stream order. Repeating the same scoped content for the same program year and publication date returns the existing receipt without adding facts or quarantine rows.

## Audit a batch

```sql
SELECT p.batch_id, p.as_of_date AS publication_date, b.program_year, p.target_states,
       p.rows_staged, p.rows_inserted, b.rows_quarantined, b.rows_duplicates,
       p.source_url, p.source_checksum_sha256
FROM open_payment_batch_log b JOIN ingest_batch_log p USING (batch_id)
ORDER BY p.batch_id;

SELECT source_batch_id, rejection_reason, count(*) AS records
FROM fact_open_payment_quarantine
GROUP BY source_batch_id, rejection_reason
ORDER BY source_batch_id, rejection_reason;
```

## Virginia validation

The complete official bulk CSV produced 397,902 Virginia rows, matching the CMS datastore count for this release. Loading the file against a copy of the verified Phase 3 ledger took 195.35 seconds on PostgreSQL 18.7, excluding download time. The load accepted 376,956 payments covering January 1 through December 31, 2025, quarantined 20,946, and skipped zero duplicates. A direct coverage check found zero uncovered fact ranges with the native temporal foreign key validated. The API path also returned 501 Virginia payments across two live pages.

| Quarantine reason | Rows |
| --- | ---: |
| `UNKNOWN_NPI` | 20,669 |
| `PRE_ENUMERATION` | 141 |
| `POST_DEACTIVATION` | 13 |
| `OUT_OF_SCOPE_GAP` | 123 |
| **Total** | **20,946** |

The bulk file's locally computed SHA-256 was `33f1b5f1f55804d3b4215f297dc84862ab0e85568940adbd248e085f3afc0ae1`. The scoped batch SHA-256 was `343a1676e1b7b3a34e91e00f45339c2d5483169d674e506218f193faa8a4318a`.
