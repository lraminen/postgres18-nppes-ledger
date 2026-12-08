# NPPES V.2 provider ingestion

Run `make up` in the repository root and use a fresh PostgreSQL database or schema for each state scope. The loader connects with `NPPES_DATABASE_URL` or standard libpq settings. For local Compose, export the values from the generated `.env` without committing them.

```sh
. ./.env
export PGHOST=127.0.0.1 PGPORT="$POSTGRES_PORT"
export PGDATABASE="$POSTGRES_DB" PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"

base=https://download.cms.gov/nppes
export PYTHONPATH=src
uv run --no-sync python -m nppes_ledger.load_nppes --states VA --mode full \
  --as-of 2026-11-02 --url "$base/NPPES_Data_Dissemination_November_2026_V2.zip"
uv run --no-sync python -m nppes_ledger.load_nppes --states VA --mode incremental \
  --as-of 2026-11-08 --url "$base/NPPES_Data_Dissemination_110226_110826_Weekly_V2.zip"
uv run --no-sync python -m nppes_ledger.load_nppes --states VA --mode incremental \
  --as-of 2026-11-15 --url "$base/NPPES_Data_Dissemination_110926_111526_Weekly_V2.zip"
uv run --no-sync python -m nppes_ledger.load_nppes --states VA --mode incremental \
  --as-of 2026-11-22 --url "$base/NPPES_Data_Dissemination_111626_112226_Weekly_V2.zip"
```

For previously downloaded ZIPs, replace `--url URL` with `--archive PATH --source-url URL`. This lets you measure loading separately from download time. The [CMS dissemination page](https://download.cms.gov/nppes/NPI_Files.html) dates the November full release November 9, while its provider CSV covers data through November 2. Use the last date in the CMS provider CSV name as the batch date. The [NPPES data and documentation](https://www.cms.gov/medicare/regulations-guidance/administrative-simplification/data-dissemination) describe the fields CMS makes public. Keep raw archives in the ignored `data/` directory or approved storage.

## Reconciliation

The loader streams the main CSV directly from the ZIP. It decompresses one bounded block ahead of parsing the current block, filters records by scope or tracked NPI, and writes the admitted rows to a session-private PostgreSQL staging table with psycopg COPY. PostgreSQL serializes loaders against the ledger. Staging, reconciliation, counts, and audit records are committed together. An exact archive replay returns zero changes. Subsequent archive dates must increase, and the state scope is fixed by the first full load. Use full mode only with a complete snapshot. A provider absent from a full snapshot closes on the snapshot date. Omission from a weekly archive leaves existing coverage unchanged.

Text and lifecycle metadata corrections update the open record. Changes in entity type, primary practice state or taxonomy, and sole-proprietor status create a new version on the observation date. The new version retains the previous distinct state and primary taxonomy. A reported deactivation closes coverage on its CMS deactivation date. A move out of scope closes on the observation date. Closed records retain the active attributes that applied during their covered dates. Audit categories record the reason coverage ended. A conflicting deactivation date at or before the start of an already-open period fails the batch for review.

The baseline projects the first observed attributes back to enumeration when CMS provides the date. It preserves a previous inactivity gap where both deactivation and reactivation dates are known. Incremental reconciliation also preserves the gap when both events arrive in one weekly record. A deactivation with no historical state in the first snapshot cannot be assigned to a state scope. The loader retains a provider already tracked in the ledger even when CMS omits its address and entity type on deactivation. Only main-file organization names identified as DBA are loaded. The supplemental CMS other-name file is outside this loader's mapping.

The batch log records the source URL, filename, SHA-256 checksum, effective date, state scope, and counts. The standard verification commands are `make test-constraints`, `make test`, and `NPPES_TEST_DSN="dbname=$POSTGRES_DB" uv run --no-sync pytest -q` using the local PostgreSQL environment above. Database cases create isolated test schemas.

## Virginia validation

The November 2 baseline staged 203,234 Virginia provider records in **56.33 seconds** on PostgreSQL 18.7 and Python 3.12.14. Wall time covered the checksum, ZIP streaming, COPY, reconciliation, audit, and commit from a downloaded archive. The Cloud environment used an AMD EPYC 9V74 with a four-CPU quota and PostgreSQL's default 4 MB `work_mem`.

| Weekly cutoff | SCD1 patches | SCD2 splits | Deactivations | Moves out of scope |
| --- | ---: | ---: | ---: | ---: |
| 2026-11-08 | 27 | 57 | 13 | 50 |
| 2026-11-15 | 51 | 60 | 11 | 48 |
| 2026-11-22 | 52 | 52 | 13 | 51 |
| Total | 130 | 169 | 37 | 149 |

Replaying the November 22 archive produced zero changes. The ledger ended with 203,869 open providers and zero stored ranges intersecting a known deactivation-to-reactivation gap.
