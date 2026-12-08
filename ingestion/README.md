# NPPES V.2 provider ingestion

Use the [Open Payments runbook](open-payments.md) once the provider ledger is loaded.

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

### Locations and taxonomy

The main CSV supplies primary practice and mailing addresses and the 15 taxonomy, license number, license state, and primary-switch groups. The same-dated `pl_pfile` member supplies secondary practice addresses. Each weekly record replaces the relevant child sets for its NPI. Providers omitted from the weekly archive retain their prior child history. Each child's validity stays within the provider's contiguous in-scope coverage. If CMS reports a gap after earlier observations, reconciliation uses the affected NPI's observed archive dates to retain valid portions and records the prior versions in `nppes_child_coverage_audit`.

Location identity uses the address fields and role. Phone changes create a new version of the same location. Duplicate secondary addresses prefer a populated phone, then the first normalized row in lexical order. Foreign regions longer than two characters remain part of the address hash and have a null stored state code. Taxonomy identity uses the taxonomy code and license state. If several slots share that identity, the loader prefers the primary slot, then a populated license number, then the first number in lexical order.

### Upgrade an existing Phase 2 ledger

Run `make migrate`, then replay the **original** monthly and weekly archives in their recorded order, using the existing state scope and cutoff dates. The loader matches the SHA-256 stored by Phase 2 and fills the child dimensions and their checkpoint while preserving provider history. An upgrade replay reports `child_backfilled: true`. Repeating a completed archive returns zero changes. The loader identifies the earliest archive still needed before it accepts newer batches. Keep the original ZIPs available for any ledger you intend to upgrade. Backfill may count fewer child closures because it can use the already-known provider end dates when it first writes the child rows.

```sql
SELECT p.as_of_date, p.source_version, p.source_checksum_sha256
FROM ingest_batch_log AS p
LEFT JOIN nppes_child_batch_log AS c USING (batch_id)
WHERE p.source_type IN ('NPPES_FULL', 'NPPES_INCREMENTAL')
  AND c.batch_id IS NULL
ORDER BY p.as_of_date, p.batch_id;
```

### Query an as-of provider profile

```sql
WITH providers AS (
    SELECT npi, legal_name, primary_practice_state
    FROM dim_provider
    WHERE valid_period @> DATE '2026-11-22'
    ORDER BY npi
    LIMIT 5
)
SELECT p.*,
    ARRAY(SELECT ROW(l.location_role, l.city, l.state)
        FROM dim_provider_location AS l
        WHERE l.npi = p.npi AND l.valid_period @> DATE '2026-11-22'
        ORDER BY l.location_role, l.address_hash) AS locations,
    ARRAY(SELECT ROW(t.taxonomy_code, t.license_state, t.is_primary)
        FROM dim_provider_taxonomy AS t
        WHERE t.npi = p.npi AND t.valid_period @> DATE '2026-11-22'
        ORDER BY t.taxonomy_code, t.license_state_key) AS taxonomies
FROM providers AS p;
```

## Phase 2 Virginia validation

The November 2 baseline staged 203,234 Virginia provider records in **56.33 seconds** on PostgreSQL 18.7 and Python 3.12.14. Wall time covered the checksum, ZIP streaming, COPY, reconciliation, audit, and commit from a downloaded archive. The Cloud environment used an AMD EPYC 9V74 with a four-CPU quota and PostgreSQL's default 4 MB `work_mem`.

| Weekly cutoff | SCD1 patches | SCD2 splits | Deactivations | Moves out of scope |
| --- | ---: | ---: | ---: | ---: |
| 2026-11-08 | 27 | 57 | 13 | 50 |
| 2026-11-15 | 51 | 60 | 11 | 48 |
| 2026-11-22 | 52 | 52 | 13 | 51 |
| Total | 130 | 169 | 37 | 149 |

Replaying the November 22 archive produced zero changes. The ledger ended with 203,869 open providers and zero stored ranges intersecting a known deactivation-to-reactivation gap.

## Phase 3 Virginia validation

A fresh PostgreSQL 18.7 ledger and an upgraded copy of the Phase 2 ledger both loaded the November 2 monthly archive and the weeks ending November 8, 15, and 22. Both ended with 447,994 location versions and 272,926 taxonomy versions. At the November 22 cutoff, 203,869 providers had both a location and a taxonomy record. The validation found zero overlapping periods per child identity and zero child periods outside provider coverage. Repeating the last weekly archive made zero changes.
