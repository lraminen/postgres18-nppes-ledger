"""Stage and reconcile location and taxonomy history with provider coverage."""

from contextlib import closing
from datetime import date
from pathlib import Path
from typing import BinaryIO
from zipfile import ZipFile

from psycopg import Cursor, sql
from psycopg.types.json import Jsonb

from .stream_children import stream_secondary_locations
from .stream_nppes import stream_nppes_records

LOCATION_FIELDS = (
    "npi", "location_role", "address_hash", "address_line_1", "address_line_2",
    "city", "state", "postal_code", "country_code", "phone",
)
TAXONOMY_FIELDS = ("npi", "taxonomy_code", "is_primary", "license_number", "license_state")
CHILD_COUNTS = {
    "location_rows_inserted": 0, "location_rows_closed": 0,
    "taxonomy_rows_inserted": 0, "taxonomy_rows_closed": 0,
}


def stage_archive(
    cursor: Cursor, archive: BinaryIO, states: list[str], tracked_npis: set[str], *,
    secondary_available: bool,
) -> int:
    """COPY the provider and its child observations from a single main pass."""
    cursor.execute(
        """
        CREATE TEMP TABLE nppes_provider_stage (
            LIKE stg_provider, locations JSONB, taxonomies JSONB
        ) ON COMMIT DROP
        """
    )
    rows_staged = 0
    with closing(stream_nppes_records(archive, states, tracked_npis)) as rows:
        with cursor.copy("COPY pg_temp.nppes_provider_stage FROM STDIN") as copy:
            for provider, locations, taxonomies in rows:
                location_payload = Jsonb([dict(zip(LOCATION_FIELDS, row, strict=True)) for row in locations])
                taxonomy_payload = Jsonb([dict(zip(TAXONOMY_FIELDS, row, strict=True)) for row in taxonomies])
                copy.write_row((*provider, location_payload, taxonomy_payload))
                rows_staged += 1

    cursor.execute(
        """
        CREATE TEMP TABLE nppes_location_stage (LIKE stg_provider_location) ON COMMIT DROP;
        CREATE TEMP TABLE nppes_taxonomy_stage (LIKE stg_provider_taxonomy) ON COMMIT DROP;
        INSERT INTO pg_temp.nppes_location_stage
        SELECT location.*
        FROM pg_temp.nppes_provider_stage AS p
        CROSS JOIN LATERAL jsonb_populate_recordset(NULL::pg_temp.nppes_location_stage, p.locations) AS location
        WHERE p.locations <> '[]'::jsonb;
        INSERT INTO pg_temp.nppes_taxonomy_stage
        SELECT taxonomy.*
        FROM pg_temp.nppes_provider_stage AS p
        CROSS JOIN LATERAL jsonb_populate_recordset(NULL::pg_temp.nppes_taxonomy_stage, p.taxonomies) AS taxonomy
        WHERE p.taxonomies <> '[]'::jsonb;
        ALTER TABLE pg_temp.nppes_provider_stage DROP COLUMN locations, DROP COLUMN taxonomies;
        """
    )
    if secondary_available:
        cursor.execute("SELECT npi FROM pg_temp.nppes_provider_stage WHERE computed_status <> 'MOVED_OUT_OF_STATE'")
        staged_npis = {npi for (npi,) in cursor}
        with ZipFile(archive) as zipped:
            with cursor.copy("COPY pg_temp.nppes_location_stage FROM STDIN") as copy:
                for location in stream_secondary_locations(zipped, staged_npis, required=True):
                    copy.write_row(location)
    cursor.execute(
        """
        CREATE UNIQUE INDEX ON pg_temp.nppes_location_stage (npi, location_role, address_hash);
        CREATE UNIQUE INDEX ON pg_temp.nppes_taxonomy_stage (npi, taxonomy_code, license_state)
            NULLS NOT DISTINCT;
        ANALYZE pg_temp.nppes_location_stage;
        ANALYZE pg_temp.nppes_taxonomy_stage;
        """
    )
    return rows_staged


def merge_children(
    cursor: Cursor, merges: Path, *, batch_id: int, as_of: date,
    previous_date: date | None, baseline_date: date, secondary_available: bool,
) -> dict[str, int]:
    """Reconcile children against the parent timeline at this archive cutoff."""
    params = {
        "batch_id": batch_id, "as_of": as_of, "previous": previous_date,
        "baseline": baseline_date, "secondary_available": secondary_available,
    }
    cursor.execute(
        """
        CREATE TEMP TABLE nppes_affected_npis ON COMMIT DROP AS
        SELECT npi FROM pg_temp.nppes_provider_stage
        UNION
        SELECT npi FROM provider_change_audit WHERE batch_id = %(batch_id)s
        """,
        params,
    )
    cursor.execute(
        """
        CREATE TEMP TABLE nppes_child_coverage ON COMMIT DROP AS
        SELECT d.npi, unnest(range_agg(d.valid_period)) AS valid_period
        FROM dim_provider AS d
        JOIN pg_temp.nppes_affected_npis AS a USING (npi)
        GROUP BY d.npi
        """,
        params,
    )
    cursor.execute(
        """
        CREATE TEMP TABLE nppes_child_windows ON COMMIT DROP AS
        SELECT c.npi, daterange(
            CASE
                WHEN %(previous)s::date IS NULL THEN lower(c.valid_period)
                WHEN episode.first_observation THEN lower(c.valid_period)
                ELSE %(as_of)s
            END,
            upper(c.valid_period), '[)') AS valid_period
        FROM pg_temp.nppes_child_coverage AS c
        JOIN pg_temp.nppes_provider_stage AS p USING (npi)
        CROSS JOIN LATERAL (
            SELECT p.reactivation_date = lower(c.valid_period) AND NOT EXISTS (
                SELECT FROM nppes_child_observation AS o
                WHERE o.npi = c.npi AND c.valid_period @> o.observed_on
            ) AS first_observation
        ) AS episode
        WHERE (%(previous)s::date IS NULL AND lower(c.valid_period) <= %(as_of)s)
            OR (p.computed_status = 'ACTIVE' AND (
                c.valid_period @> %(as_of)s::date
                -- A later provider event may have ended this episode before
                -- the archive that originally reported its reactivation.
                OR (episode.first_observation AND EXISTS (
                    SELECT FROM provider_change_audit AS a
                    WHERE a.batch_id = %(batch_id)s AND a.npi = c.npi
                        AND a.change_category IN ('NEW_PROVIDER', 'SCD2_SPLIT')
                        AND lower((a.new_payload->>'valid_period')::daterange) = lower(c.valid_period)
                ))
            ))
        """,
        params,
    )
    cursor.execute(
        """
        CREATE INDEX ON pg_temp.nppes_child_coverage (npi);
        ANALYZE pg_temp.nppes_affected_npis;
        ANALYZE pg_temp.nppes_child_coverage;
        ANALYZE pg_temp.nppes_child_windows;
        """
    )

    counts = {}
    for dimension, fields in (("location", LOCATION_FIELDS), ("taxonomy", TAXONOMY_FIELDS)):
        target = sql.Identifier(f"dim_provider_{dimension}")
        revised = _correct_child_coverage(cursor, target, dimension, fields, params) if previous_date else 0
        cursor.execute((merges / f"merge_{dimension}_scd2.sql").read_text(), params)
        inserted, closed = cursor.fetchone()
        counts[f"{dimension}_rows_inserted"] = inserted
        counts[f"{dimension}_rows_closed"] = closed + revised
        cursor.execute(
            sql.SQL(
                """
                SELECT d.npi
                FROM {} AS d
                JOIN pg_temp.nppes_affected_npis AS a USING (npi)
                WHERE NOT EXISTS (
                    SELECT FROM pg_temp.nppes_child_coverage AS c
                    WHERE c.npi = d.npi AND c.valid_period @> d.valid_period
                )
                LIMIT 1
                """
            ).format(target),
        )
        if mismatch := cursor.fetchone():
            raise ValueError(f"NPI {mismatch[0]} has {dimension} history outside provider coverage")

    cursor.execute(
        """
        INSERT INTO nppes_child_batch_log (
            batch_id, location_rows_inserted, location_rows_closed,
            taxonomy_rows_inserted, taxonomy_rows_closed
        ) VALUES (
            %(batch_id)s, %(location_rows_inserted)s, %(location_rows_closed)s,
            %(taxonomy_rows_inserted)s, %(taxonomy_rows_closed)s
        )
        """,
        {"batch_id": batch_id, **counts},
    )
    cursor.execute(
        """
        INSERT INTO nppes_child_observation (npi, observed_on, batch_id)
        SELECT npi, %(as_of)s, %(batch_id)s
        FROM pg_temp.nppes_provider_stage
        WHERE computed_status = 'ACTIVE'
        """,
        params,
    )
    return counts


def _correct_child_coverage(cursor, target, dimension, fields, params) -> int:
    """Audit and clip projections contradicted by a newly reported provider event."""
    cursor.execute(
        sql.SQL(
            """
            WITH ended AS (
                SELECT DISTINCT npi FROM provider_change_audit
                WHERE batch_id = %(batch_id)s AND change_category IN (
                    'DEACTIVATED', 'MOVED_OUT_OF_STATE', 'MISSING_FROM_FULL', 'SCD2_SPLIT'
                )
            ), superseded AS (
                DELETE FROM {target} AS d
                USING ended
                WHERE ended.npi = d.npi AND NOT EXISTS (
                    SELECT FROM pg_temp.nppes_child_coverage AS c
                    WHERE c.npi = d.npi AND c.valid_period @> d.valid_period
                )
                RETURNING d.*
            ), preserved AS (
                INSERT INTO {target} ({fields}, source_batch_id, valid_period)
                SELECT {original_fields}, old.source_batch_id, daterange(
                    CASE WHEN seed.from_baseline OR c.valid_period @> lower(old.valid_period)
                        THEN greatest(lower(c.valid_period), lower(old.valid_period))
                        ELSE first_seen.observed_on END,
                    least(upper(c.valid_period), upper(old.valid_period)), '[)'
                )
                FROM superseded AS old
                JOIN pg_temp.nppes_child_coverage AS c
                    ON c.npi = old.npi AND c.valid_period && old.valid_period
                CROSS JOIN LATERAL (
                    SELECT old.valid_period @> %(baseline)s::date
                        AND c.valid_period @> %(baseline)s::date AS from_baseline
                ) AS seed
                LEFT JOIN LATERAL (
                    SELECT min(o.observed_on) AS observed_on
                    FROM nppes_child_observation AS o
                    WHERE o.npi = old.npi AND o.observed_on >= lower(c.valid_period)
                        AND c.valid_period @> o.observed_on AND old.valid_period @> o.observed_on
                ) AS first_seen ON true
                WHERE c.valid_period @> lower(old.valid_period)
                    OR seed.from_baseline OR first_seen.observed_on IS NOT NULL
            )
            INSERT INTO nppes_child_coverage_audit (batch_id, dimension, npi, prior_version)
            SELECT %(batch_id)s, %(dimension)s, old.npi, to_jsonb(old)
            FROM superseded AS old
            """
        ).format(
            target=target, fields=sql.SQL(", ").join(map(sql.Identifier, fields)),
            original_fields=sql.SQL(", ").join(sql.Identifier("old", field) for field in fields),
        ),
        {**params, "dimension": dimension},
    )
    return cursor.rowcount
