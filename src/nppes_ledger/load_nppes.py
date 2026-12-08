"""Load one state-scoped CMS NPPES V.2 archive into PostgreSQL 18."""

import argparse
import csv
import hashlib
import json
import os
import re
from datetime import date
from pathlib import Path
from time import perf_counter
from zipfile import BadZipFile, ZipFile

import httpx
import psycopg
from psycopg.pq import TransactionStatus

from .fetchers import fetch_archive
from .load_children import CHILD_COUNTS, merge_children, stage_archive
from .stream_children import secondary_member
from .stream_nppes import provider_member

MERGES = Path(__file__).resolve().parents[2] / "sql" / "merges"
SOURCE_TYPES = {"full": "NPPES_FULL", "incremental": "NPPES_INCREMENTAL"}
COUNT_COLUMNS = {
    "NEW_PROVIDER": "rows_inserted",
    "SCD1_PATCH": "rows_scd1_patched",
    "SCD2_SPLIT": "rows_scd2_split",
    "DEACTIVATED": "rows_deactivated",
    "MOVED_OUT_OF_STATE": "rows_moved_out",
}


def load_nppes(
    conn: psycopg.Connection,
    path: Path,
    *,
    mode: str,
    as_of: date,
    states: list[str],
    source_url: str | None = None,
    source_version: str | None = None,
) -> dict:
    """Load and audit one archive atomically on an idle connection."""
    states = sorted({state.strip().upper() for state in states})
    if not states or any(len(s) != 2 or not s.isascii() or not s.isalpha() for s in states):
        raise ValueError("Provide one or more two-letter state or territory codes")
    if mode not in SOURCE_TYPES:
        raise ValueError(f"Invalid NPPES mode: {mode}")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("NPPES ingestion requires an idle connection")

    path = Path(path)
    started = perf_counter()
    source_type = SOURCE_TYPES[mode]
    counts = {column: 0 for column in COUNT_COLUMNS.values()}
    with path.open("rb") as archive, conn.transaction(), conn.cursor() as cursor:
        # Hash and parse the same open file even if a concurrent fetch replaces the path.
        checksum = hashlib.file_digest(archive, "sha256").hexdigest()
        with ZipFile(archive) as zipped:
            member = Path(provider_member(zipped)).name
            secondary = secondary_member(zipped)
        dates = re.fullmatch(r"npidata_pfile_([0-9]{8})-([0-9]{8})\.csv", member, re.I)
        if dates:
            start, end = map(date.fromisoformat, dates.groups())
            if start > end:
                raise ValueError(f"Invalid CMS date range in {member}")
            archive_mode = "incremental" if (end - start).days <= 7 else "full"
            if archive_mode != mode or end != as_of:
                raise ValueError(f"CMS archive {member} requires --mode {archive_mode} --as-of {end}")
            expected_secondary = member.lower().replace("npidata_pfile_", "pl_pfile_", 1)
            if not secondary or Path(secondary).name.lower() != expected_secondary:
                raise ValueError(f"CMS archive {member} requires its companion {expected_secondary}")
        # Serialize scope checks, tracked-NPI reads, and writes for this ledger.
        # Refresh the snapshot after waiting for a concurrent batch to commit.
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        cursor.execute("SELECT pg_advisory_xact_lock(18, 2)")
        cursor.execute(
            """
            SELECT p.batch_id, p.as_of_date, p.target_states, p.source_type,
                   p.source_checksum_sha256, c.batch_id IS NOT NULL
            FROM ingest_batch_log AS p
            LEFT JOIN nppes_child_batch_log AS c USING (batch_id)
            WHERE p.source_type IN ('NPPES_FULL', 'NPPES_INCREMENTAL')
            ORDER BY p.as_of_date DESC, p.batch_id DESC
            """
        )
        history = cursor.fetchall()
        if history and any(sorted(batch[2]) != states for batch in history):
            raise ValueError("State scope differs from the existing ledger. Use a separate database or schema")
        pending = next((batch for batch in reversed(history) if not batch[5]), None)
        replay = False
        previous_date = history[0][1] if history else None
        baseline_date = history[-1][1] if history else as_of
        for index, (batch_id, batch_date, _, batch_type, batch_checksum, children_applied) in enumerate(history):
            if batch_checksum == checksum:
                if batch_type != source_type or batch_date != as_of:
                    raise ValueError(f"This archive was already loaded as {batch_type} for {batch_date}")
                if children_applied:
                    return {
                        "batch_id": batch_id, "replayed": True, "child_backfilled": False,
                        "rows_staged": 0, **counts, "rows_missing_from_full": 0, **CHILD_COUNTS,
                    }
                replay = True
                previous_date = history[index + 1][1] if index + 1 < len(history) else None
                break
        if pending and (not replay or batch_id != pending[0]):
            raise ValueError(f"Backfill the original NPPES archive for {pending[1]} before proceeding")
        baseline = not history
        if baseline and mode != "full":
            raise ValueError("Load a full baseline before replaying incremental archives")
        if not replay and previous_date and as_of <= previous_date:
            raise ValueError(f"Batch date must be after {history[0][1]}")

        if replay:
            cursor.execute(
                """
                SELECT npi FROM dim_provider WHERE valid_period @> %s::date
                UNION
                SELECT npi FROM provider_change_audit WHERE batch_id = %s
                """,
                (previous_date, batch_id),
            )
        else:
            cursor.execute("SELECT npi FROM dim_provider WHERE upper_inf(valid_period)")
        tracked_npis = {npi for (npi,) in cursor}
        secondary_available = secondary is not None
        rows_staged = stage_archive(
            cursor, archive, states, tracked_npis, secondary_available=secondary_available,
        )
        if mode == "full" and not rows_staged:
            raise ValueError("Full archive contains no rows for the ledger state scope")
        # Reject duplicates explicitly before MERGE, even when both rows are no-ops.
        cursor.execute("CREATE UNIQUE INDEX ON pg_temp.nppes_provider_stage (npi)")
        cursor.execute("ANALYZE pg_temp.nppes_provider_stage")
        if replay:
            child_counts = merge_children(
                cursor, MERGES, batch_id=batch_id, as_of=as_of, previous_date=previous_date,
                baseline_date=baseline_date, secondary_available=secondary_available,
            )
            return {
                "batch_id": batch_id, "replayed": True, "child_backfilled": True,
                "rows_staged": 0, **counts, "rows_missing_from_full": 0, **child_counts,
            }
        cursor.execute(
            """
            SELECT npi FROM pg_temp.nppes_provider_stage
            WHERE greatest(enumeration_date, deactivation_date, reactivation_date) > %s
            LIMIT 1
            """,
            (as_of,),
        )
        future = cursor.fetchone()
        if future:
            raise ValueError(f"NPI {future[0]} has a lifecycle date after the batch date {as_of}")
        cursor.execute(
            """
            SELECT s.npi, s.deactivation_date, lower(d.valid_period)
            FROM pg_temp.nppes_provider_stage AS s
            JOIN dim_provider AS d USING (npi)
            WHERE upper_inf(d.valid_period) AND s.deactivation_date <= lower(d.valid_period)
                AND (s.computed_status = 'DEACTIVATED' OR (
                    lower(d.valid_period) < s.reactivation_date
                    AND ROW(d.deactivation_date, d.reactivation_date)
                        IS DISTINCT FROM ROW(s.deactivation_date, s.reactivation_date)
                ))
            LIMIT 1
            """
        )
        conflicting = cursor.fetchone()
        if conflicting:
            npi, deactivated, opened = conflicting
            raise ValueError(f"NPI {npi} deactivation on {deactivated} conflicts with coverage opened on {opened}")
        cursor.execute(
            """
            INSERT INTO ingest_batch_log (
                source_type, as_of_date, target_states, source_url, source_version,
                source_checksum_sha256, rows_staged
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING batch_id
            """,
            (source_type, as_of, states, source_url, source_version or path.name, checksum, rows_staged),
        )
        (batch_id,) = cursor.fetchone()

        cursor.execute(
            (MERGES / "merge_provider_incremental.sql").read_text(),
            {"batch_id": batch_id, "baseline": baseline},
        )
        for category, count in cursor.fetchall():
            counts[COUNT_COLUMNS[category]] = count
        rows_missing = 0
        if mode == "full" and not baseline:
            cursor.execute(
                (MERGES / "merge_provider_full.sql").read_text(),
                {"batch_id": batch_id, "as_of": as_of},
            )
            rows_missing = dict(cursor.fetchall()).get("MISSING_FROM_FULL", 0)
        child_counts = merge_children(
            cursor, MERGES, batch_id=batch_id, as_of=as_of, previous_date=previous_date,
            baseline_date=baseline_date, secondary_available=secondary_available,
        )
        cursor.execute(
            """
            UPDATE ingest_batch_log
            SET rows_inserted = %(rows_inserted)s, rows_scd1_patched = %(rows_scd1_patched)s,
                rows_scd2_split = %(rows_scd2_split)s, rows_deactivated = %(rows_deactivated)s,
                rows_moved_out = %(rows_moved_out)s, duration_ms = %(duration_ms)s
            WHERE batch_id = %(batch_id)s
            """,
            {**counts, "duration_ms": round((perf_counter() - started) * 1_000), "batch_id": batch_id},
        )
    return {
        "batch_id": batch_id,
        "replayed": False,
        "child_backfilled": False,
        "rows_staged": rows_staged,
        **counts,
        "rows_missing_from_full": rows_missing,
        **child_counts,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--archive", type=Path, help="Local CMS V.2 ZIP")
    source.add_argument("--url", help="HTTPS URL for a CMS V.2 ZIP")
    parser.add_argument("--source-url", help="Provenance URL for a local archive")
    parser.add_argument("--download-dir", type=Path, default=Path("data/nppes"))
    parser.add_argument("--mode", choices=SOURCE_TYPES, required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--states", required=True, help="Comma-separated states, e.g. VA,MD,DC")
    args = parser.parse_args()
    try:
        archive = args.archive or fetch_archive(args.url, args.download_dir)
        with psycopg.connect(os.environ.get("NPPES_DATABASE_URL", ""), autocommit=True) as conn:
            result = load_nppes(
                conn, archive, mode=args.mode, as_of=args.as_of,
                states=args.states.split(","), source_url=args.source_url or args.url,
            )
    except (ValueError, OSError, BadZipFile, csv.Error, httpx.HTTPError, psycopg.Error) as error:
        parser.exit(1, f"NPPES load failed: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
