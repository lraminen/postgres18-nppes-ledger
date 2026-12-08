"""Load a state-scoped CMS Open Payments General Payment release."""

from argparse import ArgumentParser
from contextlib import closing
import csv
from datetime import date
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter

import httpx
import psycopg
from psycopg.pq import TransactionStatus

from .stream_payments import CMS_PAYMENTS_API, CMS_PAYMENTS_PUBLICATION, stream_payments_api, stream_payments_csv

MERGE = Path(__file__).resolve().parents[2] / "sql" / "merges" / "load_open_payments.sql"
PROGRAM_YEAR = 2025
STAGE_COPY = """
    COPY pg_temp.nppes_open_payment_stage (
        record_id, npi, payment_date, program_year, manufacturer_id, manufacturer_name,
        amount_usd, payment_nature, payment_form, product_category, product_name,
        recipient_state_reported, dispute_status, source_payload
    ) FROM STDIN
"""


def _require_provider_scope(cursor: psycopg.Cursor, states: list[str]) -> None:
    cursor.execute(
        """
        SELECT target_states FROM ingest_batch_log
        WHERE source_type = 'NPPES_FULL'
        ORDER BY as_of_date DESC, batch_id DESC LIMIT 1
        """
    )
    baseline = cursor.fetchone()
    if baseline is None:
        raise ValueError("Load an NPPES provider baseline before loading Open Payments")
    if not set(states).issubset(baseline[0]):
        raise ValueError("The requested payment states exceed the NPPES ledger's state scope")


def load_payments(
    conn: psycopg.Connection,
    *,
    states: list[str],
    csv_path: Path | None = None,
    year: int = PROGRAM_YEAR,
    as_of: date = CMS_PAYMENTS_PUBLICATION,
    source_url: str | None = None,
) -> dict:
    """Stage, reconcile, and audit one release atomically on an idle connection."""
    states = sorted({state.strip().upper() for state in states})
    if not states or any(len(state) != 2 or not state.isascii() or not state.isalpha() for state in states):
        raise ValueError("Provide one or more two-letter state or territory codes")
    if year != PROGRAM_YEAR:
        raise ValueError(f"This loader supports Program Year {PROGRAM_YEAR} General Payments")
    if csv_path is None and (source_url is not None or as_of != CMS_PAYMENTS_PUBLICATION):
        raise ValueError("The CMS API source uses its catalog publication date and URL")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Open Payments ingestion requires an idle connection")

    started = perf_counter()
    path = Path(csv_path) if csv_path is not None else None
    provenance = source_url if path else CMS_PAYMENTS_API
    version = path.name if path else f"PY {year} General Payment Data ({as_of})"
    checksum = hashlib.sha256()
    rows_staged = 0
    with conn.transaction(), conn.cursor() as cursor:
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        _require_provider_scope(cursor, states)
        cursor.execute(
            """
            CREATE TEMP TABLE nppes_open_payment_stage (
                LIKE stg_open_payment, stage_id BIGINT GENERATED ALWAYS AS IDENTITY
            ) ON COMMIT DROP
            """
        )
        with cursor.copy(STAGE_COPY) as copy:
            if path:
                with path.open("rb") as source:
                    rows_staged = _copy_payments(
                        copy, stream_payments_csv(source, states, year=year), checksum,
                    )
            else:
                rows_staged = _copy_payments(
                    copy, stream_payments_api(states, year=year), checksum,
                )
        if not rows_staged:
            raise ValueError("No Open Payments rows matched the requested program year and states")

        # Provider writers take the same lock. Keep the network/CSV scan outside it.
        cursor.execute("SELECT pg_advisory_xact_lock(18, 2)")
        _require_provider_scope(cursor, states)
        digest = checksum.hexdigest()
        cursor.execute(
            """
            SELECT p.batch_id FROM ingest_batch_log AS p
            JOIN open_payment_batch_log AS b USING (batch_id)
            WHERE p.source_type = 'OPEN_PAYMENTS' AND p.target_states = %s
                AND p.source_checksum_sha256 = %s AND b.program_year = %s AND p.as_of_date = %s
            """,
            (states, digest, year, as_of),
        )
        if replay := cursor.fetchone():
            return {
                "batch_id": replay[0], "replayed": True, "rows_staged": 0,
                "rows_inserted": 0, "rows_quarantined": 0, "rows_duplicates": 0,
            }

        cursor.execute("ANALYZE pg_temp.nppes_open_payment_stage")
        cursor.execute(
            """
            INSERT INTO ingest_batch_log (
                source_type, as_of_date, target_states, source_url, source_version,
                source_checksum_sha256, rows_staged
            ) VALUES ('OPEN_PAYMENTS', %s, %s, %s, %s, %s, %s) RETURNING batch_id
            """,
            (as_of, states, provenance, version, digest, rows_staged),
        )
        (batch_id,) = cursor.fetchone()
        cursor.execute(MERGE.read_text(), {"batch_id": batch_id, "year": year})
        rows_inserted, rows_quarantined, rows_duplicates = cursor.fetchone()
        if rows_inserted + rows_quarantined + rows_duplicates != rows_staged:
            raise RuntimeError("Open Payments merge did not account for every staged row")
        cursor.execute(
            """
            UPDATE ingest_batch_log SET rows_inserted = %s, duration_ms = %s WHERE batch_id = %s
            """,
            (rows_inserted, round((perf_counter() - started) * 1_000), batch_id),
        )
        cursor.execute(
            """
            INSERT INTO open_payment_batch_log (batch_id, program_year, rows_quarantined, rows_duplicates)
            VALUES (%s, %s, %s, %s)
            """,
            (batch_id, year, rows_quarantined, rows_duplicates),
        )
        # Surfaces a temporal integrity failure before returning a batch receipt.
        cursor.execute("SET CONSTRAINTS fk_payment_provider_temporal IMMEDIATE")
    return {
        "batch_id": batch_id, "replayed": False, "rows_staged": rows_staged,
        "rows_inserted": rows_inserted, "rows_quarantined": rows_quarantined,
        "rows_duplicates": rows_duplicates,
    }


def _copy_payments(copy, rows, checksum) -> int:
    count = 0
    with closing(rows):
        for *columns, raw in rows:
            payload = json.dumps(raw, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            checksum.update(payload.encode("utf-8"))
            checksum.update(b"\n")
            copy.write_row((*columns, payload))
            count += 1
    return count


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--states", required=True, help="Comma-separated states, e.g. VA,MD,DC")
    parser.add_argument("--csv", type=Path, help="Open Payments bulk CSV (defaults to the CMS datastore API)")
    parser.add_argument("--source-url", help="Publication URL for the local CSV")
    parser.add_argument("--as-of", type=date.fromisoformat, default=CMS_PAYMENTS_PUBLICATION, help="CSV publication date")
    args = parser.parse_args()
    try:
        with psycopg.connect(os.environ.get("NPPES_DATABASE_URL", ""), autocommit=True) as conn:
            result = load_payments(
                conn, states=args.states.split(","), csv_path=args.csv,
                as_of=args.as_of, source_url=args.source_url,
            )
    except (ValueError, OSError, RuntimeError, csv.Error, httpx.HTTPError, psycopg.Error) as error:
        parser.exit(1, f"Open Payments load failed: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
