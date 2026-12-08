"""Measure PostgreSQL 18 temporal plans on one loaded state-scoped ledger."""

import argparse
import hashlib
import json
import os
import platform
import resource
from datetime import date
from pathlib import Path
from statistics import median
from time import perf_counter

import psycopg

from nppes_ledger.load_children import stage_archive


MERGE_MATCH = """
    SELECT count(*)
    FROM pg_temp.bench_delta AS s
    JOIN pg_temp.bench_provider AS p ON p.npi = s.npi AND upper_inf(p.valid_period)
"""
FULL_ABSENCE_MERGE = """
    MERGE INTO pg_temp.bench_full_provider AS p
    USING pg_temp.bench_snapshot AS s
    ON p.npi = s.npi AND upper_inf(p.valid_period)
    WHEN NOT MATCHED BY SOURCE AND upper_inf(p.valid_period)
    THEN UPDATE SET missing = true
"""
FULL_ABSENCE_SETUP = """
    CREATE TEMP TABLE bench_full_provider ON COMMIT DROP AS
    TABLE pg_temp.bench_provider;
    ALTER TABLE pg_temp.bench_full_provider
        ADD PRIMARY KEY (npi, valid_period WITHOUT OVERLAPS);
    CREATE INDEX ON pg_temp.bench_full_provider (npi) WHERE upper_inf(valid_period);
    ANALYZE pg_temp.bench_full_provider;
"""
PAYMENT_WINDOW = """
    SELECT npi, payment_date, amount_usd FROM fact_open_payment
    WHERE payment_date >= %s AND payment_date < %s AND program_year = %s
"""
RANGE_JOIN = """
    SELECT count(*), sum(f.amount_usd)
    FROM payments AS f
    JOIN pg_temp.bench_provider AS p ON p.npi = f.npi AND p.valid_period @> f.payment_date
"""
BOUNDARY_JOIN = """
    SELECT count(*), sum(f.amount_usd)
    FROM payments AS f
    JOIN pg_temp.bench_boundaries AS p ON p.npi = f.npi
        AND f.payment_date >= p.valid_from AND f.payment_date < p.valid_to
"""
SETTINGS = (
    "work_mem", "shared_buffers", "effective_cache_size", "random_page_cost",
    "max_parallel_workers_per_gather", "jit", "temp_buffers",
    "hash_mem_multiplier", "track_io_timing", "block_size",
)


def measure(conn, statement, repetitions, params=None, *, setup=None):
    plans = []
    for _ in range(repetitions + 1):
        with conn.transaction(force_rollback=True):
            if setup is not None:
                # Rebuild the target to avoid carrying rolled-back heap writes into the next run.
                conn.execute(setup)
            plan = conn.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement, params,
            ).fetchone()[0][0]
            plans.append(plan)
    measured = plans[1:]
    return {
        "median_execution_ms": median(plan["Execution Time"] for plan in measured),
        "plans": measured,
    }


def staging_copy(conn, archive, baseline, states):
    with archive.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != baseline[3]:
            raise ValueError("The archive checksum differs from the initial NPPES batch")
        source.seek(0)
        with conn.transaction(force_rollback=True), conn.cursor() as cursor:
            started = perf_counter()
            rows = stage_archive(cursor, source, states, set(), secondary_available=True)
            elapsed = perf_counter() - started
    if rows != baseline[4]:
        raise ValueError("The staged row count differs from the initial NPPES batch")
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "staged_providers": rows,
        "seconds": elapsed,
        "staged_providers_per_second": rows / elapsed,
        "client_peak_rss_kib": peak_rss // 1024 if platform.system() == "Darwin" else peak_rss,
    }


def prepare_planner_workloads(conn, baseline_day, latest_batch_id):
    conn.execute("""
        CREATE TEMP TABLE bench_provider ON COMMIT DROP AS
        SELECT npi, valid_period, false AS missing FROM dim_provider;
        ALTER TABLE pg_temp.bench_provider
            ADD PRIMARY KEY (npi, valid_period WITHOUT OVERLAPS);
        CREATE INDEX bench_provider_active_npi ON pg_temp.bench_provider (npi)
            WHERE upper_inf(valid_period);

        CREATE TEMP TABLE bench_boundaries ON COMMIT DROP AS
        SELECT npi, coalesce(lower(valid_period), '-infinity'::date) AS valid_from,
               coalesce(upper(valid_period), 'infinity'::date) AS valid_to
        FROM pg_temp.bench_provider;
        CREATE INDEX ON pg_temp.bench_boundaries (npi, valid_from, valid_to);
    """)
    conn.execute("""
        CREATE TEMP TABLE bench_snapshot ON COMMIT DROP AS
        SELECT npi FROM pg_temp.bench_provider WHERE valid_period @> %s::date
    """, (baseline_day,))
    conn.execute("""
        CREATE TEMP TABLE bench_delta ON COMMIT DROP AS
        SELECT DISTINCT npi FROM provider_change_audit WHERE batch_id = %s
    """, (latest_batch_id,))
    conn.execute("""
        CREATE UNIQUE INDEX ON pg_temp.bench_snapshot (npi);
        CREATE UNIQUE INDEX ON pg_temp.bench_delta (npi);
        ANALYZE pg_temp.bench_snapshot;
        ANALYZE pg_temp.bench_delta;
        ANALYZE pg_temp.bench_provider;
        ANALYZE pg_temp.bench_boundaries;
    """)
    return conn.execute("""
        SELECT (SELECT count(*) FROM pg_temp.bench_provider),
               (SELECT count(*) FROM pg_temp.bench_provider WHERE upper_inf(valid_period)),
               (SELECT count(*) FROM pg_temp.bench_delta),
               (SELECT count(*) FROM pg_temp.bench_snapshot),
               (SELECT count(*) FROM pg_temp.bench_provider AS p
                WHERE upper_inf(p.valid_period) AND NOT EXISTS (
                    SELECT FROM pg_temp.bench_snapshot AS s WHERE s.npi = p.npi
                ))
    """).fetchone()


def run(conn, states, year, repetitions, archive, work_mem):
    conn.execute("""
        SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
        SET LOCAL max_parallel_workers_per_gather = 0;
        SET LOCAL jit = off;
    """)
    batches = conn.execute("""
        SELECT batch_id, as_of_date, source_type, source_checksum_sha256,
               rows_staged, duration_ms, source_url, target_states
        FROM ingest_batch_log ORDER BY as_of_date, batch_id
    """).fetchall()
    nppes = [row for row in batches if row[2] in ("NPPES_FULL", "NPPES_INCREMENTAL")]
    weekly = [row for row in nppes if row[2] == "NPPES_INCREMENTAL"]
    if not nppes or nppes[0][2] != "NPPES_FULL" or not weekly:
        raise ValueError("Load an official full NPPES baseline and at least one weekly archive first")
    if any(sorted(row[7]) != states for row in nppes):
        raise ValueError("Requested states differ from the NPPES ledger scope")
    payments = conn.execute("""
        SELECT b.target_states, b.rows_staged, b.rows_inserted, l.rows_quarantined, l.rows_duplicates
        FROM open_payment_batch_log AS l JOIN ingest_batch_log AS b USING (batch_id)
        WHERE l.program_year = %s ORDER BY b.batch_id
    """, (year,)).fetchall()
    if not payments or sorted({state for row in payments for state in row[0]}) != states:
        raise ValueError("Load Open Payments for the requested year and full state scope first")
    # Run the client RSS measurement before building and fetching any explain plans.
    staging = staging_copy(conn, archive, nppes[0], states) if archive else None
    params = (date(year, 1, 1), date(year + 1, 1, 1), year)
    sizes = prepare_planner_workloads(conn, nppes[0][1], weekly[-1][0])
    if not sizes[2]:
        raise ValueError("The most recent weekly batch has no audited changes for the delta workload")
    conn.execute("SELECT set_config('work_mem', %s, true)", (work_mem[0],))
    settings = dict(conn.execute(
        "SELECT name, current_setting(name) FROM pg_settings WHERE name = ANY(%s)",
        (list(SETTINGS),),
    ).fetchall())
    matched = {}
    plans = {}
    for scope, payment_cte in (
        ("year", f"WITH payments AS ({PAYMENT_WINDOW}) "),
        ("first_500", f"WITH payments AS MATERIALIZED ({PAYMENT_WINDOW} ORDER BY record_id LIMIT 500) "),
    ):
        expected = conn.execute(payment_cte + "SELECT count(*), sum(amount_usd) FROM payments", params).fetchone()
        if not expected[0]:
            raise ValueError(f"No payments in the {scope} point-in-time workload")
        for index, join in (("range_gist", RANGE_JOIN), ("boundaries_btree", BOUNDARY_JOIN)):
            statement = payment_cte + join
            if conn.execute(statement, params).fetchone() != expected:
                raise ValueError(f"The {index} join did not cover the {scope} payment set")
            plans[f"{scope}_{index}"] = measure(conn, statement, repetitions, params)
        matched[scope] = {"count": expected[0], "amount_usd": expected[1]}
    plans["delta_with_partial_btree"] = measure(conn, MERGE_MATCH, repetitions)
    conn.execute("DROP INDEX pg_temp.bench_provider_active_npi")
    plans["delta_without_partial_btree"] = measure(conn, MERGE_MATCH, repetitions)
    for memory in work_mem:
        effective = conn.execute("SELECT set_config('work_mem', %s, true)", (memory,)).fetchone()[0]
        plans[f"full_absence_{effective}"] = measure(
            conn, FULL_ABSENCE_MERGE, repetitions, setup=FULL_ABSENCE_SETUP,
        )
    return {
        "states": states, "year": year, "repetitions": repetitions,
        "postgresql": conn.info.server_version, "client": platform.platform(),
        "settings": settings, "batches": batches, "payment_receipts": payments,
        "staging_copy": staging,
        "rows": dict(zip(
            ("provider_versions", "open_providers", "delta_npis", "full_source_npis", "full_absent_npis"),
            sizes, strict=True,
        )),
        "matched_payments": matched,
        "workloads": plans,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--states", required=True, help="Comma-separated state scope of this ledger")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--work-mem", nargs=2, default=["4MB", "64MB"], metavar=("BASE", "TUNED"))
    parser.add_argument("--nppes-archive", type=Path, help="Original full CMS V.2 archive for staging measurement")
    args = parser.parse_args()
    states = sorted({state.strip().upper() for state in args.states.split(",")})
    if any(len(state) != 2 or not state.isascii() or not state.isalpha() for state in states):
        parser.error("--states requires two-letter state codes")
    if args.repetitions < 1 or not 1 <= args.year <= 9998:
        parser.error("Use at least one repetition and a year between 1 and 9998")
    with psycopg.connect(os.environ.get("NPPES_DATABASE_URL", ""), autocommit=True) as conn, conn.transaction():
        result = run(conn, states, args.year, args.repetitions, args.nppes_archive, args.work_mem)
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
