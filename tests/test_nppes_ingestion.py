"""Synthetic NPPES archive and PostgreSQL 18 ingestion regression tests.

Set NPPES_TEST_DSN to a disposable PostgreSQL 18 database. Each integration test
creates and drops its own schema; never point it at a production database.
"""

import csv
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import io
import os
from pathlib import Path
import uuid
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
from nppes_ledger.load_nppes import load_nppes
from nppes_ledger.stream_children import _SECONDARY
from nppes_ledger.stream_nppes import stream_nppes


ROOT = Path(__file__).resolve().parents[1]
HEADERS = [
    "NPI", "Entity Type Code", "Provider Organization Name (Legal Business Name)",
    "Provider Last Name (Legal Name)", "Provider First Name", "Provider Middle Name",
    "Provider Name Prefix Text", "Provider Name Suffix Text", "Provider Credential Text",
    "Provider Other Organization Name", "Provider Other Organization Name Type Code",
    "Provider First Line Business Practice Location Address",
    "Provider Second Line Business Practice Location Address", "Provider Business Practice Location Address City Name",
    "Provider Business Practice Location Address State Name", "Provider Business Practice Location Address Postal Code",
    "Provider Business Practice Location Address Country Code (If outside U.S.)", "Provider Business Practice Location Address Telephone Number",
    "Provider First Line Business Mailing Address", "Provider Second Line Business Mailing Address",
    "Provider Business Mailing Address City Name", "Provider Business Mailing Address State Name",
    "Provider Business Mailing Address Postal Code", "Provider Business Mailing Address Country Code (If outside U.S.)",
    "Provider Business Mailing Address Telephone Number", "Provider Enumeration Date", "Last Update Date",
    "NPI Deactivation Date", "NPI Reactivation Date", "Is Sole Proprietor",
]
for slot in range(1, 16):
    HEADERS.extend([f"Healthcare Provider Taxonomy Code_{slot}", f"Provider License Number_{slot}",
                    f"Provider License Number State Code_{slot}", f"Healthcare Provider Primary Taxonomy Switch_{slot}"])


def provider(npi, **changes):
    row = {"NPI": npi, "Entity Type Code": "1", "Provider Last Name (Legal Name)": "DOE",
           "Provider First Name": "JANE", "Provider Credential Text": "MD",
           "Provider First Line Business Practice Location Address": "1 MAIN ST",
           "Provider Business Practice Location Address City Name": "RICHMOND",
           "Provider Business Practice Location Address State Name": "VA",
           "Provider Business Practice Location Address Postal Code": "232190000",
           "Provider Business Practice Location Address Country Code (If outside U.S.)": "US",
           "Provider Enumeration Date": "01/01/2020", "Last Update Date": "01/01/2025",
           "Is Sole Proprietor": "Y", "Healthcare Provider Taxonomy Code_1": "207Q00000X",
           "Healthcare Provider Primary Taxonomy Switch_1": "Y", "Provider License Number_1": "123",
           "Provider License Number State Code_1": "VA"}
    row.update(changes)
    return row


@pytest.fixture
def archive(tmp_path):
    def make(name, rows, *, member="npidata_pfile_fixture.csv", quoting=csv.QUOTE_MINIMAL):
        content = io.StringIO(newline="")
        writer = csv.DictWriter(content, fieldnames=HEADERS, lineterminator="\r\n", quoting=quoting)
        writer.writeheader()
        writer.writerows(rows)
        path = tmp_path / f"{name}.zip"
        with ZipFile(path, "w", ZIP_DEFLATED) as zf:
            zf.writestr(member, content.getvalue())
            zf.writestr(member.removesuffix(".csv") + "_fileheader.csv", ",".join(HEADERS))
            zf.writestr(member.replace("npidata_", "pl_", 1), ",".join(("NPI", *_SECONDARY)) + "\n")
            zf.writestr("README.txt", "Synthetic fixture")
        return path
    return make


@pytest.fixture
def db():
    dsn = os.environ.get("NPPES_TEST_DSN")
    if not dsn:
        pytest.skip("NPPES_TEST_DSN is not set")
    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql

    schema = "nppes_test_" + uuid.uuid4().hex
    admin = psycopg.connect(dsn, autocommit=True)
    conn = None
    try:
        admin.execute(sql.SQL("CREATE SCHEMA {} ").format(sql.Identifier(schema)))
        conn = psycopg.connect(dsn, autocommit=True,
                               options=f"-c search_path={schema},public")
        # btree_gist may already be installed by the phase-one migration.
        conn.execute("CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public")
        for filename in (
            "01_schema_audit.sql", "02_schema_dimensions.sql", "03_schema_facts.sql",
            "04_schema_staging.sql", "05_schema_child_batches.sql", "06_schema_open_payment_batches.sql",
        ):
            conn.execute((ROOT / "sql" / filename).read_text())
        yield conn
    finally:
        if conn is not None:
            conn.close()
        admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        admin.close()


def load(db, path, day, mode="incremental"):
    return load_nppes(db, path, mode=mode, as_of=date.fromisoformat(day), states=["VA"],
                      source_url="https://example.test/nppes.zip", source_version=day)


def periods(db, npi):
    return db.execute("""SELECT lower(valid_period), upper(valid_period), provider_status,
        primary_practice_state, primary_taxonomy_code, previous_practice_state,
        previous_primary_taxonomy_code FROM dim_provider WHERE npi = %s
        ORDER BY lower(valid_period)""", (npi,)).fetchall()


def test_history_reconciliation_and_replay(db, archive):
    a, b, c = "1000000001", "1000000002", "1000000003"
    baseline = archive("baseline", [provider(a), provider(b), provider(c),
                                    provider("1000000004", **{"Provider Business Practice Location Address State Name": "MD"})])
    first = load(db, baseline, "2025-01-01", "full")
    assert first["rows_inserted"] == 3
    assert periods(db, a)[0][:3] == (date(2020, 1, 1), None, "ACTIVE")
    assert db.execute("SELECT count(*) FROM dim_provider WHERE npi = '1000000004'").fetchone()[0] == 0

    # Text-only corrections preserve coverage rather than splitting a version.
    correction = archive("correction", [provider(a, **{"Provider Credential Text": "DO"})])
    patch = load(db, correction, "2025-02-01")
    assert patch["rows_scd1_patched"] == 1
    assert len(periods(db, a)) == 1
    assert db.execute("SELECT credential_text FROM dim_provider WHERE npi = %s", (a,)).fetchone()[0] == "DO"
    assert periods(db, b)[0][1] is None  # omission from a weekly file is harmless

    specialty = archive("specialty", [provider(a, **{"Provider Credential Text": "DO",
                                      "Healthcare Provider Taxonomy Code_1": "208D00000X"})])
    split = load(db, specialty, "2025-03-01")
    assert split["rows_scd2_split"] == 1
    history = periods(db, a)
    assert len(history) == 2
    assert history[0][1] == history[1][0] == date(2025, 3, 1)
    assert history[1][4] == "208D00000X"
    assert history[1][6] == "207Q00000X"

    # The filter must retain tracked NPIs with blank and out-of-scope states.
    changes = archive("closures", [provider(a, **{"Provider Business Practice Location Address State Name": "MD"}),
                                   {"NPI": b, "NPI Deactivation Date": "03/29/2025"}])
    closed = load(db, changes, "2025-04-01")
    assert closed["rows_moved_out"] == 1
    assert closed["rows_deactivated"] == 1
    assert periods(db, a)[-1][1] == date(2025, 4, 1)
    assert periods(db, b)[-1][1] == date(2025, 3, 29)
    assert periods(db, c)[-1][1] is None

    full = archive("full_missing", [provider("1000000005")])
    load(db, full, "2025-05-01", "full")
    assert periods(db, c)[-1][1] == date(2025, 5, 1)
    counts = db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone()
    replay = load(db, full, "2025-05-01", "full")
    assert replay["replayed"] is True
    assert db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone() == counts
    assert db.execute("SELECT count(*) FROM provider_change_audit WHERE old_payload IS NOT NULL AND new_payload IS NOT NULL").fetchone()[0] >= 1


def test_same_day_changed_snapshot_rolls_back(db, archive):
    npi = "1000000001"
    load(db, archive("original", [provider(npi)]), "2025-01-01", "full")
    initial_change = archive("initial_change", [provider(npi, **{"Healthcare Provider Taxonomy Code_1": "208D00000X"})])
    load(db, initial_change, "2025-02-01")
    before = periods(db, npi)
    counts = db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone()
    changed = archive("changed", [provider(npi, **{"Healthcare Provider Taxonomy Code_1": "207R00000X"})])
    with pytest.raises(ValueError, match="Batch date must be after"):
        load(db, changed, "2025-02-01", "incremental")
    assert periods(db, npi) == before
    assert db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone() == counts


def test_stream_keeps_tracked_deactivation_and_move(archive):
    rows = [provider("1000000001"),
            provider("1000000002", **{"Provider Business Practice Location Address State Name": "MD"}),
            provider("1000000003", **{"Provider Business Practice Location Address State Name": "", "NPI Deactivation Date": "04/01/2025"}),
            provider("1000000004", **{"Provider Business Practice Location Address State Name": "MD"})]
    result = list(stream_nppes(archive("filter", rows), ["VA"], {"1000000002", "1000000003"}))
    assert [row[0] for row in result] == ["1000000001", "1000000002", "1000000003"]
    assert [row[-1] for row in result] == ["ACTIVE", "MOVED_OUT_OF_STATE", "DEACTIVATED"]
    assert result[0][8] == date(2020, 1, 1)
    assert result[2][10] == date(2025, 4, 1)


def test_stream_rejects_ambiguous_tracked_blank_state(archive):
    row = provider("1000000001", **{"Provider Business Practice Location Address State Name": ""})
    with pytest.raises(ValueError, match="blank practice state"):
        list(stream_nppes(archive("blank", [row]), ["VA"], {"1000000001"}))


def test_baseline_retains_known_deactivated_history(db, archive):
    npi = "1000000010"
    inactive = provider(npi, **{"NPI Deactivation Date": "12/01/2024"})
    load(db, archive("historic_deactivation", [inactive]), "2025-01-01", "full")
    assert periods(db, npi)[0][:3] == (date(2020, 1, 1), date(2024, 12, 1), "ACTIVE")
    assert db.execute("SELECT change_category FROM provider_change_audit WHERE npi = %s", (npi,)).fetchone() == ("DEACTIVATED",)


def test_preserves_known_reactivation_gaps(db, archive):
    a, b, c = "1000000010", "1000000011", "1000000012"
    historical = provider(a, **{
        "NPI Deactivation Date": "10/10/2024", "NPI Reactivation Date": "11/10/2024"
    })
    load(db, archive("baseline", [historical, provider(b), provider(c)]), "2025-01-01", "full")
    assert [(lo, hi) for lo, hi, *_ in periods(db, a)] == [
        (date(2020, 1, 1), date(2024, 10, 10)), (date(2024, 11, 10), None)
    ]
    load(db, archive("deactivation", [{"NPI": b, "NPI Deactivation Date": "01/28/2025"}]),
         "2025-02-01")
    reactivated = provider(b, **{
        "NPI Deactivation Date": "01/28/2025", "NPI Reactivation Date": "02/07/2025"
    })
    paired = provider(c, **{
        "NPI Deactivation Date": "02/02/2025", "NPI Reactivation Date": "02/06/2025"
    })
    batch = load(db, archive("reactivated", [reactivated, paired]), "2025-02-08")
    assert batch["rows_scd2_split"] == 1
    assert [(lo, hi) for lo, hi, *_ in periods(db, b)] == [
        (date(2020, 1, 1), date(2025, 1, 28)), (date(2025, 2, 7), None)
    ]
    assert [(lo, hi) for lo, hi, *_ in periods(db, c)] == [
        (date(2020, 1, 1), date(2025, 2, 2)), (date(2025, 2, 6), None)
    ]


def test_rejects_weekly_archive_in_full_mode(db, archive):
    a, b = "1000000010", "1000000011"
    baseline = archive("monthly", [provider(a), provider(b)], member="npidata_pfile_20050523-20250101.csv")
    load(db, baseline, "2025-01-01", "full")
    weekly = archive("weekly", [provider(a)], member="npidata_pfile_20250102-20250108.csv")
    with pytest.raises(ValueError, match="requires --mode incremental --as-of 2025-01-08"):
        load(db, weekly, "2025-01-08", "full")
    load(db, weekly, "2025-01-08")
    assert periods(db, b)[0][1] is None


def test_stream_handles_quoted_delimiters_and_line_breaks(archive, monkeypatch):
    monkeypatch.setattr("nppes_ledger.stream_nppes._READ_SIZE", 128)
    org_name = 'Example "Medical", Group\nSuite A'
    organization = provider("1000000010", **{
        "Entity Type Code": "2", "Provider Organization Name (Legal Business Name)": org_name
    })
    outside = provider("1000000011", **{"Provider Business Practice Location Address State Name": "MD"})
    path = archive("quoted", [outside, organization], quoting=csv.QUOTE_ALL)
    rows = list(stream_nppes(path, {"VA"}, set()))
    assert len(rows) == 1
    assert rows[0][2] == org_name


def test_stream_maps_explicit_dba_and_tracks_foreign_moves(archive):
    dba = provider("1000000010", **{
        "Entity Type Code": "2", "Provider Other Organization Name": "Example DBA",
        "Provider Other Organization Name Type Code": "3",
    })
    reference = provider("1000000011", **{
        "Entity Type Code": "2", "Provider Other Organization Name": "<UNAVAIL>",
        "Provider Other Organization Name Type Code": "6",
    })
    foreign = provider("1000000012", **{
        "Provider Business Practice Location Address Country Code (If outside U.S.)": "CA",
        "Provider Business Practice Location Address State Name": "ONTARIO",
    })
    rows = list(stream_nppes(archive("dba", [dba, reference, foreign]), {"VA"}, {"1000000012"}))
    assert rows[0][3] == "Example DBA"
    assert rows[1][3] is None
    assert rows[2][5] is None
    assert rows[2][-1] == "MOVED_OUT_OF_STATE"


def test_concurrent_exact_replay_commits_once(db, archive):
    import psycopg

    schema = db.execute("SELECT current_schema()").fetchone()[0]
    baseline = archive("concurrent_baseline", [provider("1000000010")])

    def replay():
        with psycopg.connect(
            os.environ["NPPES_TEST_DSN"], autocommit=True, options=f"-c search_path={schema},public"
        ) as conn:
            return load(conn, baseline, "2025-01-01", "full")

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: replay(), range(2)))
    assert sorted(result["replayed"] for result in results) == [False, True]
    assert len({result["batch_id"] for result in results}) == 1
    assert db.execute("SELECT count(*) FROM provider_change_audit").fetchone() == (1,)


def test_invalid_row_rolls_back_batch_and_staging(db, archive):
    npi = "1000000001"
    load(db, archive("valid", [provider(npi)]), "2025-01-01", "full")
    before = periods(db, npi)
    counts = db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone()
    malformed = archive("invalid", [provider(npi, **{"Provider Credential Text": "DO"}),
                                    provider("1000000002", **{"Provider Enumeration Date": "not a date"})])
    with pytest.raises(ValueError, match="invalid.*Date"):
        load(db, malformed, "2025-02-01")
    assert periods(db, npi) == before
    assert db.execute("SELECT (SELECT count(*) FROM ingest_batch_log), (SELECT count(*) FROM provider_change_audit)").fetchone() == counts
    # A failed COPY/parse must not prevent a subsequent valid transaction.
    result = load(db, archive("retry", [provider(npi, **{"Provider Credential Text": "DO"})]), "2025-02-01")
    assert result["rows_scd1_patched"] == 1
