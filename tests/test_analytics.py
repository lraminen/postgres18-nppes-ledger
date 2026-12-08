"""Regression tests for the analytics scripts against PostgreSQL 18."""

import csv
from datetime import date
from decimal import Decimal
from pathlib import Path

from psycopg.rows import dict_row

from nppes_ledger.load_nppes import load_nppes
from test_nppes_ingestion import archive, db, load, provider  # shared fixtures
from test_open_payments import ingest, payment, payments_csv  # shared fixture and helpers


ANALYTICS = Path(__file__).resolve().parents[1] / "sql" / "analytics"
CMS_VA_SAMPLE = Path(__file__).with_name("fixtures") / "cms_va_sample.csv"


def read_sql(prefix):
    return next(ANALYTICS.glob(f"{prefix}_*.sql")).read_text()


def test_virginia_cms_sample(db, archive, payments_csv):
    with CMS_VA_SAMPLE.open(newline="", encoding="utf-8") as source:
        records = list(csv.DictReader(source))
    # Complete archive/CSV headers with fixture values. The projection contains
    # the published values asserted in the attribution output.
    providers = [
        provider(row["npi"], **{
            "Provider Enumeration Date": row["enumeration_date"],
            "Provider Business Practice Location Address City Name": row["practice_city"],
            "Provider Business Practice Location Address State Name": row["practice_state"],
            "Healthcare Provider Taxonomy Code_1": row["taxonomy_code"],
        })
        for row in records
    ]
    load(db, archive("cms_va", providers), "2026-11-22", "full")
    receipts = [
        payment(
            row["record_id"], row["npi"], row["payment_date"],
            total_amount_of_payment_usdollars=row["amount_usd"],
            nature_of_payment_or_transfer_of_value=row["payment_nature"],
            recipient_state=row["practice_state"],
        )
        for row in records
    ]
    result = ingest(db, payments_csv("cms_va", receipts))
    assert (result["rows_inserted"], result["rows_quarantined"]) == (3, 0)
    with db.cursor(row_factory=dict_row) as cursor:
        actual = {
            row["record_id"]: (
                row["npi"], row["payment_practice_city"], row["payment_practice_state"],
                row["payment_primary_taxonomy"], row["amount_usd"],
            )
            for row in cursor.execute(read_sql("01"))
        }
    assert actual == {
        int(row["record_id"]): (
            row["npi"], row["practice_city"], row["practice_state"],
            row["taxonomy_code"], Decimal(row["amount_usd"]),
        )
        for row in records
    }


def test_payment_attribution_mobility_and_timeline(db, archive, payments_csv):
    moving, inactive, exiting = "1000000001", "1000000002", "1000000003"
    baseline = archive("baseline", [
        provider(moving, **{
            "Healthcare Provider Taxonomy Code_2": "207R00000X",
            "Provider License Number State Code_2": "MD",
        }),
        provider(inactive),
        provider(exiting),
    ])
    new_location = {
        "Provider Business Practice Location Address City Name": "BETHESDA",
        "Provider Business Practice Location Address State Name": "MD",
        "Healthcare Provider Taxonomy Code_1": "208D00000X",
    }
    changes = archive("changes", [
        provider(moving, **new_location),
        {"NPI": inactive, "NPI Deactivation Date": "06/01/2025"},
        provider(exiting, **{"Provider Business Practice Location Address State Name": "NC"}),
    ])
    later = archive("later", [
        provider(moving, **new_location, **{"Is Sole Proprietor": "N"}),
        provider(inactive, **{
            "NPI Deactivation Date": "06/01/2025",
            "NPI Reactivation Date": "08/01/2025",
        }),
    ])
    for path, mode, day in (
        (baseline, "full", "2025-01-01"),
        (changes, "incremental", "2025-06-01"),
        (later, "incremental", "2025-08-01"),
    ):
        load_nppes(db, path, mode=mode, as_of=date.fromisoformat(day), states=["VA", "MD"])

    ingest(db, payments_csv("analytics", [
        payment(1, moving, "05/31/2025"),
        payment(2, moving, "06/01/2025"),
        payment(3, inactive, "05/01/2025"),
        payment(4, inactive, "05/02/2025"),
        payment(5, inactive, "05/31/2025"),
        payment(6, inactive, "06/01/2025"),
        payment(7, inactive, "08/01/2025"),
        payment(8, exiting, "05/31/2025"),
    ]))
    with db.cursor(row_factory=dict_row) as cursor:
        attribution = cursor.execute(read_sql("01")).fetchall()
        assert [row["record_id"] for row in attribution] == [1, 2, 3, 4, 5, 7, 8]
        before, after = attribution[:2]
        assert (before["payment_practice_city"], after["payment_practice_city"]) == ("RICHMOND", "BETHESDA")
        assert (before["payment_primary_taxonomy"], after["payment_primary_taxonomy"]) == (
            "207Q00000X", "208D00000X",
        )
        for field in ("practice_state_changed", "practice_address_changed", "primary_taxonomy_changed"):
            assert before[field] is True
            assert after[field] is False
            assert attribution[-1][field] is None
        assert attribution[-1]["currently_covered"] is False

        cursor.execute(read_sql("02"))
        assert [(r["rejection_reason"], r["quarantined_rows"]) for r in cursor] == [("POST_DEACTIVATION", 1)]
        assert cursor.nextset()
        assert [(r["record_id"], r["days_before_deactivation"]) for r in cursor] == [(4, 30), (5, 1)]

        events = cursor.execute(read_sql("03")).fetchall()
        assert [(r["event"], r["from_state"], r["to_state"], r["specialty_changed"]) for r in events] == [
            ("IN_SCOPE_CHANGE", "VA", "MD", True),
            ("SCOPE_EXIT", "VA", "NC", None),
        ]
        assert all(r["interstate_move"] and r["changed_on"] == date(2025, 6, 1) for r in events)
        assert events[0]["prior_slice_days"] == (date(2025, 6, 1) - date(2020, 1, 1)).days

        cursor.execute(read_sql("04"))
        profile = "SELECT * FROM get_provider_as_of(%s, %s::date)"
        old = cursor.execute(profile, (moving, "2025-05-31")).fetchone()
        assert old["provider"]["primary_practice_state"] == "VA"
        assert {row["taxonomy_code"] for row in old["taxonomies"]} == {"207Q00000X", "207R00000X"}
        assert old["locations"][0]["city"] == "RICHMOND"
        assert (old["ytd_payment_count"], old["ytd_amount_usd"]) == (1, Decimal("12.50"))
        new = cursor.execute(profile, (moving, "2025-06-01")).fetchone()
        assert new["provider"]["primary_practice_state"] == "MD"
        assert {row["taxonomy_code"] for row in new["taxonomies"]} == {"208D00000X"}
        assert (new["ytd_payment_count"], new["ytd_amount_usd"]) == (2, Decimal("25.00"))
        assert cursor.execute(profile, (inactive, "2025-06-01")).fetchone() is None
        assert cursor.execute(profile, (inactive, "infinity")).fetchone() is None
        assert cursor.execute(profile, ("9999999999", "2025-06-01")).fetchone() is None
        resumed = cursor.execute(profile, (inactive, "2025-08-01")).fetchone()
        assert (resumed["ytd_payment_count"], resumed["ytd_amount_usd"]) == (4, Decimal("50.00"))
        next_year = cursor.execute(profile, (inactive, "2026-01-01")).fetchone()
        assert (next_year["ytd_payment_count"], next_year["ytd_amount_usd"]) == (0, Decimal("0"))
