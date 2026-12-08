"""Synthetic Open Payments ingestion and temporal integrity regressions."""

import csv
from datetime import date
from decimal import Decimal

import httpx
import pytest

from nppes_ledger.load_payments import load_payments
from nppes_ledger import stream_payments
from test_nppes_ingestion import archive, db, load, provider  # shared isolated-schema fixtures


HEADERS = [
    "record_id", "covered_recipient_npi", "date_of_payment", "program_year",
    "applicable_manufacturer_or_applicable_gpo_making_payment_id",
    "applicable_manufacturer_or_applicable_gpo_making_payment_name",
    "total_amount_of_payment_usdollars", "nature_of_payment_or_transfer_of_value",
    "form_of_payment_or_transfer_of_value", "recipient_state", "dispute_status_for_publication",
] + [
    f"{prefix}{number}" for number in range(1, 6) for prefix in (
        "product_category_or_therapeutic_area_", "name_of_drug_or_biological_or_device_or_medical_supply_",
    )
]


def payment(record_id, npi="1000000001", day="01/01/2025", **changes):
    row = dict.fromkeys(HEADERS, "")
    row.update(record_id=str(record_id), covered_recipient_npi=npi, date_of_payment=day,
               program_year="2025", total_amount_of_payment_usdollars="12.50",
               applicable_manufacturer_or_applicable_gpo_making_payment_name="Example Inc",
               recipient_state="VA")
    row.update(changes)
    return row


@pytest.fixture
def payments_csv(tmp_path):
    def write(name, rows, headers=HEADERS):
        path = tmp_path / (name + ".csv")
        with path.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=headers)
            writer.writeheader()
            writer.writerows(rows)
        return path
    return write


def ingest(db, path):
    return load_payments(db, states=["VA"], csv_path=path, year=2025,
                         as_of=date(2026, 6, 30), source_url="https://example.test/payments.csv")


def reasons(db):
    return dict(db.execute("SELECT rejection_reason, count(*) FROM fact_open_payment_quarantine GROUP BY 1").fetchall())


def counts(db):
    return db.execute("""SELECT (SELECT count(*) FROM ingest_batch_log),
        (SELECT count(*) FROM fact_open_payment),
        (SELECT count(*) FROM fact_open_payment_quarantine),
        (SELECT count(*) FROM stg_open_payment)""").fetchone()


def test_temporal_boundaries_and_reason_counts(db, archive, payments_csv):
    late, inactive, moved = "1000000001", "1000000002", "1000000003"
    baseline = [provider(late, **{"Provider Enumeration Date": "01/02/2025"}),
                provider(inactive), provider(moved)]
    load(db, archive("baseline", baseline), "2025-01-02", "full")
    load(db, archive("deactivate", [{"NPI": inactive, "NPI Deactivation Date": "06/01/2025"},
                                    provider(moved, **{"Provider Business Practice Location Address State Name": "MD"})]), "2025-06-01")
    load(db, archive("return", [provider(inactive, **{"NPI Deactivation Date": "06/01/2025", "NPI Reactivation Date": "08/01/2025"}),
                               provider(moved)]), "2025-08-01")
    rows = [payment(1, late, "01/01/2025"), payment(2, late, "01/02/2025"),
            payment(3, inactive, "05/31/2025"), payment(4, inactive, "06/01/2025"),
            payment(5, inactive, "07/01/2025"), payment(6, inactive, "08/01/2025"),
            payment(7, moved, "06/01/2025"), payment(8, moved, "08/01/2025"),
            payment(9, late, "12/31/2025"), payment(10, "9999999999"),
            payment(11, "not-an-npi"), payment(12, ""), payment(13, "123"),
            payment(14, inactive, "01/01/2025")]
    result = ingest(db, payments_csv("boundaries", rows))
    assert (result["rows_staged"], result["rows_inserted"], result["rows_quarantined"]) == (14, 6, 8)
    assert result["rows_duplicates"] == 0
    assert reasons(db) == {"PRE_ENUMERATION": 1, "POST_DEACTIVATION": 2,
                           "OUT_OF_SCOPE_GAP": 1, "UNKNOWN_NPI": 4}
    assert {r[0] for r in db.execute("SELECT record_id FROM fact_open_payment")} == {2, 3, 6, 8, 9, 14}


def test_duplicates_and_replay_are_accounted_for(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    original = payment(101)
    first = payments_csv("first", [original, original, payment(102)])
    result = ingest(db, first)
    assert (result["rows_staged"], result["rows_inserted"], result["rows_duplicates"]) == (3, 2, 1)
    before = counts(db)
    assert ingest(db, first)["replayed"] is True
    assert counts(db) == before
    conflict = payment(101, total_amount_of_payment_usdollars="99.00")
    second = ingest(db, payments_csv("second", [original, conflict, payment(103),
                                                    payment(104), payment(104, total_amount_of_payment_usdollars="14.00")]))
    assert (second["rows_staged"], second["rows_inserted"], second["rows_duplicates"]) == (5, 1, 1)
    assert db.execute("SELECT amount_usd FROM fact_open_payment WHERE record_id = 101").fetchone()[0] == 12.50
    assert db.execute("SELECT count(*) FROM fact_open_payment").fetchone() == (3,)
    assert reasons(db).get("DUPLICATE_RECORD", 0) == result["rows_quarantined"] + second["rows_quarantined"]


def test_invalid_fields_are_quarantined(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    rows = [payment(201, total_amount_of_payment_usdollars="not-money"),
            payment(202, date_of_payment="not-a-date"),
            payment(203, applicable_manufacturer_or_applicable_gpo_making_payment_name=""),
            payment(204, program_year="bad-year"), payment("bad-id"), payment(205)]
    result = ingest(db, payments_csv("invalid", rows))
    assert result["rows_staged"] == 6
    assert result["rows_inserted"] == 1
    assert result["rows_quarantined"] == 5
    assert reasons(db) == {"INVALID_PAYMENT": 5}


def test_missing_header_rolls_back_batch(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    before = counts(db)
    malformed = payments_csv("malformed", [{"record_id": "1"}], headers=["record_id"])
    with pytest.raises((ValueError, KeyError)):
        ingest(db, malformed)
    assert counts(db) == before
    assert ingest(db, payments_csv("retry", [payment(1)]))["rows_inserted"] == 1


def test_rejects_payments_without_full_scope_baseline(db, payments_csv):
    before = counts(db)
    with pytest.raises(ValueError):
        ingest(db, payments_csv("no-baseline", [payment(1)]))
    assert counts(db) == before


def test_parser_failure_after_first_row_rolls_back(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    before = counts(db)
    path = payments_csv("partial", [payment(1)])
    with path.open("a", encoding="utf-8") as output:
        output.write("too,few,columns\n")
    with pytest.raises(ValueError):
        ingest(db, path)
    assert counts(db) == before
    assert ingest(db, payments_csv("valid_retry", [payment(1)]))["rows_inserted"] == 1


def test_native_temporal_fk_rejects_uncovered_date(db, archive):
    import psycopg

    load(db, archive("baseline", [provider("1000000001", **{
        "Provider Enumeration Date": "01/02/2025"})]), "2025-01-02", "full")
    batch_id = db.execute("SELECT batch_id FROM ingest_batch_log LIMIT 1").fetchone()[0]
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        with db.transaction():
            db.execute("""INSERT INTO fact_open_payment
                (record_id, npi, payment_date, program_year, manufacturer_name, amount_usd, source_batch_id)
                VALUES (500, '1000000001', DATE '2025-01-01', 2025, 'Example', 1, %s)""", (batch_id,))


def test_late_observed_provider_has_distinct_inactivity_and_scope_gaps(db, archive, payments_csv):
    npi = "1000000002"
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    observed = provider(npi, **{"NPI Deactivation Date": "06/01/2025", "NPI Reactivation Date": "08/01/2025"})
    load(db, archive("observed", [observed]), "2025-10-01")
    ingest(db, payments_csv("late_observation", [
        payment(301, npi, "07/01/2025"), payment(302, npi, "09/01/2025"), payment(303, npi, "10/01/2025"),
    ]))
    assert dict(db.execute("SELECT record_id, rejection_reason FROM fact_open_payment_quarantine")) == {
        301: "POST_DEACTIVATION", 302: "OUT_OF_SCOPE_GAP",
    }
    assert db.execute("SELECT record_id FROM fact_open_payment").fetchall() == [(303,)]


def test_payment_amounts_preserve_signed_and_exact_cents(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    result = ingest(db, payments_csv("amounts", [
        payment(401, total_amount_of_payment_usdollars="-12.3400"),
        payment(402, total_amount_of_payment_usdollars="0"),
        payment(403, total_amount_of_payment_usdollars="1.001"),
    ]))
    assert result["rows_inserted"] == 2
    assert reasons(db) == {"INVALID_PAYMENT": 1}
    assert db.execute("SELECT amount_usd FROM fact_open_payment ORDER BY record_id").fetchall() == [
        (Decimal("-12.34"),), (Decimal("0.00"),),
    ]


def test_invalidating_provider_revision_rolls_back(db, archive, payments_csv):
    import psycopg

    npi = "1000000001"
    load(db, archive("baseline", [provider(npi)]), "2025-01-01", "full")
    ingest(db, payments_csv("accepted", [payment(501, npi, "07/01/2025")]))
    before = counts(db)
    correction = archive("late_deactivation", [{"NPI": npi, "NPI Deactivation Date": "06/01/2025"}])
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        load(db, correction, "2025-08-01")
    assert counts(db) == before
    assert db.execute("SELECT upper_inf(valid_period) FROM dim_provider WHERE npi = %s", (npi,)).fetchone() == (True,)


def test_api_keyset_and_revision_checks(monkeypatch):
    monkeypatch.setattr(stream_payments, "_PAGE_SIZE", 2)
    requests = []

    def api_row(record_id):
        row = dict.fromkeys(stream_payments._PROPERTIES)
        row.update(payment(record_id), payment_publication_date="06/30/2026")
        return row

    def post(client, request):
        requests.append(request)
        if len(requests) == 1:
            return {"results": [api_row(10), api_row(20)], "count": 3}
        if len(requests) == 2:
            return {"results": [api_row(30)]}
        return {"results": [{"record_id": "10"}], "count": 3}

    monkeypatch.setattr(stream_payments, "_post", post)
    assert [row[0] for row in stream_payments.stream_payments_api(["va"])] == [10, 20, 30]
    assert requests[0]["count"] is True
    assert requests[1]["count"] is False
    assert requests[1]["conditions"][-1] == {"property": "record_id", "value": "20", "operator": ">"}
    assert all({"property": "recipient_state", "value": "VA", "operator": "="} in item["conditions"] for item in requests)

    monkeypatch.setattr(stream_payments, "_post", lambda *_: {
        "results": [dict(api_row(10), payment_publication_date="12/31/2026")], "count": 1,
    })
    with pytest.raises(ValueError, match="publication date"):
        list(stream_payments.stream_payments_api(["VA"]))


def test_api_decimal_literals_are_validated_without_float_rounding():
    def response(request):
        return httpx.Response(200, content=b'{"total_amount_of_payment_usdollars": 9999999999.9900001}')

    with httpx.Client(transport=httpx.MockTransport(response)) as client:
        raw = stream_payments._post(client, {})
    assert raw["total_amount_of_payment_usdollars"] == "9999999999.9900001"
    assert stream_payments._normalize(raw)[6] is None


def test_bulk_header_preserves_mapped_fields_and_later_product_slots(db, archive, payments_csv):
    load(db, archive("baseline", [provider("1000000001")]), "2025-01-01", "full")
    with pytest.raises(ValueError, match="missing required columns"):
        ingest(db, payments_csv("missing_nature", [], [field for field in HEADERS if field != "nature_of_payment_or_transfer_of_value"]))
    path = payments_csv("fifth_product", [payment(
        601, product_category_or_therapeutic_area_5="Device",
        name_of_drug_or_biological_or_device_or_medical_supply_5="Example",
    )])
    assert ingest(db, path)["rows_inserted"] == 1
    assert db.execute("SELECT product_category, product_name FROM fact_open_payment").fetchone() == ("Device", "Example")
