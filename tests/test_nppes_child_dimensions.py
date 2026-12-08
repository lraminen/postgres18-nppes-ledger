"""Integration coverage for temporal NPPES locations and taxonomies.

All archive records are synthetic; secondary-location headers follow the CMS
November 2026 NPPES V2 dissemination file header.
"""
import csv
from datetime import date
import io
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from test_nppes_ingestion import HEADERS, db, load, periods, provider  # noqa: F401


SECONDARY_HEADERS = [
    "NPI", "Provider Secondary Practice Location Address- Address Line 1",
    "Provider Secondary Practice Location Address-  Address Line 2",
    "Provider Secondary Practice Location Address - City Name",
    "Provider Secondary Practice Location Address - State Name",
    "Provider Secondary Practice Location Address - Postal Code",
    "Provider Secondary Practice Location Address - Country Code (If outside U.S.)",
    "Provider Secondary Practice Location Address - Telephone Number",
    "Provider Secondary Practice Location Address - Telephone Extension",
    "Provider Practice Location Address - Fax Number",
]


@pytest.fixture
def child_archive(tmp_path):
    def make(name, rows, secondary=()):
        path = tmp_path / f"{name}.zip"
        with ZipFile(path, "w", ZIP_DEFLATED) as zf:
            for member, headers, records in (
                ("npidata_pfile_fixture.csv", HEADERS, rows),
                ("pl_pfile_fixture.csv", SECONDARY_HEADERS, secondary),
            ):
                content = io.StringIO(newline="")
                writer = csv.DictWriter(content, fieldnames=headers, lineterminator="\r\n")
                writer.writeheader()
                writer.writerows(records)
                zf.writestr(member, content.getvalue())
            zf.writestr("README.txt", f"Synthetic fixture: {name}")
        return path
    return make


def secondary(npi, line="2 SIDE ST", phone="5552223333"):
    return dict(zip(SECONDARY_HEADERS, [npi, line, "", "RICHMOND", "VA", "23219", "US", phone, "", ""]))


def rich_provider(npi, **changes):
    data = {
        "Provider Business Practice Location Address Telephone Number": "5551112222",
        "Provider First Line Business Mailing Address": "3 MAIL ST",
        "Provider Business Mailing Address City Name": "RICHMOND",
        "Provider Business Mailing Address State Name": "VA",
        "Provider Business Mailing Address Postal Code": "23219",
        "Provider Business Mailing Address Country Code (If outside U.S.)": "US",
        "Provider Business Mailing Address Telephone Number": "5553334444",
        # Same code with a different license state is a separate identity.
        "Healthcare Provider Taxonomy Code_2": "207Q00000X",
        "Provider License Number_2": "MD456",
        "Provider License Number State Code_2": "MD",
        "Healthcare Provider Primary Taxonomy Switch_2": "N",
        # Exercise the last of the fifteen slots.
        "Healthcare Provider Taxonomy Code_15": "208D00000X",
        "Provider License Number_15": "LAST",
        "Provider License Number State Code_15": "VA",
        "Healthcare Provider Primary Taxonomy Switch_15": "N",
    }
    data.update(changes)
    return provider(npi, **data)


def locations(db, npi):
    return db.execute("""SELECT location_role, address_line_1, phone, lower(valid_period), upper(valid_period)
        FROM dim_provider_location WHERE npi = %s ORDER BY location_role, address_line_1, lower(valid_period)""", (npi,)).fetchall()


def taxonomies(db, npi):
    return db.execute("""SELECT taxonomy_code, license_state, license_number, is_primary,
        lower(valid_period), upper(valid_period) FROM dim_provider_taxonomy
        WHERE npi = %s ORDER BY taxonomy_code, license_state, lower(valid_period)""", (npi,)).fetchall()


def counts(db):
    return db.execute("""SELECT (SELECT count(*) FROM dim_provider_location),
        (SELECT count(*) FROM dim_provider_taxonomy), (SELECT count(*) FROM ingest_batch_log),
        (SELECT count(*) FROM nppes_child_batch_log), (SELECT count(*) FROM nppes_child_observation),
        (SELECT count(*) FROM nppes_child_coverage_audit)""").fetchone()


def remove_child_history(db):
    """Simulate upgrading a Phase 2 database with provider history only."""
    db.execute("DELETE FROM nppes_child_observation")
    db.execute("DELETE FROM nppes_child_coverage_audit")
    db.execute("DELETE FROM dim_provider_location")
    db.execute("DELETE FROM dim_provider_taxonomy")
    db.execute("DELETE FROM nppes_child_batch_log")


def test_child_snapshot_changes_and_exact_replay(db, child_archive):
    npi = "1000000001"
    baseline = child_archive("base", [rich_provider(npi)], [secondary(npi)])
    first = load(db, baseline, "2025-01-01", "full")
    assert first["location_rows_inserted"] == 3
    assert first["taxonomy_rows_inserted"] == 3
    assert {(r[0], r[1]) for r in locations(db, npi)} == {
        ("PRIMARY_PRACTICE", "1 MAIN ST"), ("SECONDARY_PRACTICE", "2 SIDE ST"), ("MAILING", "3 MAIL ST")}
    assert {(r[0], r[1], r[2], r[3]) for r in taxonomies(db, npi)} == {
        ("207Q00000X", "VA", "123", True), ("207Q00000X", "MD", "MD456", False),
        ("208D00000X", "VA", "LAST", False)}
    before = counts(db)
    assert load(db, baseline, "2025-01-01", "full")["replayed"] is True
    assert counts(db) == before
    unchanged = child_archive("unchanged", [rich_provider(npi)], [secondary(npi)])
    result = load(db, unchanged, "2025-02-01")
    assert all(result[k] == 0 for k in ("location_rows_inserted", "location_rows_closed", "taxonomy_rows_inserted", "taxonomy_rows_closed"))
    changed = rich_provider(npi, **{
        "Provider Business Practice Location Address Telephone Number": "5559990000",
        "Provider License Number_1": "NEW",
        "Healthcare Provider Primary Taxonomy Switch_1": "N",
        "Healthcare Provider Primary Taxonomy Switch_15": "Y",
        "Healthcare Provider Taxonomy Code_2": "",
        "Provider License Number_2": "", "Provider License Number State Code_2": "",
        "Healthcare Provider Primary Taxonomy Switch_2": "",
    })
    result = load(db, child_archive("changed", [changed]), "2025-03-01")
    assert result["location_rows_closed"] == 2  # primary phone changed, secondary removed
    assert result["location_rows_inserted"] == 1
    assert result["taxonomy_rows_closed"] == 3
    assert result["taxonomy_rows_inserted"] == 2
    primary = [r for r in locations(db, npi) if r[0] == "PRIMARY_PRACTICE"]
    assert [(r[2], r[3], r[4]) for r in primary] == [
        ("5551112222", date(2020, 1, 1), date(2025, 3, 1)),
        ("5559990000", date(2025, 3, 1), None)]
    assert [r for r in taxonomies(db, npi) if r[1] == "MD"][0][-1] == date(2025, 3, 1)
    assert {(r[2], r[3]) for r in taxonomies(db, npi) if r[-1] is None} == {("NEW", False), ("LAST", True)}


def test_absence_and_deactivation_reactivation_follow_parent(db, child_archive):
    a, b = "1000000001", "1000000002"
    load(db, child_archive("base", [rich_provider(a), rich_provider(b)], [secondary(a), secondary(b)]), "2025-01-01", "full")
    load(db, child_archive("weekly", [rich_provider(a)], [secondary(a)]), "2025-02-01")
    assert all(row[-1] is None for row in locations(db, b) + taxonomies(db, b))
    load(db, child_archive("deactivate", [{"NPI": a, "NPI Deactivation Date": "02/15/2025"}]), "2025-02-20")
    assert all(row[-1] == date(2025, 2, 15) for row in locations(db, a) + taxonomies(db, a))
    reactivated = rich_provider(a, **{"NPI Deactivation Date": "02/15/2025", "NPI Reactivation Date": "02/25/2025"})
    load(db, child_archive("reactivate", [reactivated], [secondary(a)]), "2025-03-01")
    parent_periods = [(r[0], r[1]) for r in periods(db, a)]
    assert parent_periods == [(date(2020, 1, 1), date(2025, 2, 15)), (date(2025, 2, 25), None)]
    for role in ("PRIMARY_PRACTICE", "MAILING", "SECONDARY_PRACTICE"):
        assert [(r[-2], r[-1]) for r in locations(db, a) if r[0] == role] == parent_periods
    for code, state in (("207Q00000X", "VA"), ("207Q00000X", "MD"), ("208D00000X", "VA")):
        assert [(r[-2], r[-1]) for r in taxonomies(db, a) if r[:2] == (code, state)] == parent_periods
    load(db, child_archive("full_missing", [reactivated], [secondary(a)]), "2025-04-01", "full")
    assert all(row[-1] == date(2025, 4, 1) for row in locations(db, b) + taxonomies(db, b))


def test_ordered_phase_two_backfill_and_rollback(db, child_archive):
    npi = "1000000001"
    first = child_archive("base", [rich_provider(npi)], [secondary(npi)])
    changed = rich_provider(npi, **{"Provider License Number_1": "NEW"})
    second = child_archive("second", [changed], [secondary(npi)])
    load(db, first, "2025-01-01", "full")
    load(db, second, "2025-02-01")
    expected = (locations(db, npi), taxonomies(db, npi))
    remove_child_history(db)
    before = counts(db)
    with pytest.raises(ValueError):
        load(db, second, "2025-02-01")
    assert counts(db) == before
    assert load(db, first, "2025-01-01", "full")["child_backfilled"] is True
    assert load(db, second, "2025-02-01")["child_backfilled"] is True
    assert (locations(db, npi), taxonomies(db, npi)) == expected
    before = counts(db)
    load(db, second, "2025-02-01")
    assert counts(db) == before


def test_all_fifteen_taxonomy_slots(db, child_archive):
    npi = "1000000003"
    fields = {}
    for slot in range(1, 16):
        fields.update({
            f"Healthcare Provider Taxonomy Code_{slot}": f"{slot:09d}X",
            f"Provider License Number_{slot}": f"LICENSE{slot}",
            f"Provider License Number State Code_{slot}": "VA",
            f"Healthcare Provider Primary Taxonomy Switch_{slot}": "Y" if slot == 1 else "N",
        })
    result = load(db, child_archive("all_slots", [provider(npi, **fields)]), "2025-01-01", "full")
    assert result["taxonomy_rows_inserted"] == 15
    assert {(r[0], r[2], r[3]) for r in taxonomies(db, npi)} == {
        (f"{slot:09d}X", f"LICENSE{slot}", slot == 1) for slot in range(1, 16)}


def test_invalid_secondary_rolls_back_entire_batch(db, child_archive, tmp_path):
    npi = "1000000004"
    baseline = child_archive("good", [rich_provider(npi)], [secondary(npi)])
    load(db, baseline, "2025-01-01", "full")
    before = (counts(db), locations(db, npi), taxonomies(db, npi), periods(db, npi))
    invalid = tmp_path / "invalid.zip"
    # Preserve a valid main record with a change; corrupt only the secondary header.
    changed = child_archive("valid_main", [rich_provider(npi, **{"Provider License Number_1": "NEW"})])
    with ZipFile(changed) as source, ZipFile(invalid, "w", ZIP_DEFLATED) as target:
        target.writestr("npidata_pfile_fixture.csv", source.read("npidata_pfile_fixture.csv"))
        target.writestr("pl_pfile_fixture.csv", "NPI,invalid\n1000000004,x\n")
    with pytest.raises(ValueError):
        load(db, invalid, "2025-02-01")
    assert (counts(db), locations(db, npi), taxonomies(db, npi), periods(db, npi)) == before


def test_delayed_deactivation_clips_and_audits_superseded_child_observations(db, child_archive):
    npi = "1000000005"
    load(db, child_archive("base", [rich_provider(npi)], [secondary(npi)]), "2025-01-01", "full")
    changed = rich_provider(npi, **{
        "Provider Business Practice Location Address Telephone Number": "5559990000",
        "Provider License Number_1": "NEW",
    })
    load(db, child_archive("child_change", [changed], [secondary(npi)]), "2025-02-01")
    load(db, child_archive("late_deactivation", [{"NPI": npi, "NPI Deactivation Date": "01/15/2025"}]), "2025-03-01")
    assert all(row[-1] == date(2025, 1, 15) for row in locations(db, npi) + taxonomies(db, npi))
    assert {r[2] for r in locations(db, npi) if r[0] == "PRIMARY_PRACTICE"} == {"5551112222"}
    assert {r[2] for r in taxonomies(db, npi) if r[:2] == ("207Q00000X", "VA")} == {"123"}
    audit = db.execute("SELECT dimension, prior_version FROM nppes_child_coverage_audit WHERE npi = %s", (npi,)).fetchall()
    assert any(kind == "location" and row["phone"] == "5559990000" for kind, row in audit)
    assert any(kind == "taxonomy" and row["license_number"] == "NEW" for kind, row in audit)


def test_delayed_reactivation_after_unrelated_weekly_batch(db, child_archive):
    npi, other = "1000000006", "1000000007"
    load(db, child_archive("base", [rich_provider(npi), rich_provider(other)], [secondary(npi), secondary(other)]), "2025-01-01", "full")
    load(db, child_archive("deactivated", [{"NPI": npi, "NPI Deactivation Date": "01/20/2025"}]), "2025-02-01")
    load(db, child_archive("unrelated", [rich_provider(other)], [secondary(other)]), "2025-03-01")
    reactivated = rich_provider(npi, **{"NPI Deactivation Date": "01/20/2025", "NPI Reactivation Date": "02/20/2025"})
    load(db, child_archive("reactivated", [reactivated], [secondary(npi)]), "2025-04-01")
    expected = [(date(2020, 1, 1), date(2025, 1, 20)), (date(2025, 2, 20), None)]
    assert [(r[0], r[1]) for r in periods(db, npi)] == expected
    for role in ("PRIMARY_PRACTICE", "MAILING", "SECONDARY_PRACTICE"):
        assert [(r[-2], r[-1]) for r in locations(db, npi) if r[0] == role] == expected
    for code, state in (("207Q00000X", "VA"), ("207Q00000X", "MD"), ("208D00000X", "VA")):
        assert [(r[-2], r[-1]) for r in taxonomies(db, npi) if r[:2] == (code, state)] == expected


def test_backfill_caps_baseline_at_known_future_move(db, child_archive):
    npi = "1000000008"
    baseline = child_archive("base", [rich_provider(npi)], [secondary(npi)])
    moved = child_archive("moved", [rich_provider(npi, **{"Provider Business Practice Location Address State Name": "MD"})])
    load(db, baseline, "2025-01-01", "full")
    load(db, moved, "2025-02-01")
    expected = (locations(db, npi), taxonomies(db, npi))
    remove_child_history(db)
    assert load(db, baseline, "2025-01-01", "full")["child_backfilled"] is True
    assert locations(db, npi) and taxonomies(db, npi)
    assert all(row[-1] == date(2025, 2, 1) for row in locations(db, npi) + taxonomies(db, npi))
    assert load(db, moved, "2025-02-01")["child_backfilled"] is True
    assert (locations(db, npi), taxonomies(db, npi)) == expected


@pytest.mark.parametrize("intervening", ["none", "omitted", "observed", "changed"])
def test_delayed_pair_forward_and_backfill_match(db, child_archive, intervening):
    npi, other = "1000000009", "1000000010"
    baseline = child_archive("base", [rich_provider(npi), rich_provider(other)], [secondary(npi)])
    paired = rich_provider(npi, **{
        "NPI Deactivation Date": "01/20/2025", "NPI Reactivation Date": "02/20/2025",
        "Provider Business Practice Location Address Telephone Number": "5559999999",
    })
    update = child_archive("paired", [paired], [secondary(npi)])
    sequence = [(baseline, "2025-01-01", "full")]
    if intervening == "omitted":
        sequence.append((child_archive("between", [rich_provider(other)]), "2025-02-25", "incremental"))
    if intervening in ("observed", "changed"):
        changes = {"Provider Business Practice Location Address Telephone Number": "5557777777"} if intervening == "changed" else {}
        between = child_archive("between", [rich_provider(npi, **changes)], [secondary(npi)])
        sequence.append((between, "2025-02-25", "incremental"))
    sequence.append((update, "2025-03-01", "incremental"))
    for batch in sequence:
        load(db, *batch)
    expected = (locations(db, npi), taxonomies(db, npi))
    assert {(r[2], r[-2], r[-1]) for r in expected[0] if r[0] == "PRIMARY_PRACTICE"} == (
        {("5551112222", date(2020, 1, 1), date(2025, 1, 20))}
        | ({("5559999999", date(2025, 2, 20), None)} if intervening in ("none", "omitted") else {
            ("5551112222" if intervening == "observed" else "5557777777",
             date(2025, 2, 25), date(2025, 3, 1)),
            ("5559999999", date(2025, 3, 1), None),
        })
    )
    remove_child_history(db)
    for batch in sequence:
        load(db, *batch)
    assert (locations(db, npi), taxonomies(db, npi)) == expected


def test_backfill_retains_reactivation_episode_ended_before_its_report(db, child_archive):
    npi = "1000000011"
    baseline = child_archive("base", [rich_provider(npi)], [secondary(npi)])
    reopened = child_archive("reopened", [rich_provider(npi, **{
        "NPI Deactivation Date": "01/10/2025", "NPI Reactivation Date": "02/01/2025",
        "Provider Business Practice Location Address Telephone Number": "5559999999",
    })], [secondary(npi)])
    ended = child_archive("ended", [{"NPI": npi, "NPI Deactivation Date": "02/15/2025"}])
    sequence = [
        (baseline, "2025-01-01", "full"),
        (reopened, "2025-03-01", "incremental"),
        (ended, "2025-04-01", "incremental"),
    ]
    for batch in sequence:
        load(db, *batch)
    expected = (locations(db, npi), taxonomies(db, npi))
    assert ("PRIMARY_PRACTICE", "1 MAIN ST", "5559999999", date(2025, 2, 1), date(2025, 2, 15)) in expected[0]
    remove_child_history(db)
    for batch in sequence:
        load(db, *batch)
    assert (locations(db, npi), taxonomies(db, npi)) == expected
