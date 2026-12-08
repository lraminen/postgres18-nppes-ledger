"""Normalize NPPES locations and taxonomies for the staging tables.

Address identity is the SHA-256 of JSON-encoded, uppercased and whitespace-
collapsed address components; phone is deliberately excluded. Missing country
means US. Duplicate secondary identities prefer an available phone number and
then the lexicographically smallest normalized row.
Taxonomy identity is (NPI, code, license state); duplicates prefer a primary
entry, then an available license number, then the smallest number as text.
"""
from __future__ import annotations

import csv
import hashlib
import json
import re
from collections.abc import Collection, Iterator
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from typing import BinaryIO
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as arrow_csv


_SECONDARY = (
    "Provider Secondary Practice Location Address- Address Line 1",
    "Provider Secondary Practice Location Address-  Address Line 2",
    "Provider Secondary Practice Location Address - City Name",
    "Provider Secondary Practice Location Address - State Name",
    "Provider Secondary Practice Location Address - Postal Code",
    "Provider Secondary Practice Location Address - Country Code (If outside U.S.)",
    "Provider Secondary Practice Location Address - Telephone Number",
)
_MAIN_LOCATIONS = tuple(
    (role, (
        f"Provider First Line Business {kind} Address",
        f"Provider Second Line Business {kind} Address",
        *(f"Provider Business {kind} Address {suffix}" for suffix in (
            "City Name", "State Name", "Postal Code", "Country Code (If outside U.S.)", "Telephone Number",
        )),
    ))
    for kind, role in (("Practice Location", "PRIMARY_PRACTICE"), ("Mailing", "MAILING"))
)
TAXONOMY_SLOTS = tuple(
    (f"Healthcare Provider Taxonomy Code_{slot}", f"Healthcare Provider Primary Taxonomy Switch_{slot}",
     f"Provider License Number_{slot}", f"Provider License Number State Code_{slot}")
    for slot in range(1, 16)
)
MAIN_CHILD_FIELDS = (
    *(field for _, fields in _MAIN_LOCATIONS for field in fields),
    *(field for _, _, number, state in TAXONOMY_SLOTS for field in (number, state)),
)


def _text(value: str) -> str | None:
    return value.strip() or None


def _location(npi: str, role: str, values: list[str]) -> tuple | None:
    line1, line2, city, state, postal, country, phone = map(_text, values)
    if not any((line1, line2, city, state, postal)):
        return None
    country = (country or "US").upper()
    state = state.upper() if state else None
    # Keep the source region in the hash even when CHAR(2) cannot store it.
    identity = [" ".join((part or "").upper().split())
                for part in (line1, line2, city, state, postal, country)]
    if state and len(state) > 2:
        state = None
    if len(country) > 2:
        country = None
    digest = hashlib.sha256(json.dumps(identity, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    return npi, role, digest, line1, line2, city, state, postal, country, phone


def main_locations(row: dict[str, str], npi: str) -> list[tuple]:
    result = []
    for role, fields in _MAIN_LOCATIONS:
        location = _location(npi, role, [row[field] for field in fields])
        if location:
            result.append(location)
    return result


def taxonomy_rows(row: dict[str, str], npi: str) -> list[tuple]:
    selected = {}
    for code_field, switch_field, license_field, state_field in TAXONOMY_SLOTS:
        code = _text(row[code_field])
        if not code:
            continue
        state = _text(row[state_field])
        state = state.upper() if state else None
        if state and len(state) > 2:
            state = None
        license_number = _text(row[license_field])
        switch = row[switch_field].strip().upper()
        primary = True if switch == "Y" else False if switch == "N" else None
        record = (npi, code, primary, license_number, state)
        key = (code, state or "")
        rank = (0 if primary is True else 1 if primary is False else 2, license_number is None, license_number or "")
        if key not in selected or rank < selected[key][0]:
            selected[key] = (rank, record)
    return [selected[key][1] for key in sorted(selected)]


def secondary_member(archive: ZipFile, *, required: bool = False) -> str | None:
    """Find the unique real secondary member, excluding its header companion."""
    members = [name for name in archive.namelist()
               if re.fullmatch(r"pl_pfile_.*\.csv", PurePosixPath(name).name, re.I)
               and not name.lower().endswith("_fileheader.csv")]
    if len(members) > 1 or (required and not members):
        raise ValueError(f"expected one NPPES secondary location CSV, found {len(members)}")
    return members[0] if members else None


def stream_secondary_locations(
    archive: Path | BinaryIO | ZipFile, npis: Collection[str], *, required: bool = False
) -> Iterator[tuple]:
    """Yield deterministic, deduplicated secondary locations for selected NPIs.

    ``required=True`` rejects archives without the official secondary member.
    Rows are filtered in Arrow before conversion to Python; the selected unique
    locations are retained until sorting so conflicting duplicates resolve the
    same way regardless of input order.
    """
    from .stream_nppes import _csv_blocks

    context = nullcontext(archive) if isinstance(archive, ZipFile) else ZipFile(archive)
    with context as zipped:
        member = secondary_member(zipped, required=required)
        if member is None:
            return
        with zipped.open(member) as source:
            first_line = source.readline().decode("utf-8-sig")
            if not first_line:
                raise ValueError("NPPES secondary location CSV is empty")
            header = next(csv.reader([first_line], strict=True))
            if len(set(header)) != len(header):
                raise ValueError("NPPES secondary location CSV has duplicate column names")
            fields = ["NPI", *_SECONDARY]
            missing = [name for name in fields if name not in header]
            if missing:
                raise ValueError(f"NPPES secondary location CSV missing columns: {', '.join(missing)}")
            if not npis:
                return
            wanted = pa.array(sorted(npis), type=pa.string())
            convert = arrow_csv.ConvertOptions(include_columns=fields, column_types={f: pa.string() for f in fields}, strings_can_be_null=False)
            selected = {}
            for block in _csv_blocks(source):
                batch = arrow_csv.read_csv(pa.BufferReader(block),
                    read_options=arrow_csv.ReadOptions(column_names=header, block_size=len(block), use_threads=False),
                    parse_options=arrow_csv.ParseOptions(newlines_in_values=True), convert_options=convert)
                admitted = pc.is_in(pc.utf8_trim_whitespace(batch["NPI"]), value_set=wanted)
                for row in batch.filter(admitted).to_pylist():
                    npi = row["NPI"].strip()
                    location = _location(npi, "SECONDARY_PRACTICE", [row[f] for f in _SECONDARY])
                    if location:
                        key = location[:3]
                        rank = (location[-1] is None, *(value or "" for value in location[3:]))
                        if key not in selected or rank < selected[key][0]:
                            selected[key] = (rank, location)
            for key in sorted(selected):
                yield selected[key][1]
