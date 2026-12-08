"""Stream normalized provider rows from a CMS NPPES V.2 ZIP archive.

The iterator emits columns in ``stg_provider`` order.  It reads only the
national provider CSV once, including location and taxonomy child rows.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Collection, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from pathlib import Path, PurePosixPath
from typing import BinaryIO
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as arrow_csv

from .stream_children import MAIN_CHILD_FIELDS, TAXONOMY_SLOTS, main_locations, taxonomy_rows

_STATE = "Provider Business Practice Location Address State Name"
_ENUMERATED = "Provider Enumeration Date"
_UPDATED = "Last Update Date"
_DEACTIVATED = "NPI Deactivation Date"
_REACTIVATED = "NPI Reactivation Date"
_SOLE_PROPRIETOR = "Is Sole Proprietor"
_FIELDS = (
    "NPI",
    "Entity Type Code",
    "Provider Organization Name (Legal Business Name)",
    "Provider Last Name (Legal Name)",
    "Provider First Name",
    "Provider Middle Name",
    "Provider Name Prefix Text",
    "Provider Name Suffix Text",
    "Provider Credential Text",
    "Provider Other Organization Name",
    _STATE, _SOLE_PROPRIETOR, _ENUMERATED, _UPDATED, _DEACTIVATED, _REACTIVATED,
) + tuple(field for code, switch, _, _ in TAXONOMY_SLOTS for field in (code, switch))
_INDIVIDUAL_NAME_FIELDS = (
    "Provider Name Prefix Text", "Provider First Name", "Provider Middle Name",
    "Provider Last Name (Legal Name)", "Provider Name Suffix Text",
)
_DATE = re.compile(r"[0-9]{2}/[0-9]{2}/[0-9]{4}\Z")
_NPI = re.compile(r"[0-9]{10}\Z")

_COUNTRY = "Provider Business Practice Location Address Country Code (If outside U.S.)"
_NAME_TYPE = "Provider Other Organization Name Type Code"
_READ_SIZE = 8 * 1024 * 1024


def _value(value: str) -> str | None:
    return value.strip() or None


def _date(row: dict[str, str], field: str, npi: str) -> date | None:
    value = row[field].strip()
    if not value:
        return None
    if not _DATE.fullmatch(value):
        raise ValueError(f"NPI {npi}: invalid {field}: {value!r}")
    try:
        return date(int(value[6:10]), int(value[0:2]), int(value[3:5]))
    except ValueError as exc:
        raise ValueError(f"NPI {npi}: invalid {field}: {value!r}") from exc


def _boolean(value: str, field: str, npi: str) -> bool | None:
    value = value.strip().upper()
    if value in ("", "X"):
        return None
    if value == "Y":
        return True
    if value == "N":
        return False
    raise ValueError(f"NPI {npi}: invalid {field}: {value!r}")


def _csv_blocks(source: BinaryIO) -> Iterator[bytes | memoryview]:
    """Read complete CSV records from a ZIP member in bounded blocks."""
    pending = b""
    while chunk := source.read(_READ_SIZE):
        data = pending + chunk
        boundary = data.rfind(b"\n")
        # A newline after an odd number of quotes is part of a quoted field.
        # Escaped quotes always occur in pairs.
        while boundary >= 0 and data.count(b'"', 0, boundary) % 2:
            boundary = data.rfind(b"\n", 0, boundary)
        if boundary >= 0:
            yield memoryview(data)[:boundary + 1]
        pending = data[boundary + 1:]
        if len(pending) > 16 * 1024 * 1024:
            raise ValueError("NPPES provider CSV record exceeds 16 MiB")
    if pending:
        if pending.count(b'"') % 2:
            raise ValueError("NPPES provider CSV ends inside a quoted field")
        yield pending


def _filtered_rows(source, header, fields, scope, tracked_npis):
    parse = arrow_csv.ParseOptions(newlines_in_values=True)
    convert = arrow_csv.ConvertOptions(
        include_columns=fields,
        column_types={field: pa.string() for field in fields},
        strings_can_be_null=False,
    )
    scope_values = pa.array(sorted(scope), type=pa.string())
    tracked_values = pa.array(sorted(tracked_npis), type=pa.string())
    domestic_values = pa.array(["", "US"])
    blocks = _csv_blocks(source)
    # Overlap decompression of one bounded block with parsing the current block.
    with ThreadPoolExecutor(max_workers=1) as archive_reader:
        pending = archive_reader.submit(next, blocks, None)
        while (block := pending.result()) is not None:
            pending = archive_reader.submit(next, blocks, None)
            # Parse in memory so Arrow does not own the Python ZIP stream while
            # an interrupted COPY transaction unwinds.
            batch = arrow_csv.read_csv(
                pa.BufferReader(block),
                read_options=arrow_csv.ReadOptions(
                    column_names=header, block_size=len(block), use_threads=False
                ),
                parse_options=parse,
                convert_options=convert,
            )
            states = pc.utf8_upper(pc.utf8_trim_whitespace(batch[_STATE]))
            admitted = pc.is_in(states, value_set=scope_values)
            if _COUNTRY in fields:
                countries = pc.utf8_upper(pc.utf8_trim_whitespace(batch[_COUNTRY]))
                admitted = pc.and_(admitted, pc.is_in(countries, value_set=domestic_values))
            if len(tracked_values):
                npis = pc.utf8_trim_whitespace(batch["NPI"])
                admitted = pc.or_(admitted, pc.is_in(npis, value_set=tracked_values))
            yield from batch.filter(admitted).to_pylist()


def provider_member(archive: ZipFile) -> str:
    """Return the unique main provider CSV member in a CMS archive."""
    members = [
        name for name in archive.namelist()
        if re.fullmatch(r"npidata_pfile_.*\.csv", PurePosixPath(name).name, re.I)
        and not name.lower().endswith("_fileheader.csv")
    ]
    if len(members) != 1:
        raise ValueError(f"expected one NPPES provider CSV, found {len(members)}")
    return members[0]


def _stream_records(
    path: Path | BinaryIO, states: Collection[str], tracked_npis: Collection[str], *, include_children: bool,
) -> Iterator[tuple]:
    scope = {state.strip().upper() for state in states}
    with ZipFile(path) as archive, archive.open(provider_member(archive)) as source:
        first_line = source.readline().decode("utf-8-sig")
        if not first_line:
            raise ValueError("NPPES provider CSV is empty")
        header = next(csv.reader([first_line], strict=True))
        if len(set(header)) != len(header):
            raise ValueError("NPPES provider CSV has duplicate column names")
        required = list(dict.fromkeys((*_FIELDS, *MAIN_CHILD_FIELDS))) if include_children else list(_FIELDS)
        missing = [name for name in required if name not in header]
        if missing:
            raise ValueError(f"NPPES provider CSV missing columns: {', '.join(missing)}")
        fields = list(dict.fromkeys([*required, *(field for field in (_COUNTRY, _NAME_TYPE) if field in header)]))
        with closing(_filtered_rows(source, header, fields, scope, tracked_npis)) as rows:
            for row in rows:
                npi = row["NPI"].strip()
                country = row.get(_COUNTRY, "").strip().upper()
                foreign = country not in ("", "US")
                state = None if foreign else (row[_STATE].strip().upper() or None)
                if not _NPI.fullmatch(npi):
                    raise ValueError(f"invalid NPI: {npi!r}")
                entity = row["Entity Type Code"].strip()
                if entity not in ("", "1", "2"):
                    raise ValueError(f"NPI {npi}: invalid Entity Type Code: {entity!r}")
                if entity == "2":
                    legal_name = _value(row["Provider Organization Name (Legal Business Name)"])
                else:
                    name_parts = (row[field].strip() for field in _INDIVIDUAL_NAME_FIELDS)
                    legal_name = " ".join(filter(None, name_parts)) or None
                taxonomy = next(
                    (row[code].strip() for code, primary, _, _ in TAXONOMY_SLOTS
                     if row[primary].strip().upper() == "Y" and row[code].strip()),
                    None,
                )
                enumeration = _date(row, _ENUMERATED, npi)
                updated = _date(row, _UPDATED, npi)
                deactivation = _date(row, _DEACTIVATED, npi)
                reactivation = _date(row, _REACTIVATED, npi)
                if deactivation and (not reactivation or deactivation >= reactivation):
                    status = "DEACTIVATED"
                elif state in scope:
                    status = "ACTIVE"
                elif state or foreign:
                    status = "MOVED_OUT_OF_STATE"
                else:
                    raise ValueError(f"NPI {npi}: blank practice state without a current deactivation")
                if not entity and status != "DEACTIVATED":
                    raise ValueError(f"NPI {npi}: blank Entity Type Code without a current deactivation")
                other_name = _value(row["Provider Other Organization Name"])
                dba = (other_name if row.get(_NAME_TYPE, "").strip() == "3"
                       and other_name != "<UNAVAIL>" else None)
                provider = (
                    npi, int(entity) if entity else None, legal_name, dba, _value(row["Provider Credential Text"]),
                    state, taxonomy, _boolean(row[_SOLE_PROPRIETOR], _SOLE_PROPRIETOR, npi),
                    enumeration, updated, deactivation, reactivation, status,
                )

                if include_children and status != "MOVED_OUT_OF_STATE":
                    yield provider, main_locations(row, npi), taxonomy_rows(row, npi)
                else:
                    yield provider, (), ()


def stream_nppes_records(
    path: Path | BinaryIO, states: Collection[str], tracked_npis: Collection[str]
) -> Iterator[tuple]:
    """Yield provider, location and taxonomy rows for each admitted provider."""
    yield from _stream_records(path, states, tracked_npis, include_children=True)


def stream_nppes(
    path: Path | BinaryIO, states: Collection[str], tracked_npis: Collection[str]
) -> Iterator[tuple]:
    """Yield original provider tuples for in-scope or tracked NPIs."""
    with closing(_stream_records(path, states, tracked_npis, include_children=False)) as records:
        for provider, _, _ in records:
            yield provider
