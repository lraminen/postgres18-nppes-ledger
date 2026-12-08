"""Stream CMS Open Payments into the ``stg_open_payment`` column order.

API rows retain the complete requested projection in source_payload; CSV rows
retain every source column. Neither source is materialized in its entirety.
"""
from __future__ import annotations

import csv
import io
import re
import time
from collections.abc import Collection, Iterator
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import BinaryIO

import httpx

# Use the published distribution ID so later catalog revisions cannot switch
# the active resource in the middle of a load.
CMS_PAYMENTS_API = "https://openpaymentsdata.cms.gov/api/1/datastore/query/a25e7a31-503f-5a02-b0fc-b8c52275d1d8"
CMS_PAYMENTS_PUBLICATION = date(2026, 6, 30)
_PAGE_SIZE = 500
_RETRY_STATUSES = {408, 429, 500, 502, 503, 504}
_PRODUCT_CATEGORY = "product_category_or_therapeutic_area_"
_PRODUCT_NAME = "name_of_drug_or_biological_or_device_or_medical_supply_"
_PROPERTIES = (
    "record_id", "covered_recipient_npi", "date_of_payment", "program_year",
    "applicable_manufacturer_or_applicable_gpo_making_payment_id",
    "applicable_manufacturer_or_applicable_gpo_making_payment_name",
    "total_amount_of_payment_usdollars", "nature_of_payment_or_transfer_of_value",
    "form_of_payment_or_transfer_of_value", "recipient_state", "dispute_status_for_publication",
    "payment_publication_date",
    *(f"{prefix}{i}" for i in range(1, 6) for prefix in (_PRODUCT_CATEGORY, _PRODUCT_NAME)),
)


def _text(value: object) -> str | None:
    if value is None or isinstance(value, (dict, list, bool)):
        return None
    return str(value).strip() or None


def _integer(value: object, minimum: int, maximum: int) -> int | None:
    text = _text(value)
    if not text or not re.fullmatch(r"[+-]?[0-9]+", text) or len(text) > 20:
        return None
    result = int(text)
    return result if minimum <= result <= maximum else None


def _amount(value: object) -> Decimal | None:
    text = _text(value)
    if not text or not re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?", text) or len(text) > 100:
        return None
    try:
        amount = Decimal(text)
        if abs(amount) >= Decimal("10000000000") or amount != amount.quantize(Decimal("0.01")):
            return None
        return amount
    except InvalidOperation:
        return None


def _date(value: object) -> date | None:
    text = _text(value)
    if not text:
        return None
    try:
        if re.fullmatch(r"[0-9]{2}/[0-9]{2}/[0-9]{4}", text):
            return datetime.strptime(text, "%m/%d/%Y").date()
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", text):
            return date.fromisoformat(text)
    except ValueError:
        pass
    return None


def _normalize(row: dict) -> tuple:
    category = name = None
    for index in range(1, 6):
        category = _text(row.get(f"{_PRODUCT_CATEGORY}{index}"))
        name = _text(row.get(f"{_PRODUCT_NAME}{index}"))
        if category or name:
            break
    return (
        _integer(row.get("record_id"), -(2**63), 2**63 - 1),
        _text(row.get("covered_recipient_npi")), _date(row.get("date_of_payment")),
        _integer(row.get("program_year"), -32768, 32767),
        _text(row.get("applicable_manufacturer_or_applicable_gpo_making_payment_id")),
        _text(row.get("applicable_manufacturer_or_applicable_gpo_making_payment_name")),
        _amount(row.get("total_amount_of_payment_usdollars")),
        _text(row.get("nature_of_payment_or_transfer_of_value")),
        _text(row.get("form_of_payment_or_transfer_of_value")), category, name,
        (_text(row.get("recipient_state")) or "").upper() or None,
        _text(row.get("dispute_status_for_publication")), row,
    )


def _scope(states: Collection[str]) -> set[str]:
    scope = {state.strip().upper() for state in states}
    if not scope or any(not re.fullmatch(r"[A-Z]{2}", state) for state in scope):
        raise ValueError("states must contain two-letter state codes")
    return scope


def stream_payments_csv(source: BinaryIO, states: Collection[str], *, year: int = 2025) -> Iterator[tuple]:
    """Read a bulk CSV incrementally. Malformed in-scope years are staged."""
    scope = _scope(states)
    wrapper = io.TextIOWrapper(source, encoding="utf-8-sig", newline="")
    try:
        reader = csv.reader(wrapper, strict=True)
        try:
            header = [name.strip().lower() for name in next(reader)]
        except StopIteration:
            raise ValueError("Open Payments CSV is empty") from None
        required = set(_PROPERTIES) - {"payment_publication_date"}
        if len(set(header)) != len(header) or not required.issubset(header):
            raise ValueError("Open Payments CSV has duplicate headers or is missing required columns")
        state_index, year_index = header.index("recipient_state"), header.index("program_year")
        for values in reader:
            if len(values) != len(header):
                raise ValueError("Open Payments CSV row has wrong number of fields")
            if values[state_index].strip().upper() not in scope:
                continue
            program_year = _integer(values[year_index], -32768, 32767)
            if program_year is not None and program_year != year:
                continue
            yield _normalize(dict(zip(header, values)))
    finally:
        wrapper.detach()


def _post(client: httpx.Client, payload: dict) -> dict:
    for attempt in range(3):
        try:
            response = client.post(CMS_PAYMENTS_API, json=payload)
            response.raise_for_status()
            # Keep JSON decimal literals exact for monetary validation.
            data = response.json(parse_float=str)
            if not isinstance(data, dict):
                raise ValueError("CMS returned an invalid response")
            return data
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code not in _RETRY_STATUSES:
                raise
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def stream_payments_api(states: Collection[str], *, year: int = 2025) -> Iterator[tuple]:
    """Read ordered, server-filtered pages, checking totals and page integrity.

    Each state is queried separately. The CMS sort column is text, so ordering
    checks compare the raw record IDs lexicographically, as the server does.
    """
    scope = _scope(states)
    with httpx.Client(timeout=httpx.Timeout(120.0, connect=15.0)) as client:
        snapshots = []
        for state in sorted(scope):
            scope_conditions = [
                {"property": "recipient_state", "value": state, "operator": "="},
                {"property": "program_year", "value": str(year), "operator": "="},
            ]
            offset = 0
            total = None
            last_id = None
            first_id = None
            while total is None or offset < total:
                conditions = scope_conditions.copy()
                if last_id is not None:
                    conditions.append({"property": "record_id", "value": last_id, "operator": ">"})
                payload = {
                    "conditions": conditions,
                    "properties": list(_PROPERTIES), "sorts": [{"property": "record_id", "order": "asc"}],
                    "limit": _PAGE_SIZE, "count": total is None, "schema": False,
                }
                data = _post(client, payload)
                count, rows = data.get("count"), data.get("results")
                if not isinstance(rows, list):
                    raise ValueError("CMS returned an invalid page")
                if total is None:
                    if type(count) is not int or count < 0:
                        raise ValueError("CMS returned an invalid count")
                    total = count
                if len(rows) != min(_PAGE_SIZE, total - offset):
                    raise ValueError("CMS count changed or page was incomplete")
                for raw in rows:
                    if not isinstance(raw, dict) or not all(k in raw for k in _PROPERTIES):
                        raise ValueError("CMS page is missing requested properties")
                    row = {str(k).lower(): v for k, v in raw.items()}
                    record_id = _text(row.get("record_id")) or ""
                    if last_id is not None and record_id <= last_id:
                        raise ValueError("CMS pages are out of order or contain duplicate record IDs")
                    if first_id is None:
                        first_id = record_id
                    last_id = record_id
                    if _text(row.get("recipient_state")) != state or _text(row.get("program_year")) != str(year):
                        raise ValueError("CMS returned a row outside the requested scope")
                    if _date(row["payment_publication_date"]) != CMS_PAYMENTS_PUBLICATION:
                        raise ValueError("CMS returned a different payment publication date")
                    yield _normalize(row)
                offset += len(rows)
            snapshots.append((scope_conditions, total, first_id))

        # Recheck every state after reading, including states that were empty.
        for conditions, total, first_id in snapshots:
            check = _post(client, {
                "conditions": conditions, "properties": ["record_id"],
                "sorts": [{"property": "record_id", "order": "asc"}],
                "limit": 1, "count": True, "schema": False,
            })
            check_rows = check.get("results")
            if check.get("count") != total or not isinstance(check_rows, list) or len(check_rows) != min(1, total):
                raise ValueError("CMS source changed during replay")
            if check_rows and (
                not isinstance(check_rows[0], dict) or (_text(check_rows[0].get("record_id")) or "") != first_id
            ):
                raise ValueError("CMS source changed during replay")
