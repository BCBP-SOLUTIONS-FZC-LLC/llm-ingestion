"""Lane C: spreadsheets and CSV, one table per sheet with its name kept (LLD 7.3, formats).

PROVISIONAL (tracker 4b): ``openpyxl`` (MIT, read-only mode, cached values) for XLSX and the
standard library for CSV. Cells are kept exactly as stored: a number is written as Python writes
it, never rounded (PC-2). A quantity-times-rate table gets the arithmetic check of PC-2 and its
sheet is marked ``needs_review`` on a mismatch. Runs only in the sandbox child.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation
from typing import Any

import openpyxl

from ingestion.domain.ir import IrBlock, IrPage
from ingestion.infrastructure.parsing.common import Options, ReadError, clean, page_of, version_of

_QTY = re.compile(r"\b(qty|quantity|no\.?)\b", re.IGNORECASE)
_RATE = re.compile(r"\b(rate|unit price|price)\b", re.IGNORECASE)
_AMOUNT = re.compile(r"\b(amount|total|value|cost)\b", re.IGNORECASE)
TOLERANCE = Decimal("0.01")  # a rate or amount is rounded to the cent; a design default


def _cell(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, datetime | date | time):
        return v.isoformat()
    if isinstance(v, float):
        return repr(v)
    return clean(str(v).replace("\n", " "))


def _num(s: str) -> Decimal | None:
    try:
        return Decimal(s.replace(",", "").replace("£", "").replace("$", "").strip())
    except InvalidOperation:
        return None


def arithmetic_ok(rows: tuple[tuple[str, ...], ...]) -> bool | None:
    """PC-2 on a table with quantity, rate and amount columns: True, False, or None (no such)."""
    if len(rows) < 2:
        return None
    head = rows[0]
    q = next((i for i, h in enumerate(head) if _QTY.search(h)), None)
    r = next((i for i, h in enumerate(head) if _RATE.search(h)), None)
    a = next((i for i, h in enumerate(head) if _AMOUNT.search(h)), None)
    if q is None or r is None or a is None or len({q, r, a}) < 3:
        return None
    checked = False
    for row in rows[1:]:
        if len(row) <= max(q, r, a):
            continue
        qv, rv, av = _num(row[q]), _num(row[r]), _num(row[a])
        if qv is None or rv is None or av is None:
            continue
        checked = True
        if abs(qv * rv - av) > max(TOLERANCE, abs(av) * Decimal("0.0001")):
            return False
    return True if checked else None


def _sheet_page(name: str | None, rows: list[tuple[str, ...]], pid: str, ver: str) -> IrPage:
    width = max((len(r) for r in rows), default=0)
    table = tuple(tuple(r) + ("",) * (width - len(r)) for r in rows if any(r))
    blocks: list[IrBlock] = []
    if name:
        blocks.append(IrBlock("heading", name, 1))
    if table:
        blocks.append(IrBlock("table", rows=table))
    ok = arithmetic_ok(table)
    if not table:
        return page_of(None, "C", "T1", pid, ver, blocks, reason="empty_sheet", sheet=name)
    if ok is False:
        return page_of(None, "C", "T1", pid, ver, blocks, needs_review=True,
                       reason="table_arithmetic", sheet=name)  # fmt: skip
    return page_of(None, "C", "T1", pid, ver, blocks, sheet=name)


def read_xlsx(data: bytes, opts: Options) -> list[IrPage]:
    """One IR page per sheet. Raises ``ReadError``."""
    ver = version_of("openpyxl")
    try:
        if any(
            n.startswith("EncryptedPackage") for n in zipfile.ZipFile(io.BytesIO(data)).namelist()
        ):
            raise ReadError("password_protected")
        wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    except ReadError, MemoryError:
        raise
    except Exception:
        raise ReadError("corrupt_file") from None
    out: list[IrPage] = []
    cells = 0
    try:
        for ws in wb.worksheets:
            rows: list[tuple[str, ...]] = []
            for row in ws.iter_rows(values_only=True):
                cells += len(row)
                if cells > opts.max_cells:
                    raise ReadError("decompressed_bytes")
                rows.append(tuple(_cell(c) for c in row))
            out.append(_sheet_page(ws.title, rows, "openpyxl", ver))
    except ReadError, MemoryError:
        raise
    except Exception:
        raise ReadError("corrupt_file") from None
    finally:
        wb.close()
    if not out:
        raise ReadError("corrupt_file")
    return out


def read_csv(data: bytes, opts: Options) -> list[IrPage]:
    """One IR page: the file as one table. The encoding is UTF-8 (with or without a BOM)."""
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ReadError("corrupt_file") from None
    try:
        dialect = csv.Sniffer().sniff(text[:8192], delimiters=",;\t|")
    except csv.Error:
        dialect = csv.excel
    rows: list[tuple[str, ...]] = []
    cells = 0
    try:
        for row in csv.reader(io.StringIO(text), dialect):
            cells += len(row)
            if cells > opts.max_cells:
                raise ReadError("decompressed_bytes")
            rows.append(tuple(_cell(c) for c in row))
    except csv.Error:
        raise ReadError("corrupt_file") from None
    return [_sheet_page(None, rows, "csv", "stdlib")]
