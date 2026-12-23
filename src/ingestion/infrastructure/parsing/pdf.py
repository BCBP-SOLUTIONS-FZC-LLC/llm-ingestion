"""Lane A for PDF: native text per page with pdfplumber (T1) and its table finder (T2).

PROVISIONAL (tracker 4b): pdfplumber (MIT) on pdfminer.six (MIT) is the lightest permissive reader
that gives reading order by line, font size and bold (headings), table cells and boxes. A page whose
text layer fails the text test is not read here: it is handed back for lane B (OCR), including a
text layer that is garbage (a poor machine OCR in the file). Runs only in the sandbox child.
"""

from __future__ import annotations

import io
import re
from collections import Counter
from dataclasses import dataclass
from typing import Any

import pdfplumber
from pdfminer.pdfdocument import PDFPasswordIncorrect
from pdfminer.pdfparser import PDFSyntaxError

from ingestion.domain.ir import IrBlock, IrPage
from ingestion.domain.textstruct import (
    CONTROL_CHAR_RATIO,
    WORD_LIKE_FLOOR,
    ClauseTracker,
    control_ratio,
    word_like_share,
)
from ingestion.infrastructure.parsing.common import Options, ReadError, clean, page_of, version_of

PARSER_ID = "pdfplumber"
HEADER_ZONE = 0.12  # share of the page height treated as header or footer margin (PC-4)
REPEAT_SHARE = 0.4  # a margin line on this share of the pages (and at least 3) is boilerplate
_DIGITS = re.compile(r"\d+")


@dataclass
class Line:
    """One text line with what the heading rule needs."""

    text: str
    size: float
    bold: bool
    box: tuple[float, float, float, float]  # x0, top, x1, bottom


@dataclass
class PdfOutcome:
    """The pages read here, and the pages for OCR (``page -> reason``). ``count`` is every page."""

    count: int
    pages: dict[int, IrPage]
    ocr: dict[int, str]


def _lines(page: Any) -> list[Line]:
    out: list[Line] = []
    for ln in page.extract_text_lines(layout=False, strip=True, return_chars=True):
        chars = [c for c in ln.get("chars", ()) if c.get("text", "").strip()]
        if not ln["text"].strip() or not chars:
            continue
        sizes = Counter(round(float(c["size"]), 1) for c in chars)
        bold = sum("bold" in str(c.get("fontname", "")).lower() for c in chars) * 2 > len(chars)
        out.append(
            Line(clean(ln["text"]), sizes.most_common(1)[0][0], bold,
                 (ln["x0"], ln["top"], ln["x1"], ln["bottom"]))
        )  # fmt: skip
    return out


def _outside(page: Any, boxes: list[tuple[float, float, float, float]]) -> Any:
    """The page without the characters inside any table box (the table owns that text)."""
    if not boxes:
        return page

    def keep(obj: dict[str, Any]) -> bool:
        if obj.get("object_type") != "char":
            return True
        cx, cy = (obj["x0"] + obj["x1"]) / 2, (obj["top"] + obj["bottom"]) / 2
        return not any(b[0] <= cx <= b[2] and b[1] <= cy <= b[3] for b in boxes)

    return page.filter(keep)


def _tables(
    page: Any,
) -> list[tuple[tuple[float, float, float, float], tuple[tuple[str, ...], ...]]]:
    out = []
    for t in page.find_tables():
        rows = tuple(tuple(clean((c or "").replace("\n", " ")) for c in r) for r in t.extract())
        cells = [c for r in rows for c in r]
        # a one-row or one-column box is a text frame, not a table
        if (
            len(rows) >= 2
            and max(len(r) for r in rows) >= 2
            and sum(map(bool, cells)) * 4 >= len(cells)
        ):
            out.append((tuple(t.bbox), rows))
    return out


def _is_blank(page: Any) -> bool:
    return not (page.chars or page.images or page.curves or page.lines or page.rects)


def _usable(text: str, opts: Options) -> str | None:
    """None when the text layer can be trusted, else why not."""
    letters = sum(c.isalpha() for c in text)
    if letters < opts.near_empty_chars:
        return "no_text"
    if control_ratio(text) >= CONTROL_CHAR_RATIO or word_like_share(text) < WORD_LIKE_FLOOR:
        return "poor_text"
    return None


def _boilerplate(per_page: dict[int, list[Line]], heights: dict[int, float]) -> set[str]:
    """Margin lines that repeat across pages (running headers, footers, page numbers)."""
    seen: Counter[str] = Counter()
    for n, lines in per_page.items():
        h = heights[n]
        keys = {
            _DIGITS.sub("#", ln.text)
            for ln in lines
            if ln.box[1] < h * HEADER_ZONE or ln.box[3] > h * (1 - HEADER_ZONE)
        }
        seen.update(keys)
    floor = max(3, int(len(per_page) * REPEAT_SHARE))
    return {k for k, c in seen.items() if c >= floor}


def _body_size(per_page: dict[int, list[Line]]) -> float:
    sizes: Counter[float] = Counter()
    for lines in per_page.values():
        for ln in lines:
            sizes[ln.size] += len(ln.text)
    return sizes.most_common(1)[0][0] if sizes else 10.0


def _blocks(
    lines: list[Line], body: float, heading_sizes: list[float], tracker: ClauseTracker
) -> list[IrBlock]:
    """Headings, clauses and paragraphs from one page's lines, in reading order."""
    out: list[IrBlock] = []
    cur: list[Line] = []
    ref: str | None = None

    def flush() -> None:
        nonlocal cur, ref
        if cur:
            text = " ".join(ln.text for ln in cur)
            text = re.sub(r"(?<=\w)- (?=[a-z])", "", text)  # a word split at a line end
            box = (min(x.box[0] for x in cur), min(x.box[1] for x in cur),
                   max(x.box[2] for x in cur), max(x.box[3] for x in cur))  # fmt: skip
            out.append(IrBlock("clause" if ref else "paragraph", text, clause_ref=ref, bbox=box))
        cur, ref = [], None

    for ln in lines:
        big = ln.size >= body * 1.12
        bold_short = ln.bold and len(ln.text) <= 100 and not ln.text.endswith((".", ";", ","))
        if len(ln.text) <= 150 and (big or bold_short):
            flush()
            level = (heading_sizes.index(ln.size) + 1) if ln.size in heading_sizes else 3
            prev = out[-1] if out else None
            if prev and prev.kind == "heading" and prev.level == level and prev.bbox:
                # a heading wrapped over two lines is one heading
                if abs(prev.bbox[3] - ln.box[1]) < ln.size * 0.8:
                    box = (prev.bbox[0], prev.bbox[1], ln.box[2], ln.box[3])
                    out[-1] = IrBlock("heading", f"{prev.text} {ln.text}", level, bbox=box)
                    continue
            out.append(IrBlock("heading", ln.text, level, bbox=ln.box))
            tracker.feed(ln.text)
            continue
        opens = tracker.feed(ln.text)
        gap_new = bool(cur) and ln.box[1] - cur[-1].box[3] > ln.size * 0.9
        if opens or gap_new or re.match(r"^\s*[•●▪◦‣\-–]\s", ln.text):
            flush()
            ref = opens
        cur.append(ln)
    flush()
    return out


def read(data: bytes, opts: Options) -> PdfOutcome:
    """Read every page's text layer; see ``PdfOutcome``. Raises ``ReadError``."""
    try:
        pdf = pdfplumber.open(io.BytesIO(data))
    except Exception as exc:  # pdfplumber wraps whatever pdfminer raised for a broken file
        if isinstance(exc, PDFPasswordIncorrect) or any(
            isinstance(a, PDFPasswordIncorrect) for a in exc.args
        ):
            raise ReadError("password_protected") from None
        raise ReadError("corrupt_file") from None
    version = version_of("pdfplumber")
    try:
        with pdf:
            try:
                count = len(pdf.pages)
            except PDFPasswordIncorrect:
                raise ReadError("password_protected") from None
            except PDFSyntaxError, KeyError, ValueError, TypeError, AttributeError:
                raise ReadError("corrupt_file") from None
            if count < 1:
                raise ReadError("corrupt_file")
            if count > opts.max_pages:
                raise ReadError("page_cap")
            lines: dict[int, list[Line]] = {}
            tables: dict[int, list[Any]] = {}
            heights: dict[int, float] = {}
            ocr: dict[int, str] = {}
            blank: set[int] = set()
            for i, page in enumerate(pdf.pages, start=1):
                heights[i] = float(page.height)
                if _is_blank(page):
                    blank.add(i)
                    continue
                found = _tables(page)
                rest = _outside(page, [b for b, _ in found])
                text = rest.extract_text() or ""
                text += " ".join(c for _, rows in found for r in rows for c in r)
                if (why := _usable(text, opts)) is not None:
                    ocr[i] = why
                    continue
                lines[i], tables[i] = _lines(rest), found
                page.flush_cache()
    except ReadError, MemoryError:
        raise
    except Exception:
        raise ReadError("corrupt_file") from None
    skip = _boilerplate(lines, heights)
    for n in lines:
        lines[n] = [ln for ln in lines[n] if _DIGITS.sub("#", ln.text) not in skip]
    body = _body_size(lines)
    heading_sizes = sorted({ln.size for v in lines.values() for ln in v if ln.size >= body * 1.12},
                           reverse=True)[:3]  # fmt: skip
    tracker = ClauseTracker()
    pages: dict[int, IrPage] = {}
    for n in range(1, count + 1):
        if n in blank:
            pages[n] = page_of(n, "A", "T1", PARSER_ID, version, [], reason="blank")
        elif n in lines:
            blocks = _blocks(lines[n], body, heading_sizes, tracker)
            blocks += [IrBlock("table", rows=rows, bbox=box) for box, rows in tables[n]]
            blocks.sort(key=lambda b: (b.bbox[1], b.bbox[0]) if b.bbox else (0, 0))
            pages[n] = page_of(n, "A", "T2" if tables[n] else "T1", PARSER_ID, version, blocks)
    return PdfOutcome(count, pages, ocr)
