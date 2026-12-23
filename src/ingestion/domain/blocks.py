"""Blocks from plain text lines: paragraphs, clauses, headings and tab tables (LLD 7.3). Pure.

Shared by the text and HTML readers (in the sandbox child) and by lane B, which turns the OCR
answer's text into the same IR blocks. Every threshold is a *design default* (LLD 16).
"""

from __future__ import annotations

import re

from ingestion.domain.ir import IrBlock
from ingestion.domain.textstruct import ClauseTracker

_BULLET = re.compile(r"^\s*(?:[•●▪◦‣\-–—*]|•)\s+")
_MD_HEAD = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_NUM_HEAD = re.compile(r"^\d{1,3}(\.\d{1,3})*\.?\s+\S.{0,78}$")
_SPACES = re.compile(r"[ \t ]+")


def squash(text: str) -> str:
    """Collapse runs of blanks and trim."""
    return _SPACES.sub(" ", text).strip()


def paragraph_blocks(lines: list[str], tracker: ClauseTracker | None = None) -> list[IrBlock]:
    """Paragraphs and clauses from text lines (a blank line is a paragraph break); no headings.

    A line that opens a numbered clause or a bullet starts a new block; any other line continues
    the paragraph above it.
    """
    tracker = tracker or ClauseTracker()
    out: list[IrBlock] = []
    cur: list[str] = []
    ref: str | None = None

    def flush() -> None:
        nonlocal cur, ref
        text = " ".join(cur).strip()
        if text:
            out.append(IrBlock("clause" if ref else "paragraph", text, clause_ref=ref))
        cur, ref = [], None

    for raw in lines:
        line = raw.strip()
        if not line:
            flush()
            continue
        opens = tracker.feed(line)
        if opens or _BULLET.match(line):
            flush()
            ref = opens
        cur.append(line)
    flush()
    return out


def is_plain_heading(line: str, before_blank: bool, after_blank: bool) -> bool:
    """A short line alone between blank lines, in capitals or numbered, with no closing stop."""
    s = line.strip()
    if not (before_blank and after_blank) or not s or len(s) > 80 or s.endswith((".", ",", ";")):
        return False
    return s.isupper() or bool(_NUM_HEAD.match(s) and len(s.split()) <= 10 and not s.endswith(":"))


def text_blocks(text: str, *, markdown: bool = False) -> list[IrBlock]:
    """The blocks of a text: headings (Markdown ``#`` or plain), clauses, paragraphs, tab tables.

    Consecutive lines that each hold the same number (two or more) of tab-separated cells are one
    table (the OCR prompt asks for a table as tab-separated rows, LLD 7.3).
    """
    lines = text.splitlines()
    blocks: list[IrBlock] = []
    run: list[str] = []
    tracker = ClauseTracker()

    def flush() -> None:
        blocks.extend(paragraph_blocks(run, tracker))
        run.clear()

    i = 0
    while i < len(lines):
        line = lines[i]
        m = _MD_HEAD.match(line) if markdown else None
        before = i == 0 or not lines[i - 1].strip()
        after = i + 1 >= len(lines) or not lines[i + 1].strip()
        cells = [squash(c) for c in line.split("\t")]
        if len(cells) >= 2:
            j = i
            rows: list[tuple[str, ...]] = []
            while j < len(lines) and len(lines[j].split("\t")) == len(cells):
                rows.append(tuple(squash(c) for c in lines[j].split("\t")))
                j += 1
            if len(rows) >= 2:
                flush()
                blocks.append(IrBlock("table", rows=tuple(rows)))
                i = j
                continue
        if m:
            flush()
            blocks.append(IrBlock("heading", squash(m[2]), len(m[1])))
            tracker.feed(m[2])
        elif not markdown and is_plain_heading(line, before, after):
            flush()
            blocks.append(IrBlock("heading", squash(line), 1))
            tracker.feed(line)
        else:
            run.append(line)
        i += 1
    flush()
    return blocks
