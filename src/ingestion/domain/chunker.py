"""Chunk rules CH-1 to CH-10 (LLD 7.4), a pure function: same input, same bytes.

The input is a list of ``Block`` read from the IR. The shape of ``Block`` is this module's: the
IR's schema is not fixed by the LLD (7.3 only says page-addressed). The token counter is the
embedding model's own tokenizer, passed in (CH-4); a missing one is a hold for the caller.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID

from ingestion.domain.chunks import HEADING_SEPARATOR

FLOOR = 80
"""CH-5: characters below which a chunk merges into a neighbour. A design default (LLD 7.4)."""
CountTokens = Callable[[str], int]
_SENTENCE = re.compile(r"(?<=[.!?؟])\s+")


@dataclass(frozen=True)
class Block:
    """One IR element: ``heading``, ``paragraph``, ``clause`` or ``table`` (rows, header first)."""

    kind: str
    text: str = ""
    level: int = 1
    page: int | None = None
    clause_ref: str | None = None
    rows: tuple[tuple[str, ...], ...] = ()
    language: str = "en"
    script_direction: str = "ltr"


@dataclass(frozen=True)
class Piece:
    """A chunk before ids, vector and provenance are added by the caller (CH-9)."""

    text: str
    page_number: int | None
    heading_path: tuple[str, ...]
    clause_ref: str | None
    language: str
    script_direction: str
    is_table: bool = False


class NoUsableText(Exception):
    """The blocks hold no text: a quarantine (LLD 7.4 failure rule)."""


def prefix(
    title: str, heading_path: tuple[str, ...], clause_ref: str | None, collection_id: UUID
) -> str:
    """CH-10: title, heading path, clause reference, collection id, in that order. Never stored."""
    return "\n".join(
        [title, HEADING_SEPARATOR.join(heading_path), clause_ref or "", str(collection_id)]
    )


def _fits(count: CountTokens, head: str, text: str, cap: int) -> bool:
    return count(f"{head}\n{text}") <= cap


def _cut(text: str, head: str, cap: int, count: CountTokens) -> list[str]:
    """CH-4 and CH-6: cut one over-long paragraph at sentences, one sentence of overlap."""
    sentences = [s for s in _SENTENCE.split(text) if s]
    out: list[str] = []
    cur: list[str] = []
    for s in sentences:
        if len(cur) > 1 and not _fits(count, head, " ".join([*cur, s]), cap):
            out.append(" ".join(cur))
            cur = [cur[-1]]  # overlap: the last sentence, only on a forced cut
            if not _fits(count, head, " ".join([*cur, s]), cap):
                cur = []  # the overlap would break the cap: never go past it
        cur.append(s)
        if len(cur) == 1 and not _fits(count, head, s, cap):
            words, part = s.split(" "), ""
            for w in words:  # a single sentence over the cap: cut at words
                if part and not _fits(count, head, f"{part} {w}", cap):
                    out.append(part)
                    part = w
                else:
                    part = f"{part} {w}".strip()
            cur = [part]
    if cur:
        out.append(" ".join(cur))
    return out


def _table(b: Block, path: tuple[str, ...], head: str, cap: int, count: CountTokens) -> list[Piece]:
    """CH-3: a table is its own chunks and the header row repeats on each row piece."""
    if not b.rows:
        return []
    header = "\t".join(b.rows[0])
    texts: list[str] = []
    cur: list[str] = []
    for row in ("\t".join(r) for r in b.rows[1:]):
        if cur and not _fits(count, head, "\n".join([header, *cur, row]), cap):
            texts.append("\n".join([header, *cur]))
            cur = []
        cur.append(row)
    texts.append("\n".join([header, *cur]))
    return [
        Piece(t, b.page, path, b.clause_ref, b.language, b.script_direction, True) for t in texts
    ]


def chunk(
    blocks: list[Block],
    *,
    title: str,
    collection_id: UUID,
    cap: int,
    count: CountTokens,
    floor: int = FLOOR,
) -> list[Piece]:
    """Cut, coalesce and de-duplicate (CH-1 to CH-8); ``NoUsableText`` when nothing is left."""
    path: list[str] = []
    out: list[Piece] = []
    run: list[Block] = []  # paragraphs of one heading and one clause_ref, not yet cut
    lead: list[str] = []  # the heading text that opens the next chunk (CH-2)

    def head_of() -> str:
        return prefix(title, tuple(path), run[0].clause_ref if run else None, collection_id)

    def flush() -> None:
        """Pack whole paragraphs into chunks; overlap only inside one paragraph (CH-6)."""
        if not run:
            return
        h = head_of()
        first = run[0]
        paras = [b.text.strip() for b in run]
        if lead:
            paras[0] = "\n".join([*lead, paras[0]])  # the heading opens its own prose (CH-2)
        lead.clear()
        cur = ""
        texts: list[str] = []
        for para in paras:
            joined = f"{cur}\n{para}" if cur else para
            if _fits(count, h, joined, cap):
                cur = joined
                continue
            if cur:
                texts.append(cur)
            if _fits(count, h, para, cap):
                cur = para
            else:
                *whole, cur = _cut(para, h, cap, count)  # CH-4, CH-6: one paragraph, overlap
                texts.extend(whole)
        if cur:
            texts.append(cur)
        out.extend(
            Piece(t, first.page, tuple(path), first.clause_ref, first.language,
                  first.script_direction)
            for t in texts
        )  # fmt: skip
        run.clear()

    for b in blocks:
        if b.kind == "heading":
            flush()
            lead.clear()  # a heading with no prose of its own does not lead the next one's
            del path[b.level - 1 :]
            path.extend([""] * (b.level - 1 - len(path)))  # a skipped level stays empty, in place
            path.append(b.text.strip())
            lead.append(b.text.strip())
        elif b.kind == "table":
            flush()
            h = prefix(title, tuple(path), b.clause_ref, collection_id)
            out.extend(_table(b, tuple(path), h, cap, count))
        elif b.text.strip():
            if run and (b.kind == "clause" or run[0].clause_ref != b.clause_ref):
                flush()  # a numbered clause is one unit (CH-3)
            run.append(b)
    flush()
    out = _coalesce(out, floor, cap, title, collection_id, count)
    out = _dedupe(out)
    if not out:
        raise NoUsableText("the blocks hold no text")
    return out


def _coalesce(
    pieces: list[Piece], floor: int, cap: int, title: str, cid: UUID, count: CountTokens
) -> list[Piece]:
    """CH-5: a short chunk joins the previous or next one, same path and clause. Never dropped."""

    def join(a: Piece, b: Piece) -> Piece | None:
        same = (a.heading_path, a.clause_ref) == (b.heading_path, b.clause_ref)
        if not same or a.is_table or b.is_table:
            return None
        h = prefix(title, a.heading_path, a.clause_ref, cid)
        text = f"{a.text}\n{b.text}"
        if not _fits(count, h, text, cap):
            return None
        return Piece(text, a.page_number, a.heading_path, a.clause_ref, a.language,
                     a.script_direction)  # fmt: skip

    res: list[Piece] = []
    i = 0
    while i < len(pieces):
        p = pieces[i]
        if len(p.text) < floor and not p.is_table:
            if res and (m := join(res[-1], p)) is not None:
                res[-1] = m
                i += 1
                continue
            if i + 1 < len(pieces) and (m := join(p, pieces[i + 1])) is not None:
                res.append(m)
                i += 2
                continue
        res.append(p)
        i += 1
    return res


def _dedupe(pieces: list[Piece]) -> list[Piece]:
    """CH-7: an exact repeat of (text, heading path, clause ref) inside a version is removed."""
    seen: set[str] = set()
    out: list[Piece] = []
    for p in pieces:
        key = hashlib.sha256(
            "\x00".join(
                [p.text, HEADING_SEPARATOR.join(p.heading_path), p.clause_ref or ""]
            ).encode()
        ).hexdigest()
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out
