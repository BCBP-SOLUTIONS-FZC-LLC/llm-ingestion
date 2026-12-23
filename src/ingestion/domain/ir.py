"""The parse intermediate representation, IR (LLD 7.3): page-addressed, tier and parser per page.

The IR's schema is this module's (the LLD fixes only "page-addressed, tier and parser version per
page, page numbers 1 to P contiguous for paginated sources, null for DOCX, XLSX, CSV and text, never
0"). It is JSON, written to S3 once, content-addressed by its SHA-256 (the key is
``{tenant}/ingestion/{version}/ir/{sha256}.json``), and read by ``chunk``. Pure, stdlib only.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from ingestion.domain.chunker import Block

IR_VERSION = 1
KINDS = frozenset({"heading", "paragraph", "clause", "table"})
LANES = frozenset({"A", "B", "C"})
TIERS = frozenset({"T1", "T2", "T3"})  # T4 is deferred at launch (Lead L12)


class InvalidIr(ValueError):
    """The IR breaks its own rules (a parse defect, or a corrupt object): a quarantine."""


@dataclass(frozen=True)
class IrBlock:
    """One element of a page: the chunker's ``Block`` fields, plus its box on the page (PC-3)."""

    kind: str
    text: str = ""
    level: int = 1
    clause_ref: str | None = None
    rows: tuple[tuple[str, ...], ...] = ()
    bbox: tuple[float, float, float, float] | None = None


@dataclass(frozen=True)
class IrPage:
    """One page (or one unit with no page: a Word body, a sheet, a text file)."""

    page: int | None
    lane: str
    tier: str
    parser_id: str
    parser_version: str
    language: str
    script_direction: str
    blocks: tuple[IrBlock, ...]
    needs_review: bool = False
    reason: str | None = None  # why it needs review (`no_text`, `ocr_empty`, `table_arithmetic`)
    sheet: str | None = None  # a sheet's name (lane C)


@dataclass(frozen=True)
class Ir:
    """The whole document."""

    media_kind: str
    pages: tuple[IrPage, ...]
    warnings: tuple[str, ...] = field(default=())

    @property
    def needs_review(self) -> int:
        """Pages the cascade could not read (``document_version.pages_needs_review``)."""
        return sum(1 for p in self.pages if p.needs_review)


def _bbox(raw: Any) -> tuple[float, float, float, float] | None:
    if raw is None:
        return None
    if not (isinstance(raw, Sequence) and len(raw) == 4):
        raise InvalidIr("bbox must be four numbers")
    return (float(raw[0]), float(raw[1]), float(raw[2]), float(raw[3]))


def block_from_dict(d: Mapping[str, Any]) -> IrBlock:
    """A block from its JSON form; an unknown kind or a table with no rows is invalid."""
    kind = d.get("kind")
    if kind not in KINDS:
        raise InvalidIr(f"unknown block kind {kind!r}")
    rows = tuple(tuple(str(c) for c in r) for r in d.get("rows", ()))
    if kind == "table" and not rows:
        raise InvalidIr("a table block has no rows")
    return IrBlock(
        kind, str(d.get("text", "")), int(d.get("level", 1)), d.get("clause_ref"), rows,
        _bbox(d.get("bbox")),
    )  # fmt: skip


def block_to_dict(b: IrBlock) -> dict[str, Any]:
    """The JSON form of a block; empty fields are left out."""
    out: dict[str, Any] = {"kind": b.kind}
    if b.text:
        out["text"] = b.text
    if b.kind == "heading":
        out["level"] = b.level
    if b.clause_ref:
        out["clause_ref"] = b.clause_ref
    if b.rows:
        out["rows"] = [list(r) for r in b.rows]
    if b.bbox:
        out["bbox"] = list(b.bbox)
    return out


def page_to_dict(p: IrPage) -> dict[str, Any]:
    """The JSON form of a page."""
    out: dict[str, Any] = {
        "page": p.page, "lane": p.lane, "tier": p.tier, "parser_id": p.parser_id,
        "parser_version": p.parser_version, "language": p.language,
        "script_direction": p.script_direction, "needs_review": p.needs_review,
        "blocks": [block_to_dict(b) for b in p.blocks],
    }  # fmt: skip
    if p.reason:
        out["reason"] = p.reason
    if p.sheet is not None:
        out["sheet"] = p.sheet
    return out


def page_from_dict(d: Mapping[str, Any]) -> IrPage:
    """A page from its JSON form."""
    if d.get("lane") not in LANES or d.get("tier") not in TIERS:
        raise InvalidIr("a page names no known lane or tier")
    page = d.get("page")
    if page is not None and (not isinstance(page, int) or isinstance(page, bool) or page < 1):
        raise InvalidIr("a page number is 1 or more, or null (0 is a parse defect)")
    return IrPage(
        page, str(d["lane"]), str(d["tier"]), str(d["parser_id"]), str(d["parser_version"]),
        str(d["language"]), str(d["script_direction"]),
        tuple(block_from_dict(b) for b in d.get("blocks", ())),
        bool(d.get("needs_review", False)), d.get("reason"), d.get("sheet"),
    )  # fmt: skip


def validate(ir: Ir) -> Ir:
    """Page numbers 1 to P contiguous when paginated, all null otherwise; at least one page."""
    if not ir.pages:
        raise InvalidIr("no page")
    numbers = [p.page for p in ir.pages]
    if any(n is None for n in numbers):
        if any(n is not None for n in numbers):
            raise InvalidIr("a document is either paginated or not")
    elif numbers != list(range(1, len(numbers) + 1)):
        raise InvalidIr("page numbers are not 1 to P contiguous")
    return ir


def dumps(ir: Ir) -> bytes:
    """Canonical bytes of the IR: sorted keys, no spaces, so one IR has one hash."""
    body = {
        "ir_version": IR_VERSION, "media_kind": ir.media_kind, "warnings": list(ir.warnings),
        "pages": [page_to_dict(p) for p in ir.pages],
    }  # fmt: skip
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def loads(data: bytes) -> Ir:
    """Read and validate an IR; ``InvalidIr`` for anything that is not one."""
    try:
        d = json.loads(data)
        if d.get("ir_version") != IR_VERSION:
            raise InvalidIr(f"IR version {d.get('ir_version')!r} is not {IR_VERSION}")
        ir = Ir(
            str(d["media_kind"]), tuple(page_from_dict(p) for p in d["pages"]),
            tuple(str(w) for w in d.get("warnings", ())),
        )  # fmt: skip
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        if isinstance(exc, InvalidIr):
            raise
        raise InvalidIr("not a readable IR") from exc
    return validate(ir)


def content_hash(data: bytes) -> str:
    """The SHA-256 the IR's key is named by."""
    return hashlib.sha256(data).hexdigest()


def ir_prefix(tenant_id: object, version_id: object) -> str:
    """``{tenant}/ingestion/{version}/ir/`` (LLD 4.6)."""
    return f"{tenant_id}/ingestion/{version_id}/ir/"


def to_blocks(ir: Ir) -> list[Block]:
    """The chunker's blocks, in page order; each takes its page's number, language and direction."""
    out: list[Block] = []
    for p in ir.pages:
        for b in p.blocks:
            out.append(
                Block(b.kind, b.text, b.level, p.page, b.clause_ref, b.rows, p.language,
                      p.script_direction)
            )  # fmt: skip
    return out
