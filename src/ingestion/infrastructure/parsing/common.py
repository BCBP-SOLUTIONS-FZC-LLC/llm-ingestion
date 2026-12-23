"""What every reader needs: its errors, the thresholds, and the paragraph and block helpers."""

from __future__ import annotations

import re
from dataclasses import dataclass
from importlib import metadata

from ingestion.domain.ir import IrBlock, IrPage
from ingestion.domain.textstruct import script_of


class ReadError(Exception):
    """A reader's refusal: ``code`` is ``password_protected``, ``corrupt_file`` or a limit cause."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class Options:
    """The thresholds a reader gets from the parent (settings, LLD 16; all provisional)."""

    max_pages: int
    near_empty_chars: int = 20  # `parse.near_empty_chars`: fewer letters is not a usable page
    max_cells: int = 2_000_000  # a sheet's cell cap, so a hostile sheet cannot fill the output


def version_of(dist: str) -> str:
    """The installed version of a distribution (recorded on every page, LLD 4.3.2)."""
    return metadata.version(dist)


_SPACES = re.compile(r"[ \t ]+")


def clean(text: str) -> str:
    """Collapse runs of blanks; keep nothing but the words and single newlines."""
    return "\n".join(_SPACES.sub(" ", ln).strip() for ln in text.splitlines()).strip()


def page_of(
    page: int | None, lane: str, tier: str, parser_id: str, parser_version: str,
    blocks: list[IrBlock], *, needs_review: bool = False, reason: str | None = None,
    sheet: str | None = None,
) -> IrPage:  # fmt: skip
    """An IR page whose language and direction are read from its own text."""
    text = (
        " ".join(b.text for b in blocks)
        + " "
        + " ".join(c for b in blocks for r in b.rows for c in r)
    )
    lang, direction = script_of(text)
    return IrPage(
        page, lane, tier, parser_id, parser_version, lang, direction, tuple(blocks),
        needs_review, reason, sheet,
    )  # fmt: skip
