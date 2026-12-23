"""Detect the real file type by content, never by extension (LLD 7.3, cascade step 1). Pure rules.

The input is untrusted bytes. This reads magic bytes and, for a zip container, the names in its
central directory (nothing is inflated). Text-like formats cannot be told apart by content (a
Markdown file is plain text), so the declared media type or extension picks among them; a mismatch
with the content is a warning, never a failure (LLD 7.3, Formats).
"""

from __future__ import annotations

import io
import zipfile
from dataclasses import dataclass
from enum import StrEnum


class Kind(StrEnum):
    """The formats the lanes read, and the two refusals."""

    PDF = "pdf"
    DOCX = "docx"
    XLSX = "xlsx"
    HTML = "html"
    TEXT = "text"
    MARKDOWN = "markdown"
    CSV = "csv"
    IMAGE = "image"  # JPEG, PNG or TIFF: lane B
    LEGACY = "legacy"  # .doc, .xls, .ppt (OLE): unsupported_format / legacy_format
    NO_LANE = "no_lane"  # PPTX, audio, video, CAD, archives, unknown: unsupported_format / no_lane


LANE = {
    Kind.PDF: "A", Kind.DOCX: "A", Kind.HTML: "A", Kind.TEXT: "A", Kind.MARKDOWN: "A",
    Kind.XLSX: "C", Kind.CSV: "C", Kind.IMAGE: "B",
}  # fmt: skip
"""The lane a kind starts in. A PDF page that fails the text test moves to lane B (LLD 7.3)."""

_OLE = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_IMAGES = (b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"II*\x00", b"MM\x00*")
_TEXT_MEDIA = {
    "text/plain": Kind.TEXT, "text/markdown": Kind.MARKDOWN, "text/x-markdown": Kind.MARKDOWN,
    "text/csv": Kind.CSV, "application/csv": Kind.CSV, "text/html": Kind.HTML,
    "application/xhtml+xml": Kind.HTML,
}  # fmt: skip
_TEXT_EXT = {
    "txt": Kind.TEXT, "text": Kind.TEXT, "md": Kind.MARKDOWN, "markdown": Kind.MARKDOWN,
    "csv": Kind.CSV, "html": Kind.HTML, "htm": Kind.HTML,
}  # fmt: skip


@dataclass(frozen=True)
class Sniffed:
    """The kind found by content, and whether the declared type disagreed (a warning only)."""

    kind: Kind
    mismatch: bool = False


def _zip_kind(data: bytes) -> Kind:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            names = set(zf.namelist())
    except zipfile.BadZipFile, ValueError, OSError:
        return Kind.NO_LANE
    if "[Content_Types].xml" in names:
        if "word/document.xml" in names:
            return Kind.DOCX
        if "xl/workbook.xml" in names:
            return Kind.XLSX
    return Kind.NO_LANE  # PPTX and any other archive


def _text_kind(data: bytes, media_type: str, extension: str | None) -> Kind | None:
    """A text-like kind, or None when the bytes are not text at all."""
    head = data[:4096]
    if b"\x00" in head:
        return None
    declared = _TEXT_MEDIA.get(media_type.split(";")[0].strip().lower())
    by_ext = _TEXT_EXT.get((extension or "").lower().lstrip("."))
    low = head.lstrip().lower()
    if low.startswith((b"<!doctype html", b"<html")):
        return Kind.HTML
    return declared or by_ext or Kind.TEXT


def sniff(data: bytes, media_type: str = "", extension: str | None = None) -> Sniffed:
    """The kind of ``data`` by content; ``mismatch`` when the declared type says another."""
    head = data[:1024]
    if b"%PDF-" in head:
        found = Kind.PDF
    elif head.startswith(_OLE):
        found = Kind.LEGACY
    elif head.startswith(b"PK\x03\x04"):
        found = _zip_kind(data)
    elif head.startswith(_IMAGES):
        found = Kind.IMAGE
    else:
        found = _text_kind(data, media_type, extension) or Kind.NO_LANE
    declared = media_type.split(";")[0].strip().lower()
    ext = (extension or "").lower().lstrip(".")
    expected = {
        Kind.PDF: ("application/pdf", "pdf"),
        Kind.DOCX: (
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "docx"
        ),
        Kind.XLSX: ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"),
    }.get(found)  # fmt: skip
    mismatch = (
        expected is not None
        and bool(declared or ext)
        and declared != expected[0]
        and ext != expected[1]
    )
    return Sniffed(found, mismatch)
