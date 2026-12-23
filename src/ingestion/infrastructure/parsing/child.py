"""The parser sandbox child: ``python -I -m ingestion.infrastructure.parsing.child <mode> ...``.

Reads the document from stdin and writes one result to stdout. It holds no network and no
credentials and is started by ``ingestion.infrastructure.sandbox.run_child`` with an empty
environment, rlimits and a private working directory. Never imported by the parent.

Modes: ``parse <media_type> <extension> <max_pages> <near_empty_chars> <max_cells>`` writes JSON;
``render <page> <dpi> <max_pixels>`` writes a JPEG. A refusal is exit status 3 and one line
``ERR <code>`` on stderr (a code, never text of the document).
"""

from __future__ import annotations

import json
import sys

from ingestion.domain.ir import IrPage, page_to_dict
from ingestion.domain.sniff import LANE, Kind, sniff
from ingestion.infrastructure.parsing import docx, pdf, render, sheets, textlike
from ingestion.infrastructure.parsing.common import Options, ReadError

REFUSED = 3


def _pages(
    kind: Kind, data: bytes, opts: Options
) -> tuple[list[IrPage], dict[int, str], int | None]:
    """``(pages read, pages for OCR as page -> reason, page count or None when unpaginated)``."""
    if kind is Kind.PDF:
        out = pdf.read(data, opts)
        return [out.pages[n] for n in sorted(out.pages)], out.ocr, out.count
    if kind is Kind.IMAGE:
        n = render.image_frames(data)
        if n > opts.max_pages:
            raise ReadError("page_cap")
        return [], dict.fromkeys(range(1, n + 1), "image"), n
    if kind is Kind.DOCX:
        return docx.read(data, opts), {}, None
    if kind is Kind.XLSX:
        return sheets.read_xlsx(data, opts), {}, None
    if kind is Kind.CSV:
        return sheets.read_csv(data, opts), {}, None
    if kind is Kind.HTML:
        return textlike.read_html(data, opts), {}, None
    return textlike.read_text(data, opts, markdown=kind is Kind.MARKDOWN), {}, None


def _parse(argv: list[str]) -> int:
    media_type, ext, max_pages, near_empty, max_cells = argv
    data = sys.stdin.buffer.read()
    found = sniff(data, media_type, None if ext == "-" else ext)
    body: dict[str, object] = {"kind": found.kind.value, "mismatch": found.mismatch}
    if found.kind in (Kind.LEGACY, Kind.NO_LANE):
        sys.stdout.write(json.dumps(body))
        return 0
    opts = Options(int(max_pages), int(near_empty), int(max_cells))
    pages, ocr, count = _pages(found.kind, data, opts)
    body.update(
        lane=LANE[found.kind], count=count, ocr={str(k): v for k, v in ocr.items()},
        pages=[page_to_dict(p) for p in pages],
    )  # fmt: skip
    sys.stdout.write(json.dumps(body, ensure_ascii=False))
    return 0


def _render(argv: list[str]) -> int:
    page, dpi, max_pixels = (int(a) for a in argv)
    data = sys.stdin.buffer.read()
    kind = sniff(data).kind
    if kind is Kind.PDF:
        jpeg = render.render_pdf_page(data, page, dpi, max_pixels)
    elif kind is Kind.IMAGE:
        jpeg = render.render_image(data, page, max_pixels)
    else:
        raise ReadError("corrupt_file")
    sys.stdout.buffer.write(jpeg)
    return 0


def main(argv: list[str]) -> int:
    """Run one mode; a ``ReadError`` becomes ``ERR <code>`` and exit status 3."""
    try:
        if argv[0] == "parse":
            return _parse(argv[1:])
        if argv[0] == "render":
            return _render(argv[1:])
        sys.stderr.write("ERR bad_mode\n")
        return REFUSED
    except ReadError as err:
        sys.stderr.write(f"ERR {err.code}\n")
        return REFUSED


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
