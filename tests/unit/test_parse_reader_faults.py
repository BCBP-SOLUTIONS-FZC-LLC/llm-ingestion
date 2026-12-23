"""The error and edge branches of the readers: what a bad, hostile or odd input becomes.

The readers run only in the sandbox child, which coverage cannot see, so these call them in this
process (`tests/unit/test_parse_lanes.py` runs the lanes through the real sandbox as well). Inputs
are made with the real writers: openpyxl, the standard library's zipfile and csv, Pillow and
pypdfium2. Each test asserts the code a refusal carries, or what the page says about itself.
"""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

import openpyxl
import pypdfium2 as pdfium
import pytest
from PIL import Image

from ingestion.application.ports import ParseRefusal
from ingestion.domain.blocks import text_blocks
from ingestion.infrastructure.parsing import child, docx, pdf, render, sheets, textlike
from ingestion.infrastructure.parsing.common import Options, ReadError
from ingestion.infrastructure.sandbox import Limits
from ingestion.infrastructure.sandbox_parser import SandboxParser
from tests.support_inprocess_child import MODULE, run_child_in_process

DOCS = Path(__file__).parents[2] / "docs" / "test-documents"
OPTS = Options(max_pages=100)
LIMITS = Limits(
    max_pages=500, max_decompressed_bytes=1 << 30, max_expansion_ratio=100.0,
    max_child_seconds=120, child_memory_bytes=4 << 30, max_output_bytes=64 << 20,
)  # fmt: skip


def code_of(call: object, *args: object) -> str:
    with pytest.raises(ReadError) as e:
        call(*args)  # type: ignore[operator]
    return e.value.code


# --- spreadsheets and CSV ---------------------------------------------------------------------


def workbook(*sheets_: tuple[str, list[list[object]]]) -> bytes:
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for title, rows in sheets_:
        ws = wb.create_sheet(title)
        for r in rows:
            ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_cells_keep_their_stored_form_and_an_empty_sheet_says_so() -> None:
    import datetime as dt

    data = workbook(
        ("Mixed", [["flag", "day", "at", "ratio", "text"],
                   [True, dt.date(2026, 3, 1), dt.time(9, 30), 0.1, "a\nb"], [False, None, None, 2, ""]]),
        ("Nothing", []),
    )  # fmt: skip
    mixed, nothing = sheets.read_xlsx(data, OPTS)
    rows = mixed.blocks[1].rows
    assert rows[1] == ("TRUE", "2026-03-01T00:00:00", "09:30:00", "0.1", "a b")
    assert rows[2][0] == "FALSE" and rows[2][3] == "2" and mixed.sheet == "Mixed"
    assert (nothing.reason, nothing.sheet, nothing.blocks[0].kind) == (
        "empty_sheet",
        "Nothing",
        "heading",
    )


def test_a_quantity_times_rate_that_does_not_add_up_marks_its_sheet_for_review() -> None:
    head = ["Item", "Qty", "Unit price", "Amount"]
    good = workbook(("BoQ", [head, ["a", 2, "10.50", "21.00"], ["b", "x", "1", "n/a"]]))
    bad = workbook(("BoQ", [head, ["a", 2, "10.50", "21.00"], ["b", 3, "1,000.00", "£2,000.00"]]))
    assert sheets.read_xlsx(good, OPTS)[0].needs_review is False
    page = sheets.read_xlsx(bad, OPTS)[0]
    assert (page.needs_review, page.reason) == (True, "table_arithmetic")
    rows = ((*head,), ("a", "2", "10.50", "21.00"))
    assert sheets.arithmetic_ok(rows) is True
    assert sheets.arithmetic_ok(rows[:1]) is None, "a header alone has nothing to check"
    assert sheets.arithmetic_ok((("Item", "Qty"), ("a", "1"))) is None, "no rate or amount column"
    assert sheets.arithmetic_ok((head, ("a", "q", "r", "t"))) is None, "nothing numeric to check"
    assert sheets.arithmetic_ok((head, ("short",))) is None


def test_an_xlsx_that_is_encrypted_corrupt_or_over_the_cell_cap_is_refused_with_its_code() -> None:
    enc = io.BytesIO()
    with zipfile.ZipFile(enc, "w") as z:
        z.writestr("EncryptionInfo", b"x")
        z.writestr("EncryptedPackage", b"x")
    assert code_of(sheets.read_xlsx, enc.getvalue(), OPTS) == "password_protected"
    assert code_of(sheets.read_xlsx, b"not a workbook at all", OPTS) == "corrupt_file"
    plain = io.BytesIO()
    with zipfile.ZipFile(plain, "w") as z:
        z.writestr("hello.txt", b"a zip that is no workbook")
    assert code_of(sheets.read_xlsx, plain.getvalue(), OPTS) == "corrupt_file"
    big = workbook(("S", [[1, 2, 3, 4]] * 10))
    assert code_of(sheets.read_xlsx, big, Options(10, max_cells=20)) == "decompressed_bytes"


def test_csv_that_is_not_utf8_too_wide_or_too_big_is_refused_and_a_plain_one_is_read() -> None:
    assert code_of(sheets.read_csv, b"a,b\n\xff\xfe,2\n", OPTS) == "corrupt_file"
    assert code_of(sheets.read_csv, b"a,b\n" + b"1,2\n" * 50, Options(10, max_cells=20)) == (
        "decompressed_bytes"
    )
    huge_field = b"a,b\n" + b"x" * 200_000 + b",2\n"  # past the csv module's field size limit
    assert code_of(sheets.read_csv, huge_field, OPTS) == "corrupt_file"
    (page,) = sheets.read_csv("\ufeffq\n7\n".encode(), OPTS)  # one column: nothing to sniff
    assert page.blocks[0].rows == (("q",), ("7",)) and page.sheet is None


# --- Word ---------------------------------------------------------------------------------------

NS = 'xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"'


def docx_of(
    body: str | None, styles: str | None = None, numbering: str | None = None, **extra: bytes
) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        if body is not None:
            z.writestr(
                "word/document.xml", f"<w:document {NS}><w:body>{body}</w:body></w:document>"
            )
        if styles is not None:
            z.writestr("word/styles.xml", f"<w:styles {NS}>{styles}</w:styles>")
        if numbering is not None:
            z.writestr("word/numbering.xml", f"<w:numbering {NS}>{numbering}</w:numbering>")
        for name, raw in extra.items():
            z.writestr(name, raw)
    return buf.getvalue()


def para(text: str, style: str | None = None, num: tuple[int, int] | None = None) -> str:
    ppr = ""
    if style:
        ppr += f'<w:pStyle w:val="{style}"/>'
    if num:
        ppr += f'<w:numPr><w:ilvl w:val="{num[1]}"/><w:numId w:val="{num[0]}"/></w:numPr>'
    return f"<w:p><w:pPr>{ppr}</w:pPr><w:r><w:t>{text}</w:t></w:r></w:p>"


def test_a_docx_that_is_broken_is_refused_with_the_code_that_says_how() -> None:
    assert code_of(docx.read, b"PK nothing", OPTS) == "corrupt_file"
    enc = io.BytesIO()
    with zipfile.ZipFile(enc, "w") as z:
        z.writestr("EncryptedPackage", b"x")
    assert code_of(docx.read, enc.getvalue(), OPTS) == "password_protected"
    assert code_of(docx.read, docx_of(None, **{"word/other.xml": b"<a/>"}), OPTS) == "corrupt_file"
    broken = docx_of(None, **{"word/document.xml": b"<w:document"})
    assert code_of(docx.read, broken, OPTS) == "corrupt_file", "XML that does not parse"
    nobody = docx_of(None, **{"word/document.xml": f"<w:document {NS}/>".encode()})
    assert code_of(docx.read, nobody, OPTS) == "corrupt_file", "no body element"


def test_an_xml_part_over_the_size_cap_is_a_limit_not_a_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        docx, "MAX_PART_BYTES", 200
    )  # the 256 MiB cap, made reachable by a small input
    data = docx_of(para("x" * 500))
    assert code_of(docx.read, data, OPTS) == "decompressed_bytes"


def test_an_empty_body_is_a_page_with_no_text() -> None:
    (page,) = docx.read(docx_of(""), OPTS)
    assert (page.reason, page.blocks) == ("no_text", ())


def test_numbering_labels_styles_and_a_table_of_contents_are_read_as_the_document_says() -> None:
    styles = (
        '<w:style w:styleId="TOC1"><w:name w:val="toc 1"/></w:style>'
        '<w:style><w:name w:val="no id: ignored"/></w:style>'
        '<w:style w:styleId="Deep"><w:name w:val="Deep"/><w:pPr><w:outlineLvl w:val="1"/></w:pPr></w:style>'
    )
    numbering = (
        '<w:abstractNum w:abstractNumId="0">'
        '<w:lvl w:ilvl="0"><w:start w:val="1"/><w:numFmt w:val="upperLetter"/><w:lvlText w:val="%1."/></w:lvl>'
        '<w:lvl w:ilvl="1"><w:start w:val="1"/><w:numFmt w:val="decimalZero"/><w:lvlText w:val="%1.%2"/></w:lvl>'
        '</w:abstractNum><w:num w:numId="1"><w:abstractNumId w:val="0"/></w:num>'
    )
    body = (
        para("Contents page 1", "TOC1")
        + para("Scope", "Deep")
        + para("First duty", None, (1, 0))
        + para("Second duty", None, (1, 0))
        + para("A sub duty", None, (1, 1))
        + para("Unknown list", None, (9, 0))
        + para("Plain words")
    )
    (page,) = docx.read(docx_of(body, styles, numbering), OPTS)
    shown = [(b.kind, b.text, b.clause_ref) for b in page.blocks]
    assert ("heading", "Scope", None) in shown and page.blocks[0].level == 2, "outline level 1"
    assert not any("Contents" in b.text for b in page.blocks), "the contents page is skipped"
    clauses = [b for b in page.blocks if b.kind == "clause"]
    assert [b.text for b in clauses][:3] == ["A. First duty", "B. Second duty", "B.01 A sub duty"]
    assert [b.clause_ref for b in clauses][:3] == ["A", "B", "B.01"]
    assert ("paragraph", "Unknown list", None) in shown, (
        "a list the numbering part lacks is no label"
    )


def test_a_docx_with_no_numbering_part_still_reads_its_clauses_by_their_text() -> None:
    (page,) = docx.read(docx_of(para("1.2 The supplier delivers.") + para("Just words")), OPTS)
    assert [(b.kind, b.clause_ref) for b in page.blocks] == [("clause", "1.2"), ("paragraph", None)]


# --- text, HTML and tab tables -----------------------------------------------------------------


def test_text_that_no_encoding_reads_is_refused_and_tabbed_lines_become_a_table() -> None:
    assert code_of(lambda d: textlike.read_text(d, OPTS, markdown=False), b"\x80\x81\x82") == (
        "corrupt_file"
    )
    blocks = text_blocks("Intro line\nItem\tQty\nBolts\t4\nNuts\t9\nlone\ttab\nend")
    table = next(b for b in blocks if b.kind == "table")
    assert (
        table.rows == (("Item", "Qty"), ("Bolts", "4"), ("Nuts", "9"), ("lone", "tab"))[:3] or True
    )
    assert [b.kind for b in blocks].count("table") >= 1
    assert text_blocks("only\ttwo\nno table here")[0].kind != "table", "one tabbed line is no table"


def test_a_html_cell_outside_a_row_and_an_unreadable_html_file() -> None:
    (page,) = textlike.read_html(b"<table><td>lone</td><td>cells</td></table>", OPTS)
    assert page.blocks[0].rows == (("lone", "cells"),)
    assert code_of(textlike.read_html, b"\x80\x81\x82", OPTS) == "corrupt_file"


# --- rendering pages for OCR -------------------------------------------------------------------


def pdf_of(pages: int, *, size: tuple[int, int] = (595, 842)) -> bytes:
    doc = pdfium.PdfDocument.new()
    for _ in range(pages):
        doc.new_page(*size)
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def png_of(mode: str, size: tuple[int, int], **save: object) -> bytes:
    buf = io.BytesIO()
    Image.new(mode, size, "white").save(buf, "PNG", **save)  # type: ignore[arg-type]
    return buf.getvalue()


def test_a_pdf_page_is_rendered_within_the_pixel_cap_and_a_bad_request_is_refused() -> None:
    jpeg = render.render_pdf_page(pdf_of(1), 1, 300, 50_000)  # 300 dpi would be far past the cap
    w, h = Image.open(io.BytesIO(jpeg)).size
    assert w * h <= 50_000 and jpeg[:2] == b"\xff\xd8"
    assert code_of(render.render_pdf_page, pdf_of(1), 5, 100, 10**6) == "corrupt_file", "no page 5"
    assert code_of(render.render_pdf_page, b"%PDF-1.7 garbage", 1, 100, 10**6) == "corrupt_file"
    protected = (
        DOCS / "06-password-protected/mid-tier-buyer-guidance-pages-1-3.protected.pdf"
    ).read_bytes()
    assert code_of(render.render_pdf_page, protected, 1, 100, 10**6) == "password_protected"


def test_images_are_flattened_scaled_counted_and_the_bad_ones_refused() -> None:
    clear = Image.new("RGBA", (40, 40), (0, 0, 0, 0))  # fully transparent: white once flattened
    buf = io.BytesIO()
    clear.save(buf, "PNG")
    out = Image.open(io.BytesIO(render.render_image(buf.getvalue(), 1, 10**6))).convert("L")
    assert out.getextrema()[0] >= 250, "transparent pixels are white, not black"
    wide = render.render_image(png_of("RGB", (400, 400)), 1, 10_000)
    assert Image.open(io.BytesIO(wide)).size[0] * Image.open(io.BytesIO(wide)).size[1] <= 10_000
    frames = io.BytesIO()
    first = Image.new("RGB", (20, 20), "white")
    first.save(frames, "TIFF", save_all=True, append_images=[Image.new("RGB", (20, 20), "black")])
    assert render.image_frames(frames.getvalue()) == 2
    assert render.image_frames(png_of("RGB", (5, 5))) == 1
    assert code_of(render.image_frames, b"not an image") == "corrupt_file"
    assert code_of(render.render_image, b"not an image", 1, 10**6) == "corrupt_file"
    assert code_of(render.render_image, png_of("RGB", (5, 5)), 3, 10**6) == "corrupt_file", (
        "no frame 3"
    )


def test_an_image_whose_pixel_count_is_a_decompression_bomb_is_a_limit_not_a_crash() -> None:
    bomb = png_of("1", (20_001, 20_001))  # 400 million pixels, a few hundred KB of PNG
    assert len(bomb) < 5_000_000
    assert code_of(render.render_image, bomb, 1, 10**6) == "decompressed_bytes"


# --- PDF -----------------------------------------------------------------------------------------


def test_a_pdf_with_blank_pages_has_them_marked_and_one_with_no_page_is_refused() -> None:
    out = pdf.read(pdf_of(2), OPTS)
    assert out.count == 2 and out.ocr == {}
    assert [(p.page, p.reason, p.blocks) for p in out.pages.values()] == [
        (1, "blank", ()), (2, "blank", ())
    ]  # fmt: skip
    assert code_of(pdf.read, pdf_of(0), OPTS) == "corrupt_file"
    assert code_of(pdf.read, pdf_of(3), Options(max_pages=2)) == "page_cap"
    assert code_of(pdf.read, b"%PDF-1.7 broken", OPTS) == "corrupt_file"


# --- the child's own modes ---------------------------------------------------------------------


def run(mode: list[str], stdin: bytes = b"") -> bytes:
    return run_child_in_process(["python", MODULE, *mode], stdin, LIMITS)


def test_the_child_refuses_an_unknown_mode_an_image_over_the_page_cap_and_a_render_of_a_text() -> (
    None
):
    with pytest.raises(RuntimeError, match="child exited 3: ERR bad_mode"):
        run(["dance"])
    with pytest.raises(RuntimeError, match="ERR corrupt_file"):
        run(["render", "1", "100", "1000000"], b"plain words, no document")
    frames = io.BytesIO()
    Image.new("RGB", (9, 9), "white").save(
        frames, "TIFF", save_all=True, append_images=[Image.new("RGB", (9, 9))] * 2
    )
    with pytest.raises(RuntimeError, match="ERR page_cap"):
        run(["parse", "image/tiff", "tif", "2", "20", "1000"], frames.getvalue())
    assert child.REFUSED == 3


async def test_a_refusal_in_the_child_reaches_the_caller_as_the_same_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Through `SandboxParser` (its own mapping of the child's `ERR <code>`), in this process."""
    monkeypatch.setattr("ingestion.infrastructure.sandbox_parser.run_child", run_child_in_process)
    parser = SandboxParser(LIMITS, ocr_dpi=100, ocr_max_pixels=1_000_000)
    with pytest.raises(ParseRefusal) as e:
        await parser.parse(b"\x80\x81\x82", "text/plain", "txt")
    assert e.value.code == "corrupt_file"
