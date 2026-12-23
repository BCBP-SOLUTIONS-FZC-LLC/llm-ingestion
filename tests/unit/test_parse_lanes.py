"""A3.1 (built, not proven on real tenders): lanes A and C through the real sandbox child.

The documents are the public ones in ``docs/test-documents`` (GOV.UK, OGL v3) and files the test
makes with the real writers (openpyxl, the standard library). The child is the real subprocess of
``SandboxParser``. A scorecard it is not: the tools are provisional (tracker 4b).
"""

from __future__ import annotations

import io
from pathlib import Path

import openpyxl
import pytest

from ingestion.application.ports import ParseRefusal
from ingestion.infrastructure.sandbox import LimitExceeded, Limits
from ingestion.infrastructure.sandbox_parser import SandboxParser
from tests.support_inprocess_child import run_child_in_process

DOCS = Path(__file__).parents[2] / "docs" / "test-documents"
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
LIMITS = Limits(
    max_pages=500, max_decompressed_bytes=1 << 30, max_expansion_ratio=100.0,
    max_child_seconds=120, child_memory_bytes=4 << 30, max_output_bytes=64 << 20,
)  # fmt: skip


@pytest.fixture(params=["sandbox", "in_process"])
def parser(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> SandboxParser:
    """Every lane test runs through the real sandbox child and again in this process: the child is a
    separate process that coverage cannot see, so the in-process variant is what measures the readers."""
    if request.param == "in_process":
        monkeypatch.setattr(
            "ingestion.infrastructure.sandbox_parser.run_child", run_child_in_process
        )
    return SandboxParser(LIMITS, ocr_dpi=100, ocr_max_pixels=1_000_000)


def doc(rel: str) -> bytes:
    return (DOCS / rel).read_bytes()


async def test_born_digital_pdf_gives_pages_headings_and_tables(parser: SandboxParser) -> None:
    out = await parser.parse(
        doc("01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf"),
        "application/pdf", "pdf",
    )  # fmt: skip
    assert (out.kind, out.lane, out.count, out.ocr) == ("pdf", "A", 60, ())
    assert [p.page for p in out.pages] == list(range(1, 61)), "1 to P, contiguous, never 0"
    assert any(b.kind == "table" for p in out.pages for b in p.blocks)
    assert any(b.kind == "heading" for p in out.pages for b in p.blocks)
    assert all(p.parser_id == "pdfplumber" and p.parser_version for p in out.pages)
    footers = [b.text for p in out.pages for b in p.blocks if "updated April 2026" in b.text]
    assert footers == [], "PC-4: the running footer is removed"


async def test_word_clauses_keep_their_hierarchy(parser: SandboxParser) -> None:
    out = await parser.parse(
        doc("03-word-specification/mid-tier-core-terms-v1.3A.docx"), DOCX, "docx"
    )
    assert out.count is None and len(out.pages) == 1 and out.pages[0].page is None
    refs = {b.clause_ref for b in out.pages[0].blocks if b.clause_ref}
    assert {"2.1", "2.1.1", "3.1.1(a)", "3.1.1(b)"} <= refs, "PC-1: (b) stays under 3.1.1"
    heads = [b.text for b in out.pages[0].blocks if b.kind == "heading"]
    assert "2. How the contract works" in heads


async def test_word_tables_keep_their_cells(parser: SandboxParser) -> None:
    out = await parser.parse(
        doc("03-word-specification/mid-tier-schedule-3-charges-v1.3A.docx"), DOCX, "docx"
    )
    tables = [b for b in out.pages[0].blocks if b.kind == "table"]
    assert len(tables) == 5 and all(len(t.rows) >= 1 for t in tables)


async def test_the_second_version_differs_by_one_clause(parser: SandboxParser) -> None:
    a = await parser.parse(
        doc("03-word-specification/mid-tier-schedule-3-charges-v1.3A.docx"), DOCX, "docx"
    )
    b = await parser.parse(
        doc("10-second-version/mid-tier-schedule-3-charges-v1.3A.v2.docx"), DOCX, "docx"
    )
    ta = [x.text for x in a.pages[0].blocks if x.text]
    tb = [x.text for x in b.pages[0].blocks if x.text]
    diff = [(x, y) for x, y in zip(ta, tb, strict=True) if x != y]
    assert len(diff) == 1 and "three (3)" in diff[0][0] and "six (6)" in diff[0][1]


async def test_a_password_protected_and_a_truncated_pdf_are_refused(parser: SandboxParser) -> None:
    with pytest.raises(ParseRefusal) as e:
        await parser.parse(
            doc("06-password-protected/mid-tier-buyer-guidance-pages-1-3.protected.pdf"),
            "application/pdf", "pdf",
        )  # fmt: skip
    assert e.value.code == "password_protected"
    with pytest.raises(ParseRefusal) as e:
        await parser.parse(
            doc("07-corrupt/mid-tier-buyer-guidance.truncated.pdf"), "application/pdf", "pdf"
        )
    assert e.value.code == "corrupt_file"


async def test_a_scan_has_no_text_layer_and_goes_to_lane_b(parser: SandboxParser) -> None:
    out = await parser.parse(
        doc("04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"),
        "application/pdf", "pdf",
    )  # fmt: skip
    assert out.pages == () and [n for n, _ in out.ocr] == list(range(1, 9)) and out.count == 8
    near = await parser.parse(
        doc("08-near-empty-scan/near-empty-scan.pdf"), "application/pdf", "pdf"
    )
    assert [n for n, _ in near.ocr] == [1], "a raster page with no text still goes to lane B"


async def test_a_text_layer_that_is_noise_is_not_trusted(parser: SandboxParser) -> None:
    out = await parser.parse(
        doc("04-scanned-pdf/hallett-frame-houses-1881.full.archive-org-text-layer.pdf"),
        "application/pdf", "pdf",
    )  # fmt: skip
    reasons = dict(out.ocr)
    assert "poor_text" in reasons.values() and "no_text" in reasons.values()
    assert len(out.pages) + len(out.ocr) <= 68


async def test_a_rendered_page_is_a_jpeg_on_white(parser: SandboxParser) -> None:
    from PIL import Image

    jpeg = await parser.render(
        doc("04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"), 1
    )
    im = Image.open(io.BytesIO(jpeg))
    assert im.format == "JPEG" and im.mode == "RGB" and im.size[0] * im.size[1] <= 1_000_000


async def test_a_transparent_png_is_flattened_onto_white(parser: SandboxParser) -> None:
    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGBA", (40, 40), (0, 0, 0, 0)).save(buf, "PNG")  # fully transparent
    out = await parser.parse(buf.getvalue(), "image/png", "png")
    assert out.kind == "image" and out.lane == "B" and [n for n, _ in out.ocr] == [1]
    jpeg = await parser.render(buf.getvalue(), 1)
    px = Image.open(io.BytesIO(jpeg)).getpixel((5, 5))
    assert min(px) > 240, "transparent became white, not black"


async def test_xlsx_is_one_table_per_sheet_with_exact_cells_and_the_arithmetic_check(
    parser: SandboxParser,
) -> None:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Bill 1"
    ws.append(["Item", "Qty", "Rate", "Amount"])
    ws.append(["Pipe", 10, 2.5, 25])
    ws.append(["Valve", 4, 11.25, 45])
    bad = wb.create_sheet("Bill 2")
    bad.append(["Item", "Qty", "Rate", "Amount"])
    bad.append(["Pipe", 10, 2.5, 26])  # 10 x 2.5 is 25
    buf = io.BytesIO()
    wb.save(buf)
    out = await parser.parse(buf.getvalue(), XLSX, "xlsx")
    assert [p.sheet for p in out.pages] == ["Bill 1", "Bill 2"] and out.lane == "C"
    t = next(b for b in out.pages[0].blocks if b.kind == "table")
    assert t.rows[2] == ("Valve", "4", "11.25", "45")
    assert [p.needs_review for p in out.pages] == [False, True]
    assert out.pages[1].reason == "table_arithmetic", "PC-2: a mismatch marks the page"


async def test_csv_html_text_and_markdown(parser: SandboxParser) -> None:
    csv = await parser.parse(b"Item;Qty\nPipe;10\nValve;4\n", "text/csv", "csv")
    assert csv.lane == "C" and csv.pages[0].blocks[0].rows[1] == ("Pipe", "10")
    html = await parser.parse(
        b"<html><head><style>p{}</style></head><body><h1>Scope</h1><p>The works include "
        b"drainage.</p><script>x()</script><table><tr><th>A</th><th>B</th></tr>"
        b"<tr><td>1</td><td>2</td></tr></table></body></html>", "text/html", "html",
    )  # fmt: skip
    kinds = [(b.kind, b.text or b.rows) for b in html.pages[0].blocks]
    assert kinds == [("heading", "Scope"), ("paragraph", "The works include drainage."),
                     ("table", (("A", "B"), ("1", "2")))]  # fmt: skip
    md = await parser.parse(b"# Payment\n\n14.2 Pay within 30 days.\n(a) by transfer\n", "", "md")
    assert [(b.kind, b.clause_ref) for b in md.pages[0].blocks] == [
        ("heading", None), ("clause", "14.2"), ("clause", "14.2(a)"),
    ]  # fmt: skip
    txt = await parser.parse(b"1. SCOPE\n\nThe works.\n", "text/plain", "txt")
    assert txt.pages[0].blocks[0].kind == "heading"


async def test_legacy_and_unknown_formats_have_no_lane(parser: SandboxParser) -> None:
    ole = await parser.parse(
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\0" * 600, "application/msword", "doc"
    )
    assert ole.kind == "legacy" and ole.pages == ()
    assert (await parser.parse(b"PK\x03\x04junk", "", "pptx")).kind == "no_lane"
    assert (await parser.parse(b"\x00\x01\x02binary", "", "")).kind == "no_lane"


async def test_a_page_cap_and_a_zip_bomb_are_stopped(parser: SandboxParser) -> None:
    small = SandboxParser(
        Limits(2, 1 << 30, 100.0, 120, 4 << 30, 64 << 20), ocr_dpi=100, ocr_max_pixels=10**6
    )
    with pytest.raises(ParseRefusal) as e:
        await small.parse(
            doc("01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf"),
            "application/pdf", "pdf",
        )  # fmt: skip
    assert e.value.code == "page_cap"
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("big.txt", b"0" * (50 << 20))
    with pytest.raises(LimitExceeded) as lim:
        await parser.parse(buf.getvalue(), "application/zip", "zip")
    assert lim.value.cause == "expansion_ratio"
