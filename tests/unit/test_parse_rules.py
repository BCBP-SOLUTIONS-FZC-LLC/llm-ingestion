"""Pure rules of the parse stage: sniffing, clause numbers, the IR, OCR answers, the token count,
and ``build_ir`` on documents that need no OCR (the OCR loop is in the integration tests, against
the real route and floci)."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from ingestion.application.parse import ParseSettings, build_ir, cache_key, refusal
from ingestion.application.source import SourceHold, SourceQuarantine
from ingestion.domain import ir as irmod
from ingestion.domain.ocr import OcrHold, OcrRefused, OcrRetry, OcrText, classify_ocr
from ingestion.domain.reasons import HoldReason
from ingestion.domain.sniff import Kind, sniff
from ingestion.domain.textstruct import ClauseTracker, references, script_of, word_like_share
from ingestion.domain.tokens import upper_bound_tokens
from ingestion.infrastructure.sandbox import Limits
from ingestion.infrastructure.sandbox_parser import SandboxParser

DOCS = Path(__file__).parents[2] / "docs" / "test-documents"
S = ParseSettings(None, 100, 1_000_000)


def test_sniff_goes_by_content_not_by_extension() -> None:
    assert sniff(b"%PDF-1.7\n", "text/plain", "txt").kind is Kind.PDF
    assert sniff(b"\xff\xd8\xff\xe0", "", "").kind is Kind.IMAGE
    assert sniff(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "", "doc").kind is Kind.LEGACY
    assert sniff(b"<!DOCTYPE html><p>x", "", "txt").kind is Kind.HTML
    assert sniff(b"a,b\n1,2\n", "", "csv").kind is Kind.CSV
    assert sniff(b"# t\n", "text/markdown", "").kind is Kind.MARKDOWN
    assert sniff(b"\x00\x01", "", "").kind is Kind.NO_LANE
    pdf = sniff(b"%PDF-1.7", "application/pdf", "docx")
    assert pdf.kind is Kind.PDF and not pdf.mismatch, "the declared media type agrees"
    assert sniff(b"%PDF-1.7", "image/png", "png").mismatch, "a mismatch is a warning, not a refusal"


def test_clause_numbers_keep_their_parents() -> None:
    t = ClauseTracker()
    got = [t.feed(x) for x in ["14.2 The supplier", "(a) one", "(i) first", "(b) two", "text"]]
    assert got == ["14.2", "14.2(a)", "14.2(a)(i)", "14.2(b)", None]


def test_script_and_references_and_noise() -> None:
    assert script_of("The supplier shall deliver the works on time") == ("en", "ltr")
    assert script_of("نص عربي طويل بما يكفي للكشف عن اللغة") == ("ar", "rtl")
    assert script_of("short") == ("und", "ltr")
    assert word_like_share("FBOM tlCEZlSTELL &; CO OS-CS O?OC IC") < 0.6
    assert references("see 3.1 and clause 14.2(b), Schedule 2") == (
        "clause 14.2(b)", "Schedule 2", "see 3.1",
    )  # fmt: skip


def test_the_ir_round_trips_and_refuses_page_zero() -> None:
    page = irmod.IrPage(1, "A", "T1", "p", "1", "en", "ltr", (irmod.IrBlock("heading", "A", 1),))
    ir = irmod.Ir("pdf", (page,))
    assert irmod.loads(irmod.dumps(ir)) == ir
    assert irmod.dumps(ir) == irmod.dumps(irmod.loads(irmod.dumps(ir))), "one IR, one hash"
    with pytest.raises(irmod.InvalidIr):
        irmod.validate(irmod.Ir("pdf", (irmod.IrPage(2, "A", "T1", "p", "1", "en", "ltr", ()),)))
    with pytest.raises(irmod.InvalidIr):
        irmod.loads(b'{"ir_version":1,"media_kind":"pdf","pages":[{"page":0}]}')
    with pytest.raises(irmod.InvalidIr):
        irmod.loads(b"not json")


def test_ocr_answers_map_as_the_embed_route_does() -> None:
    ok = {"model": "m", "choices": [{"message": {"content": "text"}}]}
    assert classify_ocr(200, ok) == OcrText("text", "m")
    assert classify_ocr(200, {"model": "m"}) == OcrRefused("gateway_contract_violation")
    assert classify_ocr(429, None, "7") == OcrHold(HoldReason.GATEWAY_QUOTA, 7)
    assert classify_ocr(404, None) == OcrHold(HoldReason.OCR_UNAVAILABLE)
    assert classify_ocr(503, {"error": {"code": "residency_capacity"}}).reason is (  # type: ignore[union-attr]
        HoldReason.RESIDENCY_CAPACITY
    )
    assert classify_ocr(502, None) == OcrRetry() and classify_ocr(None, None) == OcrRetry()
    assert classify_ocr(400, None) == OcrRefused("gateway_contract_violation")


def test_the_token_count_is_high_and_the_cache_key_names_every_input() -> None:
    text = "The contractor shall complete the works within 24 months."
    assert upper_bound_tokens(text) >= len(text.split())
    assert upper_bound_tokens("2026-12-22") > upper_bound_tokens("date")
    a = cache_key("p/", "h", 1, "m", 150, 100)
    assert a == cache_key("p/", "h", 1, "m", 150, 100)
    assert len({a, cache_key("p/", "h", 2, "m", 150, 100), cache_key("p/", "h", 1, "n", 150, 100),
                cache_key("p/", "h", 1, "m", 200, 100), cache_key("p/", "h", 1, "m", 150, 101),
                cache_key("p/", "g", 1, "m", 150, 100)}) == 6  # fmt: skip
    c = refusal("password_protected").classified
    assert (c.reason.value, c.cause) == ("stage_failure", "password_protected")
    assert refusal("page_cap").classified.reason.value == "limit_exceeded"


class NoStore:
    async def get(self, key: str) -> bytes | None:
        raise AssertionError("no OCR page here: the cache is not read")

    async def put(self, key: str, body: bytes) -> None:
        raise AssertionError("no OCR page here: the cache is not written")


async def run(data: bytes, media: str, ext: str):  # type: ignore[no-untyped-def]
    p = SandboxParser(
        Limits(500, 1 << 30, 100.0, 120, 4 << 30, 64 << 20), ocr_dpi=100, ocr_max_pixels=10**6
    )
    return await build_ir(
        uuid4(), "h", data, media, ext, parser=p, ocr=None, cache=NoStore(),  # type: ignore[arg-type]
        prefix="t/", settings=S,
    )  # fmt: skip


async def test_build_ir_for_a_word_file_and_the_refusals() -> None:
    word = (DOCS / "03-word-specification/mid-tier-schedule-2-specification-v1.3.docx").read_bytes()
    built = await run(word, "", "docx")
    assert (built.ir.media_kind, built.ocr_pages, built.ir.needs_review) == ("docx", 0, 0)
    with pytest.raises(SourceQuarantine) as e:
        await run(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\0" * 600, "application/msword", "doc")
    assert e.value.classified.cause == "legacy_format"
    with pytest.raises(SourceQuarantine) as e:
        await run(b"\x00\x01\x02", "", "")
    assert e.value.classified.cause == "no_lane"
    with pytest.raises(SourceQuarantine) as e:
        await run(b"   \n", "text/plain", "txt")
    assert (e.value.classified.reason.value, e.value.classified.cause) == (
        "empty_extraction", "near_empty_yield",
    )  # fmt: skip


async def test_a_scan_with_no_ocr_route_is_a_hold_never_a_failed_page() -> None:
    scan = DOCS / "04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"
    with pytest.raises(SourceHold) as e:
        await run(scan.read_bytes(), "application/pdf", "pdf")
    assert e.value.reason is HoldReason.OCR_UNAVAILABLE
