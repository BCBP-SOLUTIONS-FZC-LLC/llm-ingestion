"""A4.1 and A7.1/A7.2 as engine functions against R&G's real Gateway on 127.0.0.1:1975, used as a
client only (the owner's local Gateway; its embed model and its `ocr` stand-in are R&G's, local,
unmerged: Built only, never Proven). Nothing starts, stops or configures it. R&G's own service is
a closed port: `embed_store` goes as far as C-I1 and holds there.

Faults are injected by wrapping the real clients; the Gateway is never replaced. Not running is a
failure, not a skip. The OCR model is R&G's local stand-in: no timing or capacity is concluded.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import json
import os
import uuid

import httpx
import pypdfium2 as pdfium
import pytest

from ingestion.application.parse import ParseSettings
from ingestion.domain.embedding import EmbedOutcome
from ingestion.engine import Cancelled, Hold, Quarantine, StageConfig, chunk, embed_store, parse
from ingestion.engine.errors import Interrupted
from ingestion.infrastructure.gateway_client import GatewayClient
from ingestion.infrastructure.ocr_client import GatewayOcrClient
from tests.support_floci import WORKING_BUCKET
from tests.support_ingest import DOCS, Ingest

pytestmark = pytest.mark.integration
BASE = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:1975")
OCR_MODEL = os.environ.get("OCR_MODEL_VERSION", "qwen2.5vl:3b")  # R&G's stated stand-in
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
SCAN = DOCS / "04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"


class Recording:
    """Wraps the real embed client and keeps what it was asked."""

    def __init__(self, inner: GatewayClient) -> None:
        self.inner, self.calls = inner, []

    async def embed(self, tenant_id, texts, **kw) -> EmbedOutcome:  # type: ignore[no-untyped-def]
        self.calls.append(list(texts))
        return await self.inner.embed(tenant_id, texts, **kw)


async def enriched_set(i: Ingest, n_docs: str = "core") -> tuple[uuid.UUID, str]:
    """Parse and chunk a Word file, then add the block enrich would write (test data: strings)."""
    v = await i.add(
        (DOCS / "03-word-specification/mid-tier-schedule-2-specification-v1.3.docx").read_bytes(),
        DOCX, "docx",
    )  # fmt: skip
    t = i.doc.tenant
    parsed = await parse(i.full.ctx, t, v)
    out = await chunk(i.full.ctx, t, v, parsed.ir_key)
    body = json.loads(await i.full.ctx.objects.get(out.chunk_set_key))  # type: ignore[union-attr,arg-type]
    body["profile"] = {"version": "test-profile-1", "ingestion_version": "test-ing-1"}
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    key = f"{t}/ingestion/{v}/chunks/{hashlib.sha256(raw).hexdigest()}.json"
    await i.full.ctx.objects.put(key, raw)  # type: ignore[union-attr]
    return v, key


async def test_embed_store_embeds_through_the_real_gateway_then_holds_at_r_and_g(
    ingest: Ingest,
) -> None:
    gw = GatewayClient(BASE, "/v1/embeddings", 120)
    rec = Recording(gw)
    try:
        ctx = dataclasses.replace(ingest.full.ctx, embedder=rec)
        v, key = await enriched_set(ingest)
        beats: list[dict[str, int]] = []
        with pytest.raises(Hold) as h:
            await embed_store(
                ctx, ingest.doc.tenant, v, key, heartbeat=lambda c: beats.append(dict(c))
            )
        assert h.value.reason == "rg_unavailable", "the store asked C-I1 and R&G is a closed port"
        sent = [t for call in rec.calls for t in call]
        body = json.loads(await ctx.objects.get(key))  # type: ignore[union-attr,arg-type]
        assert len(sent) == len(body["chunks"]) and all(
            t.startswith("search_document: ") for t in sent
        )
        assert all(len(c) <= 4 for c in rec.calls), "batches of at most EMBED_BATCH_SIZE"
        assert beats and beats[-1]["batches_done"] == beats[-1]["batches"]
        assert max(len(c) for c in rec.calls) >= 1
    finally:
        await gw.aclose()


async def test_embed_store_refuses_a_set_that_is_not_enriched_or_a_missing_batch_size(
    ingest: Ingest,
) -> None:
    t = ingest.doc.tenant
    v = await ingest.add(
        (DOCS / "03-word-specification/mid-tier-schedule-2-specification-v1.3.docx").read_bytes(),
        DOCX, "docx",
    )  # fmt: skip
    parsed = await parse(ingest.full.ctx, t, v)
    chunked = await chunk(ingest.full.ctx, t, v, parsed.ir_key)
    gw = GatewayClient(BASE, "/v1/embeddings", 120)
    try:
        ctx = dataclasses.replace(ingest.full.ctx, embedder=gw)
        with pytest.raises(ValueError, match="enriched"):
            await embed_store(ctx, t, v, chunked.chunk_set_key)
        no_batch = dataclasses.replace(ctx, stages=StageConfig(ParseSettings(None, 100, 10**6)))
        with pytest.raises(ValueError, match="EMBED_BATCH_SIZE"):
            await embed_store(no_batch, t, v, chunked.chunk_set_key)
    finally:
        await gw.aclose()


async def test_an_input_over_the_profiles_limit_is_quarantined_before_any_call(
    ingest: Ingest,
) -> None:
    gw = GatewayClient(BASE, "/v1/embeddings", 120)
    rec = Recording(gw)
    try:
        v, key = await enriched_set(ingest)
        # the counter that chunk used says the text fits; the embed stage counts again and
        # disagrees (a stricter counter): nothing may be sent
        ctx = dataclasses.replace(ingest.full.ctx, embedder=rec, count_tokens=lambda s: 10_000)
        with pytest.raises(Quarantine) as e:
            await embed_store(ctx, ingest.doc.tenant, v, key)
        assert (e.value.reason, e.value.cause) == ("embed_failure", "token_limit_exceeded")
        assert rec.calls == []
    finally:
        await gw.aclose()


async def test_a_stop_after_a_batch_cancels_the_embed(ingest: Ingest) -> None:
    gw = GatewayClient(BASE, "/v1/embeddings", 120)
    try:
        v, key = await enriched_set(ingest)
        ctx = dataclasses.replace(ingest.full.ctx, embedder=gw)
        with pytest.raises(Cancelled):
            await embed_store(ctx, ingest.doc.tenant, v, key, stop=lambda: True)
    finally:
        await gw.aclose()


def one_page(src: bytes, number: int = 0) -> bytes:
    """A PDF of one page of ``src``, made with the same library that renders (no hand-made PDF)."""
    out = pdfium.PdfDocument.new()
    out.import_pages(pdfium.PdfDocument(src), [number])
    buf = io.BytesIO()
    out.save(buf)
    return buf.getvalue()


def has_ocr_route() -> bool:
    r = httpx.get(f"{BASE}/v1/models", timeout=5)
    return any(m["id"] == "ocr" for m in r.json()["data"])


@pytest.fixture
async def ocr_ctx(ingest: Ingest):  # type: ignore[no-untyped-def]
    assert has_ocr_route(), "the Gateway lists no `ocr` class: not built on R&G's side yet"
    ocr = GatewayOcrClient(BASE, "/v1/chat/completions", 310)
    beats: list[dict[str, int]] = []
    ctx = dataclasses.replace(
        ingest.full.ctx, ocr=ocr,
        stages=StageConfig(
            ParseSettings(OCR_MODEL, 100, 1_000_000, ocr_attempts=1, heartbeat_s=1.0),
            embed_batch_size=4,
        ),
    )  # fmt: skip
    yield ctx, beats
    await ocr.aclose()


async def test_a_scanned_page_is_read_through_the_real_ocr_route_and_cached(
    ingest: Ingest,
    ocr_ctx,  # type: ignore[no-untyped-def]
) -> None:
    ctx, beats = ocr_ctx
    t = ingest.doc.tenant
    v = await ingest.add(one_page(SCAN.read_bytes(), 0), "application/pdf", "pdf")
    out = await parse(ctx, t, v, heartbeat=lambda c: beats.append(dict(c)))
    assert (out.pages, out.ocr_pages, out.ocr_calls, out.cache_hits) == (1, 1, 1, 0)
    ir = json.loads(await ctx.objects.get(out.ir_key))  # type: ignore[union-attr,arg-type]
    page = ir["pages"][0]
    assert page["lane"] == "B" and page["tier"] == "T3" and page["page"] == 1
    text = " ".join(b.get("text", "") for b in page["blocks"]).lower()
    assert text.strip(), "the route answered with text"
    assert any(w in text for w in ("frame", "houses", "specification", "hallett")), text[:200]
    assert beats and beats[-1]["ocr_pages_done"] == 1
    cached = await ingest.s3.list_versions(WORKING_BUCKET, f"{t}/ingestion/{v}/ocr/")
    assert len(cached) == 1
    again = await parse(ctx, t, v)  # a retry repeats no finished page
    assert (again.ocr_calls, again.cache_hits) == (0, 1) and again.ir_key == out.ir_key


async def test_a_stop_during_the_model_call_cancels_it_and_a_retry_resumes(
    ingest: Ingest,
    ocr_ctx,  # type: ignore[no-untyped-def]
) -> None:
    ctx, beats = ocr_ctx
    t = ingest.doc.tenant
    two = one_page(SCAN.read_bytes(), 0)
    v = await ingest.add(two, "application/pdf", "pdf")
    seen = {"beats": 0}

    def beat(c) -> None:  # type: ignore[no-untyped-def]
        seen["beats"] += 1

    with pytest.raises(Interrupted):  # the heartbeat fires every second while the call runs
        await parse(ctx, t, v, heartbeat=beat, stop=lambda: seen["beats"] >= 2)
    assert seen["beats"] >= 2, "a heartbeat came from the side task during the call"
    assert await ingest.s3.list_versions(WORKING_BUCKET, f"{t}/ingestion/{v}/ocr/") == []
    done = await parse(ctx, t, v)  # the next attempt reads the page
    assert done.ocr_calls == 1 and done.ocr_pages == 1


async def test_a_near_empty_scan_is_read_by_ocr_and_quarantined_as_empty(
    ingest: Ingest,
    ocr_ctx,  # type: ignore[no-untyped-def]
) -> None:
    """Fixture 08 is a white page with specks: lane B reads it, finds next to no text, and the
    version is quarantined `empty_extraction` (the silent-empty guard, PC-7). What a small stand-in
    model writes for a blank page is the model's: if it invents text this test says so."""
    ctx, _ = ocr_ctx
    v = await ingest.add(
        (DOCS / "08-near-empty-scan/near-empty-scan.pdf").read_bytes(), "application/pdf", "pdf"
    )
    with pytest.raises(Quarantine) as e:
        await parse(ctx, ingest.doc.tenant, v)
    assert (e.value.reason, e.value.cause) == ("empty_extraction", "near_empty_yield")
