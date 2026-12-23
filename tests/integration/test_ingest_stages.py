"""A3.1, A3.2, A3.4 as engine functions: `parse` and `chunk` on the real stack.

Real: Postgres with row security, OpenBao (the tenant key), the sandbox child, the library-sealed
source object. floci (Built only) is the source and working bucket. The documents are the public
ones of `docs/test-documents`. R&G is a closed port: nothing here reaches it. Not proven on Tender's
real object format (T35) or on real tender documents.
"""

from __future__ import annotations

import json

import pytest

from ingestion.domain import ir as irmod
from ingestion.engine import Gone, Hold, Quarantine, chunk, parse
from ingestion.engine.errors import Interrupted
from tests.support_engine import version
from tests.support_floci import WORKING_BUCKET
from tests.support_ingest import DOCS, Ingest
from tests.support_stack import state_of

pytestmark = pytest.mark.integration
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
CORE = "03-word-specification/mid-tier-core-terms-v1.3A.docx"


async def objects(i: Ingest, prefix: str) -> list[str]:
    return sorted(v.key for v in await i.s3.list_versions(WORKING_BUCKET, prefix))


async def test_parse_reads_the_verified_source_and_writes_one_content_addressed_ir(
    ingest: Ingest,
) -> None:
    v = await ingest.add((DOCS / CORE).read_bytes(), DOCX, "docx")
    beats: list[dict[str, int]] = []
    out = await parse(
        ingest.full.ctx, ingest.doc.tenant, v, heartbeat=lambda c: beats.append(dict(c))
    )
    t = ingest.doc.tenant
    assert out.ir_key.startswith(f"{t}/ingestion/{v}/ir/") and out.pages == 1
    assert (out.pages_needs_review, out.ocr_pages, out.ocr_calls) == (0, 0, 0)
    raw = await ingest.full.ctx.objects.get(out.ir_key)  # type: ignore[union-attr]
    assert raw is not None and irmod.content_hash(raw) in out.ir_key
    assert any(b.clause_ref == "3.1.1(a)" for b in irmod.loads(raw).pages[0].blocks)
    again = await parse(ingest.full.ctx, t, v)
    assert again.ir_key == out.ir_key, "the key is content-addressed: a repeat names the same IR"
    row = await ingest.env.runner.run(
        t,
        lambda tx: tx.fetchrow(
            "SELECT pages_parsed, ocr_pages, pages_needs_review, majority_language "
            "FROM ingestion.document_version WHERE document_version_id = $1", v,
        ),
    )  # fmt: skip
    assert tuple(row) == (1, 0, 0, "en")
    assert set(await objects(ingest, f"{t}/ingestion/{v}/")) == {out.ir_key}
    assert await state_of(ingest.env, ingest.doc, v) == "parsing"


@pytest.mark.parametrize(
    ("rel", "media", "ext", "reason", "cause"),
    [
        ("07-corrupt/mid-tier-buyer-guidance.truncated.pdf", "application/pdf", "pdf",
         "stage_failure", "corrupt_file"),
        ("06-password-protected/mid-tier-buyer-guidance-pages-1-3.protected.pdf",
         "application/pdf", "pdf", "stage_failure", "password_protected"),
    ],
)  # fmt: skip
async def test_a_bad_file_is_quarantined_by_parse(
    ingest: Ingest, rel: str, media: str, ext: str, reason: str, cause: str
) -> None:
    v = await ingest.add((DOCS / rel).read_bytes(), media, ext)
    with pytest.raises(Quarantine) as e:
        await parse(ingest.full.ctx, ingest.doc.tenant, v)
    assert (e.value.reason, e.value.stage, e.value.cause) == (reason, "parse", cause)
    assert await state_of(ingest.env, ingest.doc, v) == "quarantined"
    assert await objects(ingest, f"{ingest.doc.tenant}/ingestion/{v}/") == [], "no IR written"


async def test_a_hash_that_does_not_match_the_event_leaves_no_ir(ingest: Ingest) -> None:
    v = await ingest.add((DOCS / CORE).read_bytes(), DOCX, "docx", sha256="ab" * 32)
    with pytest.raises(Quarantine) as e:
        await parse(ingest.full.ctx, ingest.doc.tenant, v)
    assert (e.value.reason, e.value.cause) == (
        "input_contract_violation",
        "plaintext_hash_mismatch",
    )
    assert await objects(ingest, f"{ingest.doc.tenant}/ingestion/{v}/") == []


async def test_a_cap_is_a_limit_exceeded_quarantine(ingest: Ingest) -> None:
    import dataclasses

    from ingestion.infrastructure.sandbox_parser import SandboxParser
    from tests.support_ingest import LIMITS

    tiny = dataclasses.replace(LIMITS, max_pages=3)
    ctx = dataclasses.replace(
        ingest.full.ctx, parser=SandboxParser(tiny, ocr_dpi=100, ocr_max_pixels=10**6)
    )
    pdf = DOCS / "01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf"
    v = await ingest.add(pdf.read_bytes(), "application/pdf", "pdf")
    with pytest.raises(Quarantine) as e:
        await parse(ctx, ingest.doc.tenant, v)
    assert (e.value.reason, e.value.cause) == ("limit_exceeded", "page_cap")


async def test_a_scan_with_no_ocr_route_holds_and_a_stop_interrupts(ingest: Ingest) -> None:
    scan = DOCS / "04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"
    v = await ingest.add(scan.read_bytes(), "application/pdf", "pdf")
    with pytest.raises(Hold) as h:
        await parse(ingest.full.ctx, ingest.doc.tenant, v)
    assert h.value.reason == "ocr_unavailable"
    with pytest.raises(Interrupted):
        await parse(ingest.full.ctx, ingest.doc.tenant, v, stop=lambda: True)
    assert await state_of(ingest.env, ingest.doc, v) == "parsing"


async def test_parse_is_gone_for_a_version_that_is_not_in_play(ingest: Ingest) -> None:
    t = ingest.doc.tenant
    import uuid

    with pytest.raises(Gone):
        await parse(ingest.full.ctx, t, uuid.uuid4())
    done = await version(ingest.env, ingest.doc, 90, state="indexed")
    with pytest.raises(Gone):
        await parse(ingest.full.ctx, t, done)
    fresh = await version(ingest.env, ingest.doc, 91, state="received", placed=False)
    with pytest.raises(ValueError):
        await parse(ingest.full.ctx, t, fresh)


async def test_chunk_writes_a_deterministic_set_within_the_cap(ingest: Ingest) -> None:
    v = await ingest.add((DOCS / CORE).read_bytes(), DOCX, "docx")
    t = ingest.doc.tenant
    parsed = await parse(ingest.full.ctx, t, v)
    out = await chunk(ingest.full.ctx, t, v, parsed.ir_key)
    assert out.chunk_set_key.startswith(f"{t}/ingestion/{v}/chunks/") and out.chunks > 50
    body = json.loads(await ingest.full.ctx.objects.get(out.chunk_set_key))  # type: ignore[union-attr,arg-type]
    rows = body["chunks"]
    assert [r["ordinal"] for r in rows] == list(range(len(rows)))
    assert max(r["tokens"] for r in rows) <= body["token_cap"], "CH-4 on the counter given"
    assert all(r["text"].strip() and r["language"] == "en" and r["lane"] == "A" for r in rows)
    assert any(r["clause_ref"] == "3.1.1(a)" for r in rows) and any(r["heading_path"] for r in rows)
    assert body["title"] and "profile" not in body, "enrich has not run: no profile block"
    again = await chunk(ingest.full.ctx, t, v, parsed.ir_key)
    assert again == out, "CH-8: the same IR gives the same bytes and the same key"


async def test_chunk_refuses_what_it_cannot_use(ingest: Ingest) -> None:
    import dataclasses
    import uuid

    t = ingest.doc.tenant
    v = await ingest.add((DOCS / CORE).read_bytes(), DOCX, "docx")
    parsed = await parse(ingest.full.ctx, t, v)
    no_counter = dataclasses.replace(ingest.full.ctx, count_tokens=None)
    with pytest.raises(Hold) as h:
        await chunk(no_counter, t, v, parsed.ir_key)
    assert h.value.reason == "profile_unavailable"
    no_profiles = dataclasses.replace(ingest.full.ctx, profiles=None)
    with pytest.raises(Hold):
        await chunk(no_profiles, t, v, parsed.ir_key)
    with pytest.raises(ValueError):  # another version's prefix
        await chunk(ingest.full.ctx, t, v, parsed.ir_key.replace(str(v), str(uuid.uuid4())))
    gone = parsed.ir_key.rsplit("/", 1)[0] + "/" + "0" * 64 + ".json"
    with pytest.raises(ValueError):
        await chunk(ingest.full.ctx, t, v, gone)
    # a text with no words is no chunk at all
    e = await ingest.add(b"1.\n", "text/plain", "txt")
    with pytest.raises(Quarantine):
        await parse(ingest.full.ctx, t, e)  # near-empty yield is caught at parse
