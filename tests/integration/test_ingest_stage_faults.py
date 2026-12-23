"""The error branches of `parse` and `chunk` (LLD 7.3, 7.4): what each failure becomes.

The real stack and the real sandbox, as `test_ingest_stages.py`. Two kinds of fault are injected,
both "our logic only": the working bucket's `put` is wrapped to raise the storage errors our S3 client
maps to (floci is Built only and cannot be made to fail on request), and an IR is written by hand
(through our own `ir.dumps`) where the parser would never produce it. Nothing here proves anything
about S3 or about a parser's output.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from itertools import count
from typing import Any

import pytest

from ingestion.application.source import ObjectFailure, ObjectUnavailable
from ingestion.domain import ir as irmod
from ingestion.domain.tokens import upper_bound_tokens
from ingestion.engine import Gone, Hold, Interrupted, Quarantine, chunk, parse
from tests.support_engine import purge_intent, version
from tests.support_ingest import Ingest
from tests.support_stack import sql, state_of

pytestmark = pytest.mark.integration
TEXT = b"".join(
    f"{i}.{j} The supplier shall deliver clause {i}.{j} within {j + 3} days of the order.\n".encode()
    for i in range(1, 5)
    for j in range(1, 5)
)


class FailingPut:
    """The working bucket, except that `put` raises ``error``; reads are the real thing."""

    def __init__(self, inner: Any, error: Exception) -> None:
        self._inner, self._error = inner, error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def put(self, key: str, body: bytes) -> None:
        raise self._error


def with_objects(i: Ingest, objects: Any) -> Any:
    return dataclasses.replace(i.full.ctx, objects=objects)


async def put_ir(i: Ingest, v: uuid.UUID, ir: irmod.Ir) -> str:
    body = irmod.dumps(ir)
    key = f"{irmod.ir_prefix(i.doc.tenant, v)}{irmod.content_hash(body)}.json"
    await i.full.ctx.objects.put(key, body)  # type: ignore[union-attr]
    return key


def page(*blocks: irmod.IrBlock) -> irmod.Ir:
    return irmod.Ir(
        "text",
        (irmod.IrPage(None, "A", "T1", "t", "1", "en", "ltr", tuple(blocks)),),
    )


async def test_a_tenant_under_erase_is_gone_for_parse(ingest: Ingest) -> None:
    v = await ingest.add(TEXT, "text/plain", "txt")
    await purge_intent(ingest.env, ingest.doc.tenant)
    with pytest.raises(Gone, match="tenant"):
        await parse(ingest.full.ctx, ingest.doc.tenant, v)


async def test_a_version_with_no_index_generation_is_refused_and_one_with_nulled_keys_is_gone(
    ingest: Ingest,
) -> None:
    t = ingest.doc.tenant
    bare = await version(ingest.env, ingest.doc, 80, state="parsing")
    await sql(
        ingest.env, ingest.doc,
        "UPDATE ingestion.document_version SET index_generation = NULL "
        "WHERE document_version_id = $1", bare,
    )  # fmt: skip
    with pytest.raises(ValueError, match="no placement"):
        await parse(ingest.full.ctx, t, bare)
    nulled = await version(
        ingest.env, ingest.doc, 81, state="parsing", object_key=None, wrapped_data_key=None
    )
    with pytest.raises(Gone, match="version"):
        await parse(ingest.full.ctx, t, nulled)  # purge nulls the keys: nothing left to read


async def test_a_source_over_the_byte_cap_is_a_limit_quarantine_before_any_read(
    ingest: Ingest,
) -> None:
    v = await ingest.add(TEXT, "text/plain", "txt")
    ctx = dataclasses.replace(
        ingest.full.ctx, stages=dataclasses.replace(ingest.full.ctx.stages, max_source_bytes=10)
    )
    with pytest.raises(Quarantine) as q:
        await parse(ctx, ingest.doc.tenant, v)
    assert (q.value.reason, q.value.stage, q.value.cause) == (
        "limit_exceeded", "parse", "decompressed_bytes",
    )  # fmt: skip
    assert await state_of(ingest.env, ingest.doc, v) == "quarantined"


async def test_a_stop_while_the_source_is_read_interrupts_and_leaves_the_version_parsing(
    ingest: Ingest,
) -> None:
    v = await ingest.add(TEXT, "text/plain", "txt")
    ticks = count()
    with pytest.raises(Interrupted):
        await parse(ingest.full.ctx, ingest.doc.tenant, v, stop=lambda: next(ticks) >= 1)
    assert await state_of(ingest.env, ingest.doc, v) == "parsing"


@pytest.mark.parametrize(
    ("error", "reason"),
    [(ObjectUnavailable("busy"), "source_throttled"), (ObjectFailure("refused"), "unclassified")],
)
async def test_a_working_bucket_that_refuses_the_ir_is_a_hold_not_a_quarantine(
    ingest: Ingest, error: Exception, reason: str
) -> None:
    v = await ingest.add(TEXT, "text/plain", "txt")
    ctx = with_objects(ingest, FailingPut(ingest.full.ctx.objects, error))
    with pytest.raises(Hold) as h:
        await parse(ctx, ingest.doc.tenant, v)
    assert h.value.reason == reason
    assert await state_of(ingest.env, ingest.doc, v) == "parsing"


@pytest.mark.parametrize(
    ("error", "reason"),
    [(ObjectUnavailable("busy"), "source_throttled"), (ObjectFailure("refused"), "unclassified")],
)
async def test_a_working_bucket_that_refuses_the_chunk_set_is_a_hold(
    ingest: Ingest, error: Exception, reason: str
) -> None:
    t = ingest.doc.tenant
    v = await ingest.add(TEXT, "text/plain", "txt")
    parsed = await parse(ingest.full.ctx, t, v)
    ctx = with_objects(ingest, FailingPut(ingest.full.ctx.objects, error))
    with pytest.raises(Hold) as h:
        await chunk(ctx, t, v, parsed.ir_key)
    assert h.value.reason == reason


async def test_chunk_refuses_an_ir_that_is_damaged(ingest: Ingest) -> None:
    t = ingest.doc.tenant
    v = await ingest.add(TEXT, "text/plain", "txt")
    prefix = irmod.ir_prefix(t, v)
    wrong_name = f"{prefix}{'0' * 64}.json"  # the bytes do not hash to the name
    await ingest.full.ctx.objects.put(wrong_name, b"{}")  # type: ignore[union-attr]
    with pytest.raises(ValueError, match="damaged"):
        await chunk(ingest.full.ctx, t, v, wrong_name)
    junk = b'{"ir_version": 1, "media_kind": "text", "pages": []}'  # right name, not an IR
    key = f"{prefix}{irmod.content_hash(junk)}.json"
    await ingest.full.ctx.objects.put(key, junk)  # type: ignore[union-attr]
    with pytest.raises(ValueError, match="damaged"):
        await chunk(ingest.full.ctx, t, v, key)


async def test_an_ir_with_no_text_is_an_empty_extraction_quarantine(ingest: Ingest) -> None:
    t = ingest.doc.tenant
    v = await ingest.add(TEXT, "text/plain", "txt")
    key = await put_ir(
        ingest, v, page(irmod.IrBlock("paragraph", "   "), irmod.IrBlock("heading", ""))
    )
    with pytest.raises(Quarantine) as q:
        await chunk(ingest.full.ctx, t, v, key)
    assert (q.value.reason, q.value.stage, q.value.cause) == (
        "empty_extraction", "chunk", "zero_chunks",
    )  # fmt: skip
    assert await state_of(ingest.env, ingest.doc, v) == "quarantined"


async def test_the_chunk_cap_is_the_lower_of_the_setting_and_the_profile_less_its_instruction(
    ingest: Ingest,
) -> None:
    t = ingest.doc.tenant
    v = await ingest.add(TEXT, "text/plain", "txt")
    parsed = await parse(ingest.full.ctx, t, v)
    ctx = dataclasses.replace(
        ingest.full.ctx, stages=dataclasses.replace(ingest.full.ctx.stages, chunk_max_tokens=60)
    )
    beats: list[dict[str, int]] = []
    out = await chunk(ctx, t, v, parsed.ir_key, heartbeat=lambda c: beats.append(dict(c)))
    body = json.loads(await ctx.objects.get(out.chunk_set_key))  # type: ignore[union-attr,arg-type]
    assert body["token_cap"] == 60 - upper_bound_tokens("search_document: ")
    assert out.chunks > 1 and max(r["tokens"] for r in body["chunks"]) <= body["token_cap"]
    assert beats == [{"blocks": beats[0]["blocks"]}] and beats[0]["blocks"] > 0


async def test_a_stop_while_the_chunks_are_cut_interrupts_and_writes_nothing(
    ingest: Ingest,
) -> None:
    from tests.support_floci import WORKING_BUCKET

    t = ingest.doc.tenant
    v = await ingest.add(TEXT, "text/plain", "txt")
    parsed = await parse(ingest.full.ctx, t, v)
    with pytest.raises(Interrupted):
        await chunk(ingest.full.ctx, t, v, parsed.ir_key, stop=lambda: True)
    keys = [x.key for x in await ingest.s3.list_versions(WORKING_BUCKET, f"{t}/ingestion/{v}/")]
    assert keys == [parsed.ir_key], "only the IR: no chunk set"
