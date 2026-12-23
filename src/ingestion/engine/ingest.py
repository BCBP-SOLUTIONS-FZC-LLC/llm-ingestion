"""The ingest stages as engine functions: ``parse``, ``chunk`` and ``embed_store`` (LLD 7.3 to 7.7).

Each takes ids and references only and returns a small model (LLD 9.2). The IR and the chunk set
live in our working bucket (LLD 4.6, OQ-20) and the workflow carries their keys. A stage that finds
the document or the contract bad writes the quarantine and raises ``Quarantine`` (as
``resolve_collection`` does); a dependency that is down or busy is a ``Hold``; a purged, superseded
or ended version is ``Gone``. ``enrich`` and ``intake_checks`` are not built (they need the Domain
Profile Service): ``embed_store`` takes a chunk set that carries the enrich block and refuses one
that does not.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Mapping
from contextlib import aclosing
from typing import Any, NoReturn
from uuid import UUID

from ingestion.application import parse as parse_stage
from ingestion.application.embed import EmbedBlocked, embed_texts
from ingestion.application.engine_queries import StageInputs
from ingestion.application.ports import ParseRefusal, Tx
from ingestion.application.source import (
    ObjectFailure,
    ObjectUnavailable,
    SourceHold,
    SourceQuarantine,
    SourceRef,
    read_source,
)
from ingestion.application.store import (
    InvalidChunkSet,
    NotParsing,
    PlacementMoved,
    ResolveFailed,
    RoleVersionChanged,
    StoreStage,
    VerifyShortfall,
)
from ingestion.domain import ir as irmod
from ingestion.domain.chunker import NoUsableText, prefix
from ingestion.domain.chunker import chunk as cut
from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import TENANT_WIDE_ID
from ingestion.domain.collections import Hold as DomainHold
from ingestion.domain.collections import Quarantine as DomainQuarantine
from ingestion.domain.embedding_profile import EmbeddingProfile
from ingestion.domain.lifecycle import State
from ingestion.domain.reasons import HoldReason
from ingestion.domain.textstruct import references
from ingestion.engine.context import EngineContext, StageConfig, need_queries, need_sweeps
from ingestion.engine.control import _refuse, embed_blocked_error
from ingestion.engine.errors import Cancelled, Gone, Hold, Interrupted, Quarantine
from ingestion.engine.models import Chunked, Parsed, Stored
from ingestion.infrastructure.sandbox import ChildStopped, LimitExceeded
from langconfig import LANGCONFIG_VERSION

CHUNKER_VERSION = "1"  # bump with any change to the chunk rules or this function's cut
CHUNK_SET_VERSION = 1
_ENDED = (State.PURGED, State.SUPERSEDED, State.INDEXED, State.QUARANTINED)

Beat = Callable[[Mapping[str, int]], None]
Stop = Callable[[], bool]


def _need(ctx: EngineContext, *names: str) -> None:
    missing = [n for n in names if getattr(ctx, n) is None]
    if missing:
        raise ValueError(f"this function needs EngineContext.{', .'.join(missing)}")


def _prefix(tenant_id: UUID, version_id: UUID) -> str:
    return f"{tenant_id}/ingestion/{version_id}/"


async def _gate(ctx: EngineContext, tenant_id: UUID, version_id: UUID) -> StageInputs:
    """The version's inputs, or ``Gone`` (EA-6); a version that is not `parsing` is not ours."""

    async def look(tx: Tx) -> StageInputs:
        if await ctx.intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
            raise Gone("tenant")
        row = await ctx.versions.get(tx, version_id)
        inp = await need_queries(ctx).stage_inputs(tx, version_id)
        if row is None or inp is None or row.tombstone == "purged" or row.state in _ENDED:
            raise Gone("version")
        if row.state is not State.PARSING:
            raise ValueError(f"the version is {row.state.value}: resolve_collection comes first")
        if row.collection_id is None or inp.index_generation is None:
            raise ValueError("the version has no placement yet")
        return inp

    return await ctx.runner.run(tenant_id, look)


async def _quarantine(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, exc: SourceQuarantine, trace_id: str
) -> NoReturn:
    c = exc.classified
    await _refuse(ctx, tenant_id, version_id, c.reason.value, c.stage, c.cause, trace_id)


async def parse(
    ctx: EngineContext,
    tenant_id: UUID,
    version_id: UUID,
    *,
    heartbeat: Beat | None = None,
    stop: Stop | None = None,
    trace_id: str = "",
) -> Parsed:
    """Read the verified source, parse it in the sandbox, OCR what needs it, write the IR to S3.

    Order (LLD 7.3): the ``object_key`` prefix, the ``HEAD`` length, the verified decrypt stream
    drained into memory (the integrity gate: nothing derived from the bytes exists before the
    end-of-stream size and SHA-256 pass), then the sandboxed parse. The IR is written once, to
    ``{tenant}/ingestion/{version}/ir/{sha256}.json``, after all pages are read. A cap is a
    ``limit_exceeded`` quarantine; a stop at a page boundary or during a model call is
    ``Interrupted`` (retryable: finished OCR pages are cached); OCR down, busy or over quota is a
    ``Hold`` and never a failed page.
    """
    _need(ctx, "sources", "source_bucket", "decryptor", "parser", "objects", "stages")
    assert ctx.sources and ctx.decryptor and ctx.parser and ctx.objects and ctx.stages
    assert ctx.source_bucket
    inp = await _gate(ctx, tenant_id, version_id)
    if inp.object_key is None or inp.wrapped_data_key is None:
        raise Gone("version")  # the keys are nulled at purge
    if stop is not None and stop():
        raise Interrupted
    ref = SourceRef(
        tenant_id, version_id, version_id, inp.object_key, inp.object_version_id,
        inp.wrapped_data_key, inp.size_bytes, inp.sha256, trace_id,
    )  # fmt: skip
    # The row keeps no event id: the audit line's ``event_id`` carries the version id here.
    try:
        if inp.size_bytes > ctx.stages.max_source_bytes:
            raise LimitExceeded("decompressed_bytes", "the source is over the byte cap")
        buf = bytearray()
        async with aclosing(
            read_source(ctx.sources, ctx.decryptor, ctx.source_bucket, ref, stage=parse_stage.STAGE)
        ) as parts:
            async for part in parts:
                buf += part
                if len(buf) > inp.size_bytes:
                    raise LimitExceeded("decompressed_bytes", "more bytes than the event says")
                if stop is not None and stop():
                    raise parse_stage.StopRequested
        data = bytes(buf)
        del buf
        built = await parse_stage.build_ir(
            tenant_id, inp.sha256, data, inp.media_type, inp.extension,
            parser=ctx.parser, ocr=ctx.ocr, cache=ctx.objects,
            prefix=_prefix(tenant_id, version_id), settings=ctx.stages.parse,
            payer=ctx.stages.payer, correlation_id=trace_id, heartbeat=heartbeat, stop=stop,
        )  # fmt: skip
    except SourceHold as hold:
        raise Hold(hold.reason.value) from None
    except SourceQuarantine as q:
        await _quarantine(ctx, tenant_id, version_id, q, trace_id)
    except parse_stage.StopRequested, ChildStopped:
        raise Interrupted from None
    except LimitExceeded as cap:
        await _quarantine(ctx, tenant_id, version_id, parse_stage.refusal(cap.cause), trace_id)
    except ParseRefusal as refused:
        await _quarantine(ctx, tenant_id, version_id, parse_stage.refusal(refused.code), trace_id)
    body = irmod.dumps(built.ir)
    key = f"{irmod.ir_prefix(tenant_id, version_id)}{irmod.content_hash(body)}.json"
    try:
        await ctx.objects.put(key, body)  # one object: all or nothing
    except ObjectUnavailable:
        raise Hold(HoldReason.SOURCE_THROTTLED.value) from None
    except ObjectFailure:
        raise Hold(HoldReason.UNCLASSIFIED.value) from None
    langs = Counter(p.language for p in built.ir.pages if p.language != "und")
    majority = langs.most_common(1)[0][0] if langs else None
    await ctx.runner.run(
        tenant_id,
        lambda tx: need_queries(ctx).record_parse(
            tx, version_id, len(built.ir.pages), built.ocr_pages, built.ir.needs_review, majority
        ),
    )
    return Parsed(
        key, len(built.ir.pages), built.ir.needs_review, built.ocr_pages, built.ocr_calls,
        built.cache_hits,
    )  # fmt: skip


def _profile(ctx: EngineContext, inp: StageInputs) -> EmbeddingProfile:
    if ctx.profiles is None or inp.embedding_profile is None:
        raise Hold(HoldReason.PROFILE_UNAVAILABLE.value)
    found = ctx.profiles.get(inp.embedding_profile)
    if found is None:
        raise Hold(HoldReason.PROFILE_UNAVAILABLE.value)  # an unknown profile id: alert
    return found


def _title(blocks_text: list[str], document_id: UUID) -> str:
    """The first heading, else the text of ``document_id`` (LLD 4.3.2: never a file name)."""
    return (blocks_text[0][:200] if blocks_text else "") or str(document_id)


async def chunk(
    ctx: EngineContext,
    tenant_id: UUID,
    version_id: UUID,
    ir_key: str,
    *,
    heartbeat: Beat | None = None,
    stop: Stop | None = None,
    trace_id: str = "",
) -> Chunked:
    """Cut the IR into chunks by CH-1 to CH-10 and write the chunk set to S3 (OQ-20).

    The cap is the embedding profile's ``max_input_tokens`` less the room its document instruction
    takes (or ``chunk.max_tokens`` when lower); the counter is ``EngineContext.count_tokens``,
    and without it, or without the profile, the call is a ``Hold`` (``profile_unavailable``).
    The set is written to ``{tenant}/ingestion/{version}/chunks/{sha256}.json``: composed prefixes
    are not stored (CH-10) but their inputs are. No usable text is ``empty_extraction``
    (``zero_chunks``). Deterministic: the same IR, row and code give the same bytes (CH-8).
    """
    _need(ctx, "objects", "stages")
    assert ctx.objects and ctx.stages
    inp = await _gate(ctx, tenant_id, version_id)
    if ctx.count_tokens is None:
        raise Hold(HoldReason.PROFILE_UNAVAILABLE.value)
    profile = _profile(ctx, inp)
    want = f"{irmod.ir_prefix(tenant_id, version_id)}"
    if not ir_key.startswith(want) or "/" in ir_key[len(want) :]:
        raise ValueError("the IR key is not under this version's ir/ prefix")
    raw = await ctx.objects.get(ir_key)
    if raw is None:
        raise ValueError("the IR is not in the working bucket: run parse again (LLD 4.6)")
    if irmod.content_hash(raw) != ir_key[len(want) :].removesuffix(".json"):
        raise ValueError("the IR object is damaged: run parse again")
    try:
        ir = irmod.loads(raw)
    except irmod.InvalidIr:
        raise ValueError("the IR object is damaged: run parse again") from None
    blocks = irmod.to_blocks(ir)
    heads = [b.text for b in blocks if b.kind == "heading" and b.text.strip()]
    title = _title(heads, inp.document_id)
    count = ctx.count_tokens
    assert inp.collection_id is not None and inp.index_generation is not None
    cap = profile.max_input_tokens
    if ctx.stages.chunk_max_tokens:
        cap = min(cap, ctx.stages.chunk_max_tokens)
    cap -= count(profile.document_instruction)  # the instruction rides on every input (EM-7)
    if heartbeat is not None:
        heartbeat({"blocks": len(blocks)})
    try:
        pieces = cut(blocks, title=title, collection_id=inp.collection_id, cap=cap, count=count)
    except NoUsableText:
        await _refuse(
            ctx, tenant_id, version_id, "empty_extraction", "chunk", "zero_chunks", trace_id
        )
    by_page = {p.page: p for p in ir.pages}
    first = ir.pages[0]
    majority = Counter(p.language for p in ir.pages if p.language != "und")
    fallback = majority.most_common(1)[0][0] if majority else "und"
    out: list[dict[str, Any]] = []
    for i, pc in enumerate(pieces):
        src = by_page.get(pc.page_number, first)
        out.append(
            {
                "ordinal": i,
                "text": pc.text,
                "page_number": pc.page_number,
                "heading_path": list(pc.heading_path),
                "clause_ref": pc.clause_ref,
                "language": pc.language if pc.language != "und" else fallback,
                "script_direction": pc.script_direction,
                "references": list(references(pc.text)),
                "tokens": count(
                    prefix(title, pc.heading_path, pc.clause_ref, inp.collection_id)
                    + "\n"
                    + pc.text
                ),
                "lane": src.lane,
                "parser_id": src.parser_id,
                "parser_version": src.parser_version,
            }  # fmt: skip
        )
        if stop is not None and stop():
            raise Interrupted
    body = json.dumps(
        {
            "chunk_set_version": CHUNK_SET_VERSION,
            "chunker_version": CHUNKER_VERSION,
            "title": title,
            "collection_id": str(inp.collection_id),
            "index_generation": inp.index_generation,
            "token_cap": cap,
            "profile_id": profile.profile_id,
            "ir_key": ir_key,
            "chunks": out,
        },  # fmt: skip
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode()
    key = f"{_prefix(tenant_id, version_id)}chunks/{hashlib.sha256(body).hexdigest()}.json"
    try:
        await ctx.objects.put(key, body)
    except ObjectUnavailable:
        raise Hold(HoldReason.SOURCE_THROTTLED.value) from None
    except ObjectFailure:
        raise Hold(HoldReason.UNCLASSIFIED.value) from None
    return Chunked(key, len(out))


def _load_set(raw: bytes, tenant_id: UUID, version_id: UUID, key: str) -> dict[str, Any]:
    want = f"{_prefix(tenant_id, version_id)}chunks/"
    if not key.startswith(want) or hashlib.sha256(raw).hexdigest() != key[len(want) :].removesuffix(
        ".json"
    ):
        raise ValueError("the chunk set is not the object its key names")
    body: dict[str, Any] = json.loads(raw)
    if body.get("chunk_set_version") != CHUNK_SET_VERSION:
        raise ValueError("an unknown chunk set version")
    enrich = body.get("profile")
    if not isinstance(enrich, dict) or not all(
        isinstance(enrich.get(k), str) and enrich[k] for k in ("version", "ingestion_version")
    ):
        raise ValueError("the chunk set has not been enriched: enrich writes its `profile` block")
    return body


async def embed_store(
    ctx: EngineContext,
    tenant_id: UUID,
    version_id: UUID,
    chunk_set_key: str,
    *,
    heartbeat: Beat | None = None,
    stop: Stop | None = None,
    trace_id: str = "",
) -> Stored:
    """Read the enriched chunk set, embed it through the Gateway and store it (LLD 7.6, 7.7).

    Input is the composed prefix, then the text, with the profile's document instruction
    prepended (``instruction_mode`` ``prepend``; ``native`` is not built). Each input's token count
    is checked against the profile before any call (EM-7). Steps 1 to 11 of the store run in
    ``StoreStage``: it asks R&G's C-I1 and C-I2 and C-I4, so an R&G that does not answer is a
    ``Hold``. ``stop`` is checked after each batch and raises ``Cancelled`` (the vectors are in
    memory only: nothing is half-stored by it). A wrong dimension or model, a shortfall after
    verify, or a rejected chunk set is a ``store_failure`` or ``embed_failure`` quarantine.
    """
    _need(ctx, "objects", "embedder", "chunks", "intents", "stages")
    assert ctx.objects and ctx.embedder and ctx.chunks and ctx.intents and ctx.stages
    cfg: StageConfig = ctx.stages
    if cfg.embed_batch_size is None:
        raise ValueError("EMBED_BATCH_SIZE is required to embed: no limit is stated (OQ-129)")
    inp = await _gate(ctx, tenant_id, version_id)
    if ctx.count_tokens is None:
        raise Hold(HoldReason.PROFILE_UNAVAILABLE.value)
    profile = _profile(ctx, inp)
    if profile.instruction_mode != "prepend":
        raise ValueError("the profile's instruction_mode `native` is not built")
    raw = await ctx.objects.get(chunk_set_key)
    if raw is None:
        raise ValueError("the chunk set is not in the working bucket: run chunk again")
    body = _load_set(raw, tenant_id, version_id, chunk_set_key)
    assert inp.collection_id is not None and inp.index_generation is not None
    if (body["collection_id"], body["index_generation"]) != (
        str(inp.collection_id), inp.index_generation,
    ):  # fmt: skip
        raise Hold(HoldReason.UNCLASSIFIED.value)  # the placement moved since chunk: start again
    rows = body["chunks"]
    title, cid = body["title"], inp.collection_id
    texts = [
        profile.document_instruction
        + prefix(title, tuple(r["heading_path"]), r["clause_ref"], cid)
        + "\n"
        + r["text"]
        for r in rows
    ]
    counts = [ctx.count_tokens(t) for t in texts]
    batches = -(-len(texts) // cfg.embed_batch_size)
    done = 0

    def progress(_start: int, _size: int) -> None:
        nonlocal done
        done += 1
        if heartbeat is not None:
            heartbeat({"batches_done": done, "batches": batches})
        if stop is not None and stop():
            raise Cancelled

    try:
        result = await embed_texts(
            ctx.embedder, tenant_id, texts, counts, profile, batch_size=cfg.embed_batch_size,
            attempts=cfg.embed_attempts, payer=cfg.payer, residency_mode=cfg.residency_mode,
            correlation_id=trace_id, progress=progress,
        )  # fmt: skip
    except EmbedBlocked as blocked:
        err = embed_blocked_error(blocked)
        if isinstance(err, Quarantine):
            await _refuse(ctx, tenant_id, version_id, err.reason, err.stage, err.cause, trace_id)
        raise err from None
    prof = body["profile"]
    stage = StoreStage(
        ctx.runner, ctx.versions, ctx.chunks, ctx.index, ctx.resolver, ctx.outbox, ctx.intents,
        ctx.roles,
    )  # fmt: skip
    role_version = inp.role_version
    for attempt in range(2):  # one retry when the role changed meanwhile (LLD 7.7 step 8)
        chunks = [
            Chunk(
                document_version_id=version_id,
                chunk_ordinal=r["ordinal"],
                index_generation=inp.index_generation,
                collection_id=cid,
                tenant_id=tenant_id,
                tender_id=inp.tender_id or TENANT_WIDE_ID,
                document_id=inp.document_id,
                document_version=inp.version_number,
                knowledge_level=inp.knowledge_level or "",
                language=r["language"],
                script_direction=r["script_direction"],
                document_role=inp.document_role or "",
                document_title=title,
                text=r["text"],
                lane=r["lane"],
                parser_id=r["parser_id"],
                parser_version=r["parser_version"],
                chunker_version=body["chunker_version"],
                embedding_model_version=result.model,
                profile_version=prof["version"],
                profile_ingestion_version=prof["ingestion_version"],
                language_config_version=LANGCONFIG_VERSION,
                vector=result.vectors[i],
                heading_path=tuple(r["heading_path"]),
                clause_ref=r["clause_ref"],
                page_number=r["page_number"],
                references=tuple(r["references"]),
            )  # fmt: skip
            for i, r in enumerate(rows)
        ]
        try:
            res = await stage.run(
                tenant_id, version_id, chunks, dimension=profile.dimension,
                role_version=role_version, embedding_profile=profile.profile_id,
                heartbeat=(lambda: heartbeat({"batches_done": done, "batches": batches}))
                if heartbeat else None,
            )  # fmt: skip
            break
        except RoleVersionChanged:
            fresh = await _gate(ctx, tenant_id, version_id)
            if attempt or fresh.role_version == role_version:
                raise Hold(HoldReason.UNCLASSIFIED.value) from None
            inp, role_version = fresh, fresh.role_version
        except NotParsing:
            raise Gone("version") from None
        except PlacementMoved:
            raise Hold(HoldReason.UNCLASSIFIED.value) from None
        except ResolveFailed as failed:
            out = failed.outcome
            if isinstance(out, DomainHold):
                raise Hold(out.reason.value) from None
            assert isinstance(out, DomainQuarantine)
            await _refuse(
                ctx, tenant_id, version_id, out.reason.value, "store", out.cause, trace_id
            )
        except (InvalidChunkSet, VerifyShortfall) as bad:
            cause = "verify_shortfall" if isinstance(bad, VerifyShortfall) else "db_rejection"
            await _refuse(ctx, tenant_id, version_id, "store_failure", "store", cause, trace_id)
    cancel = await ctx.runner.run(tenant_id, lambda tx: _lower_open(ctx, tx, inp))
    return Stored(len(chunks), res.committed, res.notified, tuple(cancel))


async def _lower_open(ctx: EngineContext, tx: Tx, inp: StageInputs) -> list[str]:
    """``ingest:{id}:{attempt}`` of every lower version of the document still being parsed."""
    out: list[str] = []
    for s in await ctx.versions.siblings(tx, inp.tender_id, inp.document_id):
        if s.version_number < inp.version_number and s.state in (State.RECEIVED, State.PARSING):
            n = await need_sweeps(ctx).ingest_attempt(tx, s.document_version_id)
            out.append(f"ingest:{s.document_version_id}:{n}")
    return sorted(out)
