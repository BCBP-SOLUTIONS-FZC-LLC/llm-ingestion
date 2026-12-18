"""Erase-side engine functions (LLD 8, 9.2): EA-8, EA-5 and the steps of an erase."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID

from ingestion.application import visibility
from ingestion.application.ports import Tx
from ingestion.domain.collections import (
    TENANT_WIDE_ID,
    CollectionRef,
    PlacementFound,
    PlacementGone,
)
from ingestion.domain.iam_gate import CACHE_WAIT_S, Answer, classify
from ingestion.domain.lifecycle import State
from ingestion.domain.reasons import HoldReason
from ingestion.domain.versions import VersionRow
from ingestion.engine.context import EngineContext, need_queries
from ingestion.engine.errors import Hold, Interrupted
from ingestion.engine.models import (
    Deleted,
    EraseDecision,
    Fenced,
    OpenWork,
    PlacementRead,
    Published,
    Verified,
)

SCOPES = ("document_version", "tender", "tenant")
_IAM_ATTEMPTS = 3
_IAM_BACKOFF_S = (0.5, 1.0)  # between the attempts; the activity's own retry policy is the workers'


def _scope(scope: str) -> None:
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of {SCOPES}")


def _own_tenant(tenant_id: UUID, target_id: UUID) -> None:
    if target_id != tenant_id:
        raise ValueError("a tenant erase targets its own tenant")


def iam_decision(status: int | None) -> EraseDecision:
    """What IAM's I-17 answer means for a tenant purge (LLD ID-38). Only ``404`` proceeds.

    ``200`` is ``wait`` every time it is asked: the engine keeps no count, the workflow refuses
    after the second one. Anything else never purges: ``refuse`` with a code that says which kind.
    """
    answer = classify(status)
    if answer is Answer.GONE:
        return EraseDecision("proceed")
    if answer is Answer.PRESENT:
        return EraseDecision("wait", seconds=CACHE_WAIT_S)
    if status is None:
        return EraseDecision("refuse", code="iam_unreachable")
    return EraseDecision("refuse", code="iam_denied" if status in (401, 403) else "iam_error")


async def erase_should_proceed(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> EraseDecision:
    """EA-8: ``proceed``, ``abandon``, ``wait(seconds)`` or ``refuse(code)``, after the soak.

    A document or tender erase always proceeds: Tender owns that clock (LLD ID-13). A tenant erase
    proceeds only while ``tenant_registry`` still says `purging` (``abandon`` otherwise, ID-26) and
    IAM says the tenant is gone (``iam_decision``). With no IAM address configured it refuses:
    never a purge on a gate that cannot ask.
    """
    _scope(scope)
    if scope != "tenant":
        return EraseDecision("proceed")
    _own_tenant(tenant_id, target_id)
    status = await ctx.runner.run(tenant_id, lambda tx: ctx.intake.peek_tenant(tx, tenant_id))
    if status != "purging":
        return EraseDecision("abandon")
    if ctx.iam is None:
        return EraseDecision("refuse", code="iam_not_configured")
    code: int | None = None
    for attempt in range(_IAM_ATTEMPTS):
        code = await ctx.iam.tenant_status_code(tenant_id)
        if code is not None and code < 500:
            break  # an answer, even a refusal, is not retried; only silence and 5xx are
        if attempt + 1 < _IAM_ATTEMPTS:
            await asyncio.sleep(_IAM_BACKOFF_S[attempt])
    return iam_decision(code)


async def list_open_work(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> OpenWork:
    """EA-5: the workflow ids an erase must cancel, and for a tenant the erases it must wait for.

    ``cancel_ids`` are ``ingest:{document_version_id}:{attempt}`` of every `received` or `parsing`
    version in the scope. ``wait_ids`` (tenant scope only) are the open ``erase:document_version:*``
    and ``erase:tender:*`` ids: waited for, never cancelled (ID-33). Promotion workflows are not
    listed: promotion is out of launch (D-7) and has no table yet.
    """
    _scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
    q = need_queries(ctx)

    async def work(tx: Tx) -> OpenWork:
        ingest = await q.open_ingest(tx, scope, target_id)
        erases = await q.open_erases(tx) if scope == "tenant" else []
        return OpenWork(
            tuple(f"ingest:{v}:{n}" for v, n in ingest),
            tuple(f"erase:{s}:{t}" for s, t in erases),
        )

    return await ctx.runner.run(tenant_id, work)


def _step_scope(scope: str) -> None:
    """The erase steps below serve a document version or a tender; the tenant erase is not built."""
    if scope not in ("document_version", "tender"):
        raise ValueError("this erase step serves the scopes document_version and tender")


async def read_placement(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> PlacementRead:
    """Collect the scope's collections, ask R&G's C-I2 for each placement and save it in the ledger.

    The ledger holds the placement from here on: every later step builds its own filter from it
    (ID-41) and never asks R&G again. A collection R&G answers ``404`` for keeps its earlier saved
    placement; with none saved, or R&G down, the call is a ``Hold``. Repeating it refreshes the
    placement of the collections R&G still knows.
    """
    _step_scope(scope)
    q = need_queries(ctx)

    async def collect(tx: Tx) -> tuple[UUID, set[UUID], dict[UUID, set[int]], str | None]:
        if scope == "document_version":
            row = await ctx.versions.get(tx, target_id)
            cols, gens = await ctx.erase.scope(tx, target_id)
            tender = (row.tender_id if row else None) or TENANT_WIDE_ID
        else:
            listed, gens = await q.tender_collections(tx, target_id)
            cols, tender = set(listed), target_id
        return tender, cols, gens, await q.saved_placement(tx, scope, target_id)

    tender, cols, gens, prior_json = await ctx.runner.run(tenant_id, collect)
    prior = (
        {c["collection_id"]: c for c in json.loads(prior_json)["collections"]} if prior_json else {}
    )
    out: list[dict[str, Any]] = []
    from_saved = 0
    for cid in sorted({*cols, *(UUID(k) for k in prior)}, key=str):
        found = await ctx.resolver.placement(tenant_id, cid)
        if isinstance(found, PlacementFound):
            p = found.placement
            wanted = {*gens.get(cid, set()), p.active_index_generation}
            kept = set(prior.get(str(cid), {}).get("generations", []))
            out.append(
                {"collection_id": str(cid), "physical_collection": p.physical_collection,
                 "shard_key": p.shard_key, "generations": sorted(wanted | kept)}
            )  # fmt: skip
        elif isinstance(found, PlacementGone) and str(cid) in prior:
            from_saved += 1  # R&G no longer has it: the saved placement stands (LLD 8.3)
            old = prior[str(cid)]
            out.append({**old, "generations": sorted({*old["generations"], *gens.get(cid, set())})})
        else:
            raise Hold(HoldReason.RG_UNAVAILABLE.value)
    body = json.dumps({"tender_id": str(tender), "collections": out})

    async def save(tx: Tx) -> None:
        await q.save_placement(
            tx, tenant_id, scope, target_id, [UUID(str(c["collection_id"])) for c in out], body
        )

    await ctx.runner.run(tenant_id, save)
    return PlacementRead(len(out), sum(len(c["generations"]) for c in out), from_saved)


async def _refs(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> list[CollectionRef]:
    """The saved placement as one ref per collection and generation; refuses to guess."""
    saved = await ctx.runner.run(
        tenant_id, lambda tx: need_queries(ctx).saved_placement(tx, scope, target_id)
    )
    if saved is None:
        raise ValueError("read_placement has not saved a placement for this erase")
    body = json.loads(saved)
    return [
        CollectionRef(
            tenant_id,
            UUID(body["tender_id"]),
            UUID(c["collection_id"]),
            c["physical_collection"],
            c["shard_key"],
            int(g),
        )
        for c in body["collections"]
        for g in c["generations"]
    ]


async def fence_and_hide(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, trace_id: str = ""
) -> Fenced:
    """LLD 8.2 steps 2 and 3 (document scope only; a tender or tenant erase runs no fence, ID-33).

    Sets ``purged`` under the row lock, so a late store transaction aborts, and nulls the
    ``object_key`` and ``wrapped_data_key`` of the retained row (LLD 8.5); hides the version's
    own points and rows; then runs the visibility step, so a lower version may revive (S-09).
    A version never received has nothing to fence (``found`` false). A repeat changes nothing.
    """
    if ctx.chunks is None or ctx.intents is None:
        raise ValueError("this function needs EngineContext.chunks and .intents")
    chunks, intents = ctx.chunks, ctx.intents

    async def fence(tx: Tx) -> tuple[VersionRow | None, bool]:
        row = await ctx.versions.get(tx, version_id, lock="FOR UPDATE")
        if row is None:
            return None, False
        already = row.state is State.PURGED
        if not already:
            await need_queries(ctx).null_source_keys(
                tx, version_id
            )  # a purged row accepts no change
            await ctx.versions.move(tx, version_id, row.state, State.PURGED)
        return row, already

    row, already = await ctx.runner.run(tenant_id, fence)
    if row is None:
        return Fenced(False, False)
    await visibility.run(
        ctx.runner, ctx.versions, chunks, ctx.index, tenant_id, row.tender_id, row.document_id,
        outbox=ctx.outbox, intents=intents, trace_id=trace_id,
    )  # fmt: skip
    if row.collection_id is not None and row.index_generation is not None:
        ref = row.ref()

        async def hide(tx: Tx) -> None:  # Qdrant first, then rows: one order everywhere (LLD 6.4)
            _, gens = await ctx.erase.scope(tx, version_id)  # every generation its rows name
            for g in sorted({*gens.get(ref.collection_id, set()), ref.index_generation}):
                at = dataclasses.replace(ref, index_generation=g)
                await ctx.index.set_current(at, version_id, False)
                await chunks.set_current(tx, version_id, g, ref.collection_id, False)

        await ctx.runner.run(tenant_id, hide)
    return Fenced(True, already)


async def delete_points(
    ctx: EngineContext,
    tenant_id: UUID,
    scope: str,
    target_id: UUID,
    *,
    heartbeat: Callable[[Mapping[str, int]], None] | None = None,
    stop: Callable[[], bool] | None = None,
) -> Deleted:
    """Delete the scope's points per collection and generation, from the saved placement.

    A version's points go by version filter, a tender's by collection generation. Checks ``stop``
    before each generation and raises ``Interrupted`` (the next attempt resumes: the delete is
    idempotent and the counts are read from what is left).
    """
    _step_scope(scope)
    total = 0
    for i, ref in enumerate(await _refs(ctx, tenant_id, scope, target_id)):
        if stop is not None and stop():
            raise Interrupted
        if scope == "document_version":
            total += await ctx.index.count_version(ref, target_id)
            await ctx.index.delete_version(ref, target_id)
        else:
            total += await ctx.index.count_generation(ref)
            await ctx.index.delete_generation(ref)
        if heartbeat is not None:
            heartbeat({"generations_done": i + 1, "points": total})
    await ctx.runner.run(
        tenant_id,
        lambda tx: need_queries(ctx).merge_counts(
            tx, scope, target_id, json.dumps({"points": total})
        ),
    )
    return Deleted(total, 0)


async def delete_rows(
    ctx: EngineContext,
    tenant_id: UUID,
    scope: str,
    target_id: UUID,
    *,
    heartbeat: Callable[[Mapping[str, int]], None] | None = None,
    stop: Callable[[], bool] | None = None,
) -> Deleted:
    """Delete the scope's Postgres rows in one transaction (children first; LLD 8.5).

    A version keeps its row as a shell (its keys were nulled by the fence); a tender's version
    rows go too.
    """
    _step_scope(scope)
    q = need_queries(ctx)
    if stop is not None and stop():
        raise Interrupted

    async def work(tx: Tx) -> Deleted:
        if scope == "document_version":
            n = await ctx.erase.delete_chunks(tx, target_id)
            out = Deleted(0, n)
        else:
            assert ctx.tender_erase is not None
            chunk_rows, tombs, vers, _ = await ctx.tender_erase.delete_rows(tx, target_id)
            out = Deleted(0, chunk_rows, vers, tombs)
        await q.merge_counts(tx, scope, target_id, json.dumps({"chunk_rows": out.chunk_rows}))
        return out

    done = await ctx.runner.run(tenant_id, work)
    if heartbeat is not None:
        heartbeat({"chunk_rows": done.chunk_rows})
    return done


async def verify(ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID) -> Verified:
    """What is left in Qdrant and Postgres for the scope. The caller retries until both are zero."""
    _step_scope(scope)
    points = 0
    for ref in await _refs(ctx, tenant_id, scope, target_id):
        points += (
            await ctx.index.count_version(ref, target_id)
            if scope == "document_version"
            else await ctx.index.count_generation(ref)
        )
    rows = await ctx.runner.run(
        tenant_id, lambda tx: need_queries(ctx).erase_rows_left(tx, scope, target_id)
    )
    return Verified(points, rows)


async def ledger_and_publish(
    ctx: EngineContext,
    tenant_id: UUID,
    scope: str,
    target_id: UUID,
    verified: Verified,
    trace_id: str = "",
) -> Published:
    """Close the ledger row and write one ``DocumentPurged`` per collection, in one transaction.

    Refuses (``Hold``) unless ``verified`` and a fresh count are both zero: the event means
    "erased for good" (LLD 8.2).
    Only the call that closes the row writes the events (INT-7). A tender erase writes none (E-1).
    The durable S3 ledger object and the S3 delete are not built (no S3 yet).
    """
    _step_scope(scope)
    # The argument is advisory: the engine counts again, so a stale or wrong result from the
    # caller cannot close an erase that has not finished. ``verify`` raises ``ValueError`` when
    # no placement was saved, so a ledger row is never closed for an erase that did not start.
    now = await verify(ctx, tenant_id, scope, target_id)
    if verified.points or verified.rows or now.points or now.rows:
        raise Hold(HoldReason.UNCLASSIFIED.value)
    q = need_queries(ctx)
    saved = await ctx.runner.run(tenant_id, lambda tx: q.saved_placement(tx, scope, target_id))
    cids = [UUID(c["collection_id"]) for c in json.loads(saved)["collections"]] if saved else []

    async def work(tx: Tx) -> Published:
        closed, _ = await q.close_ledger(tx, tenant_id, scope, target_id)
        if not closed:
            return Published(False, 0)
        row = await ctx.versions.get(tx, target_id) if scope == "document_version" else None
        if row is None:  # a tender erase, or a version never received: no event
            return Published(True, 0)
        for cid in cids:
            data: dict[str, object] = {
                "tenant_id": str(tenant_id),
                "document_id": str(row.document_id),
                "document_version_id": str(target_id),
                "document_version": row.version_number,
                "collection_id": str(cid),
            }
            if row.tender_id is not None:
                data["tender_id"] = str(row.tender_id)
            await ctx.outbox.publish(tx, "DocumentPurged", tenant_id, target_id, data, trace_id)
        return Published(True, len(cids))

    return await ctx.runner.run(tenant_id, work)
