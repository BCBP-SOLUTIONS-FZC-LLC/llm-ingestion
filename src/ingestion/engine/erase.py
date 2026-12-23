"""Erase-side engine functions (LLD 8, 9.2): EA-8, EA-5 and the steps of an erase."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import math
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from ingestion.application import visibility
from ingestion.application.ports import Tx
from ingestion.application.source import ObjectFailure, ObjectGone, ObjectUnavailable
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
from ingestion.engine.context import EngineContext, need_queries, need_sweeps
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
SOAK_WAIT = "tenant_soak"
"""The ``code`` of the ``wait`` that is the soak. IAM's ``wait`` (a ``200``) carries no code: the
workflow refuses after the second of those and must not count a soak wait as one of them."""
_IAM_ATTEMPTS = 3
_IAM_BACKOFF_S = (0.5, 1.0)  # between the attempts; the activity's own retry policy is the workers'


def _scope(scope: str) -> None:
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of {SCOPES}")


def _own_tenant(tenant_id: UUID, target_id: UUID) -> None:
    if target_id != tenant_id:
        raise ValueError("a tenant erase targets its own tenant")


async def _tenant_state(ctx: EngineContext, tenant_id: UUID) -> tuple[str | None, Any]:
    """The registry's status and the tenant's ledger row, read in one transaction."""

    async def look(tx: Tx) -> tuple[str | None, Any]:
        return (
            await ctx.intake.peek_tenant(tx, tenant_id),
            await need_queries(ctx).ledger_entry(tx, "tenant", tenant_id),
        )

    return await ctx.runner.run(tenant_id, look)


async def require_tenant_erasable(ctx: EngineContext, tenant_id: UUID) -> None:
    """A tenant-scope delete step runs only for a tenant the registry says is being purged.

    ``purging`` with its soak run out, or ``purged`` (a repeated step, or an operator's replay
    after a restore); any other state, or no registry row, is a ``ValueError``: a caller that
    skipped the gate, or a forged input, deletes nothing. IAM is the gate's alone.
    """
    status, entry = await _tenant_state(ctx, tenant_id)
    if status == "purged":
        return
    if status != "purging" or entry is None:
        raise ValueError("a tenant erase runs only for a tenant that is purging")
    if int(entry.started_at.timestamp()) + ctx.limits.tenant_purge_soak_s > time.time():
        raise ValueError("the soak of this tenant purge has not run out")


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
    proceeds only while ``tenant_registry`` still says `purging` (``abandon`` otherwise, ID-26),
    its ledger intent is open, the soak has run out and IAM says the tenant is gone
    (``iam_decision``). The soak is counted here, from the ledger row's ``started_at`` plus
    ``Limits.tenant_purge_soak_s`` (``TENANT_PURGE_SOAK_DAYS``), and is never taken from the
    caller: until it ends the answer is ``wait(seconds left)`` with ``code="tenant_soak"`` (IAM's
    ``wait`` has no code, so the workflow can tell them apart), and IAM is not asked. A tenant
    with no ledger intent is ``abandon`` (the consumer writes the intent with the flip). With no
    IAM address configured it refuses: never a purge on a gate that cannot ask.
    """
    _scope(scope)
    if scope != "tenant":
        return EraseDecision("proceed")
    _own_tenant(tenant_id, target_id)
    if ctx.limits.dr_mode:  # LLD 17.8: the tenant purge waits for the restore to be checked
        return EraseDecision("abandon")
    status, entry = await _tenant_state(ctx, tenant_id)
    if status != "purging" or entry is None or entry.status == "completed":
        return EraseDecision("abandon")
    # The same instant the consumer passes as ``not_before``: the whole second, then the soak.
    ends = int(entry.started_at.timestamp()) + ctx.limits.tenant_purge_soak_s
    if (left := ends - time.time()) > 0:
        return EraseDecision("wait", seconds=max(1, math.ceil(left)), code=SOAK_WAIT)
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
    """The erase steps serve a document version, a tender or a tenant."""
    _scope(scope)


async def _put_ledger(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID, status: str
) -> None:
    """Write the ledger row's current state to S3 under Object Lock (LLD 8.6), when it is wired.

    Called when the placement is saved and again when the erase completes: the bucket is
    versioned, so each write is its own locked version and the replay reads the latest. Ids,
    counts, times and the placement only (ID-14). A failure is a ``Hold``: the erase goes on
    only when its durable record could be written.
    """
    if ctx.durable is None:
        return
    entry = await ctx.runner.run(
        tenant_id, lambda tx: need_queries(ctx).ledger_entry(tx, scope, target_id)
    )
    if entry is None:
        raise ValueError("no ledger row to write to S3")
    body = {
        "scope": scope, "target_id": str(target_id), "tenant_id": str(tenant_id), "status": status,
        "started_at": entry.started_at.isoformat(), "placement": json.loads(entry.placement),
        "counts": json.loads(entry.counts),
    }  # fmt: skip
    if status == "completed":
        body["completed_at"] = datetime.now(UTC).isoformat()
    try:
        await ctx.durable.put(entry.ledger_id, body)
    except ObjectUnavailable:
        raise Hold(HoldReason.SOURCE_THROTTLED.value) from None
    except (ObjectFailure, ObjectGone) as exc:
        raise Hold(HoldReason.UNCLASSIFIED.value) from exc


async def read_placement(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> PlacementRead:
    """Collect the scope's collections, ask R&G's C-I2 for each placement and save it in the ledger.

    The ledger holds the placement from here on: every later step builds its own filter from it
    (ID-41) and never asks R&G again. A collection R&G answers ``404`` for keeps its earlier saved
    placement; with none saved, or R&G down, the call is a ``Hold``. Repeating it refreshes the
    placement of the collections R&G still knows. A tender's version ids are saved too (the S3
    prefixes need them after ``delete_rows`` has removed the rows), and a tenant's collections
    each carry their own tender id. The placement is then written to the S3 ledger.

    A tenant scope targets its own tenant and runs only while ``tenant_registry`` says `purging`:
    for any other tenant nothing is read, saved or written to S3 and the answer is an empty
    ``PlacementRead(0, 0, 0)`` (the gate then says ``abandon``). The check comes first, before
    R&G is asked and before the ledger row or its locked S3 entry exist.
    """
    _step_scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        if (await _tenant_state(ctx, tenant_id))[0] != "purging":
            return PlacementRead(0, 0, 0)
    q = need_queries(ctx)

    async def collect(
        tx: Tx,
    ) -> tuple[dict[UUID, UUID], dict[UUID, set[int]], list[UUID], str | None]:
        versions: list[UUID] = []
        if scope == "document_version":
            row = await ctx.versions.get(tx, target_id)
            cols, gens = await ctx.erase.scope(tx, target_id)
            tender = (row.tender_id if row else None) or TENANT_WIDE_ID
            tender_of = {c: tender for c in cols}
        elif scope == "tender":
            listed, gens = await q.tender_collections(tx, target_id)
            tender_of = {c: target_id for c in listed}
            versions = await need_sweeps(ctx).tender_version_ids(tx, target_id)
        else:
            pairs, gens = await need_sweeps(ctx).tenant_collections(tx)
            tender_of = dict(pairs)
        return tender_of, gens, versions, await q.saved_placement(tx, scope, target_id)

    tender_of, gens, versions, prior_json = await ctx.runner.run(tenant_id, collect)
    prior_body = json.loads(prior_json) if prior_json else {}
    prior = {c["collection_id"]: c for c in prior_body.get("collections", [])}
    out: list[dict[str, Any]] = []
    from_saved = 0
    for cid in sorted({*tender_of, *(UUID(k) for k in prior)}, key=str):
        found = await ctx.resolver.placement(tenant_id, cid)
        before = prior.get(str(cid), {})
        if isinstance(found, PlacementFound):
            p = found.placement
            wanted = {*gens.get(cid, set()), p.active_index_generation}
            kept = set(before.get("generations", []))
            out.append(
                {"collection_id": str(cid), "physical_collection": p.physical_collection,
                 "shard_key": p.shard_key, "generations": sorted(wanted | kept),
                 "tender_id": str(tender_of.get(cid) or before["tender_id"])}
            )  # fmt: skip
        elif isinstance(found, PlacementGone) and str(cid) in prior:
            from_saved += 1  # R&G no longer has it: the saved placement stands (LLD 8.3)
            out.append(
                {**before, "generations": sorted({*before["generations"], *gens.get(cid, set())})}
            )
        else:
            raise Hold(HoldReason.RG_UNAVAILABLE.value)
    first = tender_of.get(next(iter(tender_of))) if tender_of else None
    body = {
        "tender_id": str(first or target_id),
        "collections": out,
        "version_ids": sorted({*prior_body.get("version_ids", []), *map(str, versions)}),
    }

    async def save(tx: Tx) -> None:
        await q.save_placement(
            tx, tenant_id, scope, target_id, [UUID(str(c["collection_id"])) for c in out],
            json.dumps(body),
        )  # fmt: skip

    await ctx.runner.run(tenant_id, save)
    await _put_ledger(ctx, tenant_id, scope, target_id, "running")
    return PlacementRead(len(out), sum(len(c["generations"]) for c in out), from_saved)


async def _saved(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> dict[str, Any]:
    """The saved placement body; refuses to guess when ``read_placement`` has not run."""
    saved = await ctx.runner.run(
        tenant_id, lambda tx: need_queries(ctx).saved_placement(tx, scope, target_id)
    )
    if saved is None:
        raise ValueError("read_placement has not saved a placement for this erase")
    return dict(json.loads(saved))


async def _refs(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> list[CollectionRef]:
    """The saved placement as one ref per collection and generation; refuses to guess."""
    body = await _saved(ctx, tenant_id, scope, target_id)
    return [
        CollectionRef(
            tenant_id,
            UUID(c.get("tender_id") or body["tender_id"]),
            UUID(c["collection_id"]),
            c["physical_collection"],
            c["shard_key"],
            int(g),
        )
        for c in body["collections"]
        for g in c["generations"]
    ]


def scope_prefixes(tenant_id: UUID, scope: str, target_id: UUID, body: dict[str, Any]) -> list[str]:
    """The S3 prefixes of the scope in our working bucket (LLD 4.6): never Tender's source."""
    if scope == "document_version":
        return [f"{tenant_id}/ingestion/{target_id}/"]
    if scope == "tender":
        return [f"{tenant_id}/ingestion/{v}/" for v in body.get("version_ids", [])]
    return [f"{tenant_id}/"]


def _cache_ids(scope: str, target_id: UUID, body: dict[str, Any]) -> list[str] | None:
    """The discriminators of the scope's cache keys; None is every key of the tenant."""
    if scope == "document_version":
        return [str(target_id)]
    if scope == "tender":
        return [str(target_id), *body.get("version_ids", [])]
    return None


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

    A version's points go by version filter, a tender's or a tenant's by collection generation
    (one collection at a time, each under its own tender: never tenant-wide in one filter).
    Checks ``stop`` before each generation and raises ``Interrupted`` (the next attempt resumes:
    the delete is idempotent and the counts are read from what is left).
    """
    _step_scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)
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
    rows go too; a tenant's every row goes but ``tenant_registry`` and the ledger. For a tenant,
    row security limits each statement to the bound tenant: none names a tenant.
    """
    _step_scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)
    q = need_queries(ctx)
    if stop is not None and stop():
        raise Interrupted

    async def work(tx: Tx) -> Deleted:
        if scope == "document_version":
            n = await ctx.erase.delete_chunks(tx, target_id)
            out = Deleted(0, n)
        elif scope == "tender":
            assert ctx.tender_erase is not None
            chunk_rows, tombs, vers, _ = await ctx.tender_erase.delete_rows(tx, target_id)
            out = Deleted(0, chunk_rows, vers, tombs)
        else:
            chunk_rows, tombs, vers, _ = await need_sweeps(ctx).delete_tenant_rows(tx)
            out = Deleted(0, chunk_rows, vers, tombs)
        await q.merge_counts(tx, scope, target_id, json.dumps({"chunk_rows": out.chunk_rows}))
        return out

    done = await ctx.runner.run(tenant_id, work)
    if heartbeat is not None:
        heartbeat({"chunk_rows": done.chunk_rows})
    return done


def _hold_for(exc: Exception) -> Hold:
    """An erase never quarantines (INT-9): a storage or cache failure is a hold."""
    if isinstance(exc, ObjectUnavailable):
        return Hold(HoldReason.SOURCE_THROTTLED.value)
    return Hold(HoldReason.UNCLASSIFIED.value)


async def delete_objects(
    ctx: EngineContext,
    tenant_id: UUID,
    scope: str,
    target_id: UUID,
    *,
    heartbeat: Callable[[Mapping[str, int]], None] | None = None,
    stop: Callable[[], bool] | None = None,
) -> Deleted:
    """Delete every object version and delete marker of the scope in our working bucket (LLD 8.2).

    A version: ``{tenant}/ingestion/{version}/``; a tender: that prefix for each of its versions
    (saved by ``read_placement``, because ``delete_rows`` removes the rows); a tenant:
    ``{tenant}/``. Tender's source object is never touched: this function takes no bucket and
    the working store is bound to ``S3_BUCKET``. Idempotent; a failure is a ``Hold``.
    """
    _step_scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)
    if ctx.objects is None:
        raise ValueError("this function needs EngineContext.objects (S3_BUCKET)")
    body = await _saved(ctx, tenant_id, scope, target_id)
    total = 0
    for i, prefix in enumerate(scope_prefixes(tenant_id, scope, target_id, body)):
        if stop is not None and stop():
            raise Interrupted
        try:
            total += await ctx.objects.delete_prefix(prefix)
        except (ObjectUnavailable, ObjectFailure, ObjectGone) as exc:
            raise _hold_for(exc) from None
        if heartbeat is not None:
            heartbeat({"prefixes_done": i + 1, "objects": total})
    await ctx.runner.run(
        tenant_id,
        lambda tx: need_queries(ctx).merge_counts(
            tx, scope, target_id, json.dumps({"objects": total})
        ),
    )
    return Deleted(0, 0, objects=total)


async def delete_caches(
    ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID
) -> Deleted:
    """Delete the scope's Valkey keys (``{tenant_id}:{cache}:{discriminator}``, LLD 4.6, 8.5)."""
    _step_scope(scope)
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)
    if ctx.caches is None:
        raise ValueError("this function needs EngineContext.caches (VALKEY_URL)")
    body = await _saved(ctx, tenant_id, scope, target_id)
    try:
        n = await ctx.caches.delete(tenant_id, _cache_ids(scope, target_id, body))
    except Exception:
        raise Hold(HoldReason.DEPENDENCY_PAUSED.value) from None
    return Deleted(0, 0, caches=n)


async def verify(ctx: EngineContext, tenant_id: UUID, scope: str, target_id: UUID) -> Verified:
    """What is left in Qdrant, Postgres, S3 and Valkey. The caller retries until all are zero.

    S3 and Valkey are counted when the context has them (a context built without S3 has no
    intermediates to count).
    """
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
    body = await _saved(ctx, tenant_id, scope, target_id)
    objects = caches = 0
    try:
        if ctx.objects is not None:
            for prefix in scope_prefixes(tenant_id, scope, target_id, body):
                objects += await ctx.objects.count(prefix)
        if ctx.caches is not None:
            caches = await ctx.caches.count(tenant_id, _cache_ids(scope, target_id, body))
    except (ObjectUnavailable, ObjectFailure, ObjectGone) as exc:
        raise _hold_for(exc) from None
    except Exception:
        raise Hold(HoldReason.DEPENDENCY_PAUSED.value) from None
    return Verified(points, rows, objects, caches)


async def ledger_and_publish(
    ctx: EngineContext,
    tenant_id: UUID,
    scope: str,
    target_id: UUID,
    verified: Verified,
    trace_id: str = "",
) -> Published:
    """Close the ledger row and write one ``DocumentPurged`` per collection, in one transaction.

    Refuses (``Hold``) unless ``verified`` and a fresh count are all zero: the event means
    "erased for good" (LLD 8.2). The completed entry is written to the S3 ledger first, so a
    failure there leaves the database row open. Only the call that closes the row writes the
    events (INT-7). A tender or tenant erase writes none (E-1); a tenant erase also sets
    ``tenant_registry`` to ``purged`` in the same transaction (LLD 8.4 step 5).
    """
    _step_scope(scope)
    # The argument is advisory: the engine counts again, so a stale or wrong result from the
    # caller cannot close an erase that has not finished. ``verify`` raises ``ValueError`` when
    # no placement was saved, so a ledger row is never closed for an erase that did not start.
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)  # before any count or locked S3 entry
    now = await verify(ctx, tenant_id, scope, target_id)
    if any((*dataclasses.astuple(verified), *dataclasses.astuple(now))):
        raise Hold(HoldReason.UNCLASSIFIED.value)
    q = need_queries(ctx)
    body = await _saved(ctx, tenant_id, scope, target_id)
    cids = [UUID(c["collection_id"]) for c in body["collections"]]
    if scope == "tenant":
        _own_tenant(tenant_id, target_id)
        await require_tenant_erasable(ctx, tenant_id)  # before the locked S3 entry, not after
    await _put_ledger(ctx, tenant_id, scope, target_id, "completed")

    async def work(tx: Tx) -> Published:
        closed, _ = await q.close_ledger(tx, tenant_id, scope, target_id)
        if scope == "tenant":
            marked = await need_sweeps(ctx).mark_tenant_purged(tx, tenant_id)
            if not marked and await ctx.intake.peek_tenant(tx, tenant_id) != "purged":
                raise Hold(HoldReason.UNCLASSIFIED.value)  # rolls the ledger close back
            return Published(closed, 0)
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
