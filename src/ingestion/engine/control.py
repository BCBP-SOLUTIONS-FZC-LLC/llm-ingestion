"""Control-queue engine functions: EA-1 to EA-4, EA-7 (second half), ``prepare_reindex``, ``Gone``.

``Gone`` is the outcome of EA-6 (LLD 9.2).
"""

from __future__ import annotations

from typing import NoReturn
from uuid import UUID

from ingestion.application.admission import admit_version as _admit
from ingestion.application.embed import EmbedBlocked
from ingestion.application.ports import Tx
from ingestion.domain.chunks import point_id
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.domain.collections import Hold as DomainHold
from ingestion.domain.collections import Quarantine as DomainQuarantine
from ingestion.domain.embedding import EmbedHold as DomainEmbedHold
from ingestion.domain.intake_checks import check_object_key
from ingestion.domain.lifecycle import PLACEMENT_EVENT, State
from ingestion.domain.reasons import REGISTRY, HoldReason, classify, hold
from ingestion.domain.versions import Placement, PlacementValues, VersionRow
from ingestion.engine.context import EngineContext, need_queries
from ingestion.engine.errors import Gone, Hold, Quarantine
from ingestion.engine.models import (
    Admitted,
    CollectionPlacement,
    HoldRecorded,
    HoldReleased,
    Quarantined,
    ReindexPlan,
    Superseded,
    VersionState,
)

_ENDED = (State.PURGED, State.SUPERSEDED)
_OPEN = (State.RECEIVED, State.PARSING)  # the states with a legal move to quarantined (S-03, S-05)
_CLASS = {"D": "document", "C": "contract", "P": "platform"}


async def _live(ctx: EngineContext, tx: Tx, tenant_id: UUID, version_id: UUID) -> VersionRow:
    """The row, or ``Gone`` (EA-6): purged, superseded, or its tenant is being erased."""
    if await ctx.intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
        raise Gone("tenant")
    row = await ctx.versions.get(tx, version_id, lock="FOR UPDATE")
    if row is None or row.state in _ENDED or row.tombstone == "purged":
        raise Gone("version")  # a delete only hides (LLD 6.5): the work goes on
    return row


async def version_state(ctx: EngineContext, tenant_id: UUID, version_id: UUID) -> VersionState:
    """EA-3: the state, tombstone, hold, role number and whether a collection is set."""

    async def work(tx: Tx) -> VersionState:
        row = await ctx.versions.get(tx, version_id)
        if row is None:
            raise Gone("version")
        return VersionState(
            version_id, row.state.value, row.tombstone, await ctx.holds.hold_reason(tx, version_id),
            row.role_version, row.collection_id is not None,
        )  # fmt: skip

    return await ctx.runner.run(tenant_id, work)


def embed_blocked_error(blocked: EmbedBlocked) -> Hold | Quarantine:
    """Map a stopped embed (LLD 7.6, EM-6) to the engine error the workflow already handles.

    A hold keeps its reason; a quarantine carries stage ``embed`` and its cause (LLD 22.2).
    """
    out = blocked.outcome
    if isinstance(out, DomainEmbedHold):
        return Hold(out.reason.value)
    return Quarantine(out.reason.value, "embed", out.cause)


async def resolve_collection(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, trace_id: str = ""
) -> CollectionPlacement:
    """Intake check 1, then R&G's C-I1; store the placement once with ``DocumentReceived`` (P-1).

    Check 1 (the ``object_key`` prefix test, EA-11, ID-40) is a pure string test and runs before
    any R&G call: C-I1 creates a collection row on a first call. A repeat returns the stored
    placement and writes nothing (no second call, no second event). R&G's answer maps as LLD 7.2
    says. ``Hold`` is raised for the workflow. ``Quarantine`` is raised after the quarantine is
    written (S-03, the row and the event), so a later ``quarantine_version`` call is a no-op.
    """

    async def head(tx: Tx) -> tuple[VersionRow, bool | None, str | None]:
        row = await _live(ctx, tx, tenant_id, version_id)
        return (
            row,
            await ctx.versions.tender_restricted(tx, version_id),
            await ctx.versions.object_key(tx, version_id),
        )

    row, restricted, object_key = await ctx.runner.run(tenant_id, head)
    if row.collection_id is not None:
        return _stored(row, False)
    if (bad := check_object_key(tenant_id, object_key or "").failure) is not None:
        await _refuse(ctx, tenant_id, version_id, bad.reason.value, bad.stage, bad.cause, trace_id)
    # A tenant-level version asks C-I1 with the TENANT_WIDE sentinel; R&G ignores `restricted`.
    out = await ctx.resolver.resolve(tenant_id, row.tender_id or TENANT_WIDE_ID, restricted)
    if isinstance(out, DomainHold):
        raise Hold(out.reason.value)
    if isinstance(out, DomainQuarantine):
        await _refuse(ctx, tenant_id, version_id, out.reason.value, "intake", out.cause, trace_id)
    assert not isinstance(out, DomainQuarantine)
    p = out.placement

    async def store(tx: Tx) -> CollectionPlacement:
        cur = await _live(ctx, tx, tenant_id, version_id)
        outcome = await ctx.versions.store_placement(
            tx, version_id,
            PlacementValues(
                p.collection_id, p.physical_collection, p.shard_key, p.knowledge_level,
                p.active_index_generation, p.embedding_profile,
            ),
        )  # fmt: skip
        if outcome is Placement.CONFLICT:  # another writer stored a different one: start again
            raise Hold(HoldReason.UNCLASSIFIED.value)
        if outcome is Placement.STORED:
            ids = {
                "tenant_id": str(tenant_id),
                **({"tender_id": str(cur.tender_id)} if cur.tender_id else {}),
                "document_id": str(cur.document_id),
                "document_version_id": str(version_id),
                "version_number": cur.version_number,
                "collection_id": str(p.collection_id),
            }
            await ctx.outbox.publish(tx, PLACEMENT_EVENT, tenant_id, version_id, ids, trace_id)
        return CollectionPlacement(
            p.collection_id,
            p.physical_collection,
            p.shard_key,
            p.active_index_generation,
            outcome is Placement.STORED,
        )

    return await ctx.runner.run(tenant_id, store)


async def _refuse(
    ctx: EngineContext,
    tenant_id: UUID,
    version_id: UUID,
    reason: str,
    stage: str,
    cause: str | None,
    trace_id: str,
) -> NoReturn:
    """Write the quarantine (S-03), then raise it: the workflow has nothing left to clean up."""
    q = await quarantine_version(
        ctx, tenant_id, version_id, reason, stage, cause, trace_id=trace_id
    )
    raise Quarantine(q.reason, q.stage, q.cause)


def _stored(row: VersionRow, stored_now: bool) -> CollectionPlacement:
    if (
        row.collection_id is None
        or not row.physical_collection
        or not row.shard_key
        or row.index_generation is None
    ):
        raise ValueError("a stored placement is incomplete: a defect, not a state to continue from")
    return CollectionPlacement(
        row.collection_id, row.physical_collection, row.shard_key, row.index_generation, stored_now
    )


async def admit_version(ctx: EngineContext, tenant_id: UUID, version_id: UUID) -> Admitted:
    """EA-4: admitted, or wait with an admission hold recorded (ID-23)."""

    async def check(tx: Tx) -> None:
        await _live(ctx, tx, tenant_id, version_id)

    await ctx.runner.run(tenant_id, check)
    a = await _admit(ctx.runner, ctx.holds, tenant_id, version_id)
    return Admitted(a.admitted, a.wait_s)


async def record_hold(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, reason: str
) -> HoldRecorded:
    """EA-2: set ``hold_reason`` and ``held_since`` if unset. A code outside the list alerts."""
    recorded = hold(reason)

    async def work(tx: Tx) -> bool:
        await _live(ctx, tx, tenant_id, version_id)
        return await ctx.holds.record_hold(tx, version_id, recorded.value)

    was_set = await ctx.runner.run(tenant_id, work)
    return HoldRecorded(recorded.value, was_set, recorded is HoldReason.UNCLASSIFIED)


async def release_hold(ctx: EngineContext, tenant_id: UUID, version_id: UUID) -> HoldReleased:
    """EA-2: clear the hold and add its time to ``hold_seconds``."""

    async def work(tx: Tx) -> bool:
        await _live(ctx, tx, tenant_id, version_id)
        return await ctx.holds.release_hold(tx, version_id)

    return HoldReleased(await ctx.runner.run(tenant_id, work))


async def quarantine_version(
    ctx: EngineContext,
    tenant_id: UUID,
    version_id: UUID,
    reason: str,
    stage: str,
    cause: str | None = None,
    klass: str | None = None,
    trace_id: str = "",
) -> Quarantined:
    """EA-1: partial data out, then S-03 or S-05, the ``quarantine`` row and the event, in one go.

    Idempotent: a version already `quarantined` returns the last row's facts and writes nothing.
    """
    c = classify(reason, stage, cause)
    letters = REGISTRY[c.reason].classes
    chosen = klass or (_CLASS[next(iter(letters))] if len(letters) == 1 else "platform")

    async def write(tx: Tx) -> Quarantined:
        # One transaction, one row lock: the state is read, the points are deleted and the state
        # moves under the same ``FOR UPDATE``. A store that commits ``indexed`` meanwhile waits for
        # this lock, then finds the version quarantined and stops at its fence.
        locked = await _live(ctx, tx, tenant_id, version_id)
        if locked.state is State.QUARANTINED:
            last = await ctx.intake.last_quarantine(tx, version_id)
            assert last is not None, "a quarantined version has a quarantine row"
            return Quarantined(last[0], last[1], last[2], last[3], last[4], True)
        if locked.state not in _OPEN:
            raise Gone("version")  # `indexed`: no legal move to quarantined, and its points stay
        await _remove_points(ctx, tx, tenant_id, locked)  # Qdrant first; a failure rolls this back
        await ctx.erase.delete_chunks(tx, version_id)
        await ctx.versions.move(tx, version_id, locked.state, State.QUARANTINED)
        n = await ctx.intake.insert_quarantine(
            tx, tenant_id, version_id, c.reason.value, chosen, c.stage, c.cause
        )
        ids = {
            "tenant_id": str(tenant_id),
            **({"tender_id": str(locked.tender_id)} if locked.tender_id else {}),
            "document_id": str(locked.document_id),
            "document_version_id": str(version_id),
        }
        await ctx.outbox.publish(
            tx, "DocumentQuarantined", tenant_id, version_id,
            {**ids, "reason": c.reason.value, "stage": c.stage, "failure_count": n}, trace_id,
        )  # fmt: skip
        return Quarantined(c.reason.value, chosen, c.stage, c.cause, n, False)

    result = await ctx.runner.run(tenant_id, write)
    if not result.already:  # after the commit: a rolled-back attempt is never counted
        ctx.observer.quarantined(result.reason, result.klass)
    return result


async def _remove_points(ctx: EngineContext, tx: Tx, tenant_id: UUID, row: VersionRow) -> None:
    """Delete the version's points at every generation its rows or placement name."""
    if row.collection_id is None or row.physical_collection is None:
        return  # no placement yet: nothing was written
    assert row.shard_key is not None
    _, gens = await ctx.erase.scope(tx, row.document_version_id)
    wanted = gens.get(row.collection_id, set())
    if row.index_generation is not None:
        wanted = {*wanted, row.index_generation}
    for g in sorted(wanted):
        ref = CollectionRef(
            tenant_id,
            row.tender_id or TENANT_WIDE_ID,
            row.collection_id,
            row.physical_collection,
            row.shard_key,
            g,
        )
        await ctx.index.delete_version(ref, row.document_version_id)


async def supersede_after_cancel(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, trace_id: str = ""
) -> Superseded:
    """EA-7: a lower version whose workflow was cancelled and acknowledged: S-07 with no data.

    Removes its partial points (by point id, recomputed from its chunk rows: WK-10) and rows,
    moves it to ``superseded`` and writes ``DocumentSuperseded`` in one transaction. Refused
    (``Hold``) unless a higher version of the same document is `indexed` (LLD 6.4: a predecessor
    that never reached `indexed` is cancelled and marked `superseded`). An `indexed` version is
    the visibility step's, not this call's (``Gone``). A repeat writes nothing.
    """

    async def work(tx: Tx) -> Superseded:
        if await ctx.intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
            raise Gone("tenant")
        row = await ctx.versions.get(tx, version_id, lock="FOR UPDATE")
        if row is None or row.state is State.PURGED or row.tombstone == "purged":
            raise Gone("version")
        if row.state is State.SUPERSEDED:
            return Superseded(0, 0, True)
        if row.state is State.INDEXED:
            raise Gone(
                "version"
            )  # a searchable version keeps its data; the visibility step moves it
        await ctx.versions.lock_document(tx, tenant_id, row.tender_id, row.document_id)
        higher = [
            s
            for s in await ctx.versions.siblings(tx, row.tender_id, row.document_id)
            if s.version_number > row.version_number
            and s.state is State.INDEXED
            and s.tombstone not in ("deleted", "purged")
        ]
        if not higher:
            raise Hold(HoldReason.UNCLASSIFIED.value)  # nothing supersedes it: a defect upstream
        successor = max(higher, key=lambda s: s.version_number)
        points = await _remove_points_by_id(ctx, tx, row)
        rows = await ctx.erase.delete_chunks(tx, version_id)
        await ctx.versions.move(tx, version_id, row.state, State.SUPERSEDED)
        await ctx.outbox.publish(
            tx, "DocumentSuperseded", tenant_id, version_id,
            {
                "tenant_id": str(tenant_id),
                **({"tender_id": str(row.tender_id)} if row.tender_id else {}),
                "document_id": str(row.document_id),
                "document_version_id": str(version_id),
                "successor_version_id": str(successor.document_version_id),
            },
            trace_id,
        )  # fmt: skip
        return Superseded(points, rows, False)

    return await ctx.runner.run(tenant_id, work)


async def _remove_points_by_id(ctx: EngineContext, tx: Tx, row: VersionRow) -> int:
    """Delete the version's points by id, as many as its chunk rows name (WK-10)."""
    if row.collection_id is None or row.physical_collection is None or row.shard_key is None:
        return 0  # no placement yet: nothing was written
    by_ref: dict[tuple[UUID, int], list[str]] = {}
    for cid, gen, ordinal in await need_queries(ctx).chunk_points(tx, row.document_version_id):
        by_ref.setdefault((cid, gen), []).append(point_id(row.document_version_id, ordinal, gen))
    total = 0
    for (cid, gen), ids in sorted(by_ref.items(), key=lambda kv: (str(kv[0][0]), kv[0][1])):
        ref = CollectionRef(
            row.tenant_id, row.tender_id or TENANT_WIDE_ID, cid, row.physical_collection,
            row.shard_key, gen,
        )  # fmt: skip
        await ctx.index.delete_ids(ref, ids)
        total += len(ids)
    return total


async def prepare_reindex(
    ctx: EngineContext, tenant_id: UUID, version_id: UUID, request_id: UUID
) -> ReindexPlan:
    """S-06: clear a retry of a quarantined version (LLD 6.2, 10.1); the request turns ``running``.

    Refused as ``Gone`` (and the request marked ``failed``, so I-1 can be asked again) when the
    version is not `quarantined` or `parsing`, its tombstone is `deleted`, or a higher
    non-purged version is `indexed` (S-06). A repeat after the move is a no-op.
    """

    async def work(tx: Tx) -> tuple[ReindexPlan | None, str]:
        row = await _live(ctx, tx, tenant_id, version_id)
        q = need_queries(ctx)
        attempt = await q.start_reindex(tx, version_id, request_id)
        if attempt is None:
            return None, "request"
        refusal = ""
        if row.state is State.PARSING:
            return ReindexPlan(True, attempt, False), ""
        if row.state is not State.QUARANTINED:
            refusal = "version"
        elif row.tombstone == "deleted":
            refusal = "deleted"
        elif any(
            s.version_number > row.version_number
            and s.state is State.INDEXED
            and s.tombstone != "purged"
            for s in await ctx.versions.siblings(tx, row.tender_id, row.document_id)
        ):
            refusal = "superseded"
        if refusal:
            await q.close_reindex(tx, request_id, "failed")
            return None, refusal
        await ctx.versions.move(tx, version_id, State.QUARANTINED, State.PARSING)
        return ReindexPlan(True, attempt, True), ""

    plan, refusal = await ctx.runner.run(tenant_id, work)
    if plan is None:
        raise Gone(refusal)
    return plan
