"""Control-queue engine functions EA-1 to EA-4 and the ``Gone`` outcome of EA-6 (LLD 9.2)."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.admission import admit_version as _admit
from ingestion.application.embed import EmbedBlocked
from ingestion.application.ports import Tx
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.domain.collections import Hold as DomainHold
from ingestion.domain.collections import Quarantine as DomainQuarantine
from ingestion.domain.embedding import EmbedHold as DomainEmbedHold
from ingestion.domain.lifecycle import PLACEMENT_EVENT, State
from ingestion.domain.reasons import REGISTRY, HoldReason, classify, hold
from ingestion.domain.versions import Placement, PlacementValues, VersionRow
from ingestion.engine.context import EngineContext
from ingestion.engine.errors import Gone, Hold, Quarantine
from ingestion.engine.models import (
    Admitted,
    CollectionPlacement,
    HoldRecorded,
    HoldReleased,
    Quarantined,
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
    """Resolve the tender's collection (C-I1) and store it once with ``DocumentReceived`` (P-1).

    A repeat returns the stored placement and writes nothing (no second call, no second event).
    R&G's answer maps as LLD 7.2 says: ``Hold`` and ``Quarantine`` are raised for the workflow.
    """

    async def head(tx: Tx) -> tuple[VersionRow, bool | None]:
        row = await _live(ctx, tx, tenant_id, version_id)
        return row, await ctx.versions.tender_restricted(tx, version_id)

    row, restricted = await ctx.runner.run(tenant_id, head)
    if row.collection_id is not None:
        return _stored(row, False)
    # A tenant-level version asks C-I1 with the TENANT_WIDE sentinel; R&G ignores `restricted`.
    out = await ctx.resolver.resolve(tenant_id, row.tender_id or TENANT_WIDE_ID, restricted)
    if isinstance(out, DomainHold):
        raise Hold(out.reason.value)
    if isinstance(out, DomainQuarantine):
        raise Quarantine(out.reason.value, "intake", out.cause)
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
