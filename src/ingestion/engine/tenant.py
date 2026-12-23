"""The tenant purge after its soak (LLD 8.4, A6.4): the gate, the quiescence loop, the deletes.

``erase_tenant`` is the ordered whole of §8.4 steps 1 to 5, for a caller that has no Temporal: the
operator's replay and the tests. The Ingestion Workers wrap the same steps as activities. The one
thing the engine cannot do is cancel a workflow (that needs Temporal, workers LLD D-2), so the
caller hands in ``close_work``.
"""

from __future__ import annotations

import json
import time
from collections.abc import Awaitable, Callable, Mapping
from uuid import UUID

from ingestion.application.ports import Tx
from ingestion.domain.reasons import HoldReason
from ingestion.engine.context import EngineContext, need_queries, need_sweeps
from ingestion.engine.erase import (
    SOAK_WAIT,
    delete_caches,
    delete_objects,
    delete_points,
    delete_rows,
    erase_should_proceed,
    ledger_and_publish,
    list_open_work,
    read_placement,
    verify,
)
from ingestion.engine.errors import Hold
from ingestion.engine.models import EraseDecision, OpenWork, TenantErased

CLEAN_PASSES = 2  # LLD 8.4 step 1: repeat until two passes find nothing


async def _placement_covers_rows(ctx: EngineContext, tenant_id: UUID) -> bool:
    """Whether the saved placement already names every collection and generation the rows do.

    ``read_placement`` runs first, before the soak (LLD 8.4), and saves the placement so the
    delete does not depend on R&G's rows. A pass asks R&G again only when the rows name something
    the saved placement does not (a message that passed the registry before it flipped).
    """

    async def look(tx: Tx) -> tuple[str | None, dict[UUID, set[int]]]:
        pairs, gens = await need_sweeps(ctx).tenant_collections(tx)
        for c, _t in pairs:
            gens.setdefault(c, set())
        return await need_queries(ctx).saved_placement(tx, "tenant", tenant_id), gens

    saved, gens = await ctx.runner.run(tenant_id, look)
    if saved is None:
        return False
    have = {
        UUID(c["collection_id"]): {int(g) for g in c["generations"]}
        for c in json.loads(saved)["collections"]
    }
    return all(c in have and g <= have[c] for c, g in gens.items())


async def _status(ctx: EngineContext, tenant_id: UUID) -> str | None:
    return await ctx.runner.run(tenant_id, lambda tx: ctx.intake.peek_tenant(tx, tenant_id))


async def erase_tenant(
    ctx: EngineContext,
    tenant_id: UUID,
    *,
    close_work: Callable[[OpenWork], Awaitable[bool]],
    not_before: int = 0,
    now: int | None = None,
    heartbeat: Callable[[Mapping[str, int]], None] | None = None,
    stop: Callable[[], bool] | None = None,
    trace_id: str = "",
) -> TenantErased | EraseDecision:
    """Erase everything the tenant owns here, after the soak, if IAM and the registry agree.

    Returns an ``EraseDecision`` that is not ``proceed`` when nothing was deleted: ``wait`` until
    ``not_before`` (the soak), ``abandon`` (the registry no longer says `purging`, or
    ``DR_MODE`` is on), or ``refuse(code)`` (IAM did not say the tenant is gone, ID-38). Only a
    ``proceed`` deletes, so a forged or replayed event deletes nothing. Then it repeats, until two
    passes find nothing: list the tenant's open work, have ``close_work`` close it (it cancels
    ingest workflows and waits for open document and tender erases, which it never cancels,
    ID-33; False means not yet, and the call is a ``Hold``), then points, rows, objects, caches,
    and a count of all four. Last it writes the completed S3 ledger entry and sets
    ``tenant_registry`` to ``purged`` with the ledger row.
    """
    at = int(time.time()) if now is None else now
    if at < not_before:
        return EraseDecision("wait", seconds=not_before - at, code=SOAK_WAIT)
    decision = await erase_should_proceed(ctx, tenant_id, "tenant", tenant_id)
    if decision.decision != "proceed":
        return decision
    clean = passes = 0
    totals = {"points": 0, "rows": 0, "objects": 0, "caches": 0}
    while clean < CLEAN_PASSES:
        passes += 1
        if passes > 1 and await _status(ctx, tenant_id) != "purging":
            return EraseDecision("abandon")  # the registry changed under the loop: stop deleting
        work = await list_open_work(ctx, tenant_id, "tenant", tenant_id)
        busy = bool(work.cancel_ids or work.wait_ids)
        if busy and not await close_work(work):
            raise Hold(HoldReason.DEPENDENCY_PAUSED.value)
        if not await _placement_covers_rows(ctx, tenant_id):
            await read_placement(ctx, tenant_id, "tenant", tenant_id)
        p = await delete_points(ctx, tenant_id, "tenant", tenant_id, heartbeat=heartbeat, stop=stop)
        r = await delete_rows(ctx, tenant_id, "tenant", tenant_id, heartbeat=heartbeat, stop=stop)
        o = await delete_objects(
            ctx, tenant_id, "tenant", tenant_id, heartbeat=heartbeat, stop=stop
        )
        c = await delete_caches(ctx, tenant_id, "tenant", tenant_id)
        v = await verify(ctx, tenant_id, "tenant", tenant_id)
        found = (p.points, r.chunk_rows + r.versions, o.objects, c.caches)
        totals["points"] += p.points
        totals["rows"] += r.chunk_rows
        totals["objects"] += o.objects
        totals["caches"] += c.caches
        left = (v.points, v.rows, v.objects, v.caches)
        clean = clean + 1 if not (busy or any(found) or any(left)) else 0
    await ledger_and_publish(ctx, tenant_id, "tenant", tenant_id, v, trace_id)
    return TenantErased(
        passes, totals["points"], totals["rows"], totals["objects"], totals["caches"]
    )
