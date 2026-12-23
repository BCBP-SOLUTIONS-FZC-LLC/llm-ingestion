"""The sweeps J1 to J6 and J8 (LLD 13.4, A5.8, A8.1), one tenant per call.

Each takes the engine context and the tenant it is bound to (RLS-1: no role bypasses row security,
ID-12); ``list_tenants`` reads ``tenant_registry``, the one table with no row security, and the Job
(``engine.jobs``) loops. A sweep changes state only through the pipeline's own compare-and-set
(``quarantine_version``, the store's ``resume``) and never starts a retry. Under ``DR_MODE`` (ID-24,
LLD 17.8) J1, J2, J3 and J6 refuse to run (``DrModeOn``); J8, the ledger check, is the one that
does. Nothing here logs an id, a tenant or a count by tenant (INT-8): results are counts.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Collection
from datetime import datetime, timedelta
from functools import partial
from typing import Any
from uuid import UUID

from ingestion.application.dr_mode import require_sweep_allowed
from ingestion.application.ports import DeadLetter
from ingestion.application.store import StoreStage
from ingestion.domain.chunks import point_id
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.domain.ledger import ledger_id
from ingestion.domain.reasons import EXEMPT_FROM_LIVENESS, HoldReason
from ingestion.engine.context import EngineContext, need_queries, need_sweeps
from ingestion.engine.control import quarantine_version
from ingestion.engine.erase import (
    delete_caches,
    delete_objects,
    delete_points,
    delete_rows,
    fence_and_hide,
    ledger_and_publish,
    read_placement,
    scope_prefixes,
    verify,
)
from ingestion.engine.errors import Gone, Hold
from ingestion.engine.models import (
    J1Result,
    J2Result,
    J3Result,
    J4Result,
    J5Result,
    J6Report,
    J8Result,
)

NIL_TENANT = UUID(int=0)  # binds nothing real: the registry read needs no tenant
TERMINAL = ("purged", "quarantined")  # states whose content must be gone (J6)
KEPT = ("indexed", "superseded")  # states whose rows and points must be there (J6)
OPEN = ("received", "parsing")  # a store may be in flight: J6 skips them
EXEMPT = frozenset(r.value for r in EXEMPT_FROM_LIVENESS)
ERASE_EVENTS = frozenset({"TenderDocumentPurged", "TenderPurged", "TenantMembershipsPurged"})
REDRIVEN_TYPES = frozenset(
    {"TenderDocumentClassified", "TenderDocumentRoleCorrected", "TenderDocumentDeleted",
     "TenderDocumentRestored", "TenderRestricted"}
)  # fmt: skip


async def list_tenants(ctx: EngineContext) -> list[UUID]:
    """Every tenant not yet purged, from ``tenant_registry`` (LLD 13.4)."""
    return await ctx.runner.run(NIL_TENANT, need_sweeps(ctx).tenants)


# --- J1 ------------------------------------------------------------------------------------


async def sweep_j1(ctx: EngineContext, tenant_id: UUID) -> J1Result:
    """Quarantine versions stuck past a bound, after their workflow has acknowledged a cancel.

    ``workflow.bound_s`` counts active time only (since receipt, minus recorded holds and the hold
    in progress), so a held version is not stuck by it; a hold past ``hold.liveness_bound_s`` is
    quarantined ``hold_timeout``, except the exempt holds (``collection_frozen``, ``admission``,
    ``key_access_denied``), which alert instead (ST-2). Partial data goes first inside
    ``quarantine_version``.
    """
    require_sweep_allowed("J1", ctx.limits.dr_mode)
    if ctx.starter is None:
        raise ValueError("J1 needs EngineContext.starter (it cancels the workflow first)")
    lim = ctx.limits
    rows = await ctx.runner.run(
        tenant_id, lambda tx: need_sweeps(ctx).stuck_versions(tx, lim.workflow_bound_s)
    )
    quarantined = not_cancelled = alerts = 0
    for r in rows:
        held = r.hold_reason is not None
        if held and r.hold_reason in EXEMPT:
            alerts += 1  # waits and alerts; never a quarantine (ST-2, ID-36)
            continue
        if held and r.held_for_s > lim.hold_liveness_bound_s:
            reason, cause = "stage_failure", "hold_timeout"
            stage = "intake" if r.state == "received" else "parse"
        elif r.active_s > lim.workflow_bound_s:
            reason, cause, stage = "parse_timeout", "workflow_timeout", "parse"
        else:
            continue
        if not await ctx.starter.cancel(f"ingest:{r.version_id}:{r.attempt}", lim.cancel_ack_s):
            not_cancelled += 1
            continue
        try:
            await quarantine_version(ctx, tenant_id, r.version_id, reason, stage, cause)
            quarantined += 1
        except Gone:
            continue  # it moved on while we cancelled: not ours to touch
    return J1Result(quarantined, not_cancelled, alerts)


# --- J2 ------------------------------------------------------------------------------------


async def sweep_j2(ctx: EngineContext, tenant_id: UUID, *, limit: int = 500) -> J2Result:
    """Start the workflow of every `received` version past the interval; a start is idempotent.

    The id is ``ingest:{version}:{attempt}`` with the attempt from the request count (ST-4), so a
    version that already has a run (or a finished one) is left alone: ``start_ingest`` answers
    ``False``.
    """
    require_sweep_allowed("J2", ctx.limits.dr_mode)
    if ctx.starter is None:
        raise ValueError("J2 needs EngineContext.starter")
    due = await ctx.runner.run(
        tenant_id,
        lambda tx: need_sweeps(ctx).received_older_than(tx, ctx.limits.j2_min_age_s, limit),
    )
    started = 0
    for version_id, attempt in due:
        if await ctx.starter.start_ingest(tenant_id, version_id, attempt, "", ""):
            started += 1
    return J2Result(len(due), started)


# --- J3 ------------------------------------------------------------------------------------


async def sweep_j3(ctx: EngineContext, *, max_messages: int = 100) -> J3Result:
    """Work the dead-letter queue of ``tender-llm-ingestion-q`` by event type (LLD 13.4).

    A dead letter never changes a version whose row exists and has an open workflow. An erase
    event is never drained: it is counted as a page and stays. A handover without ``DLQReason``
    (the receive count ran out while a dependency was down) is redriven; the row was written
    first, so J2 starts what is missing. A poison handover whose row is `received` with no open
    workflow is quarantined ``dlq_drained``; with no row it stays (nothing to quarantine). A role,
    delete, restore or restricted event is redriven (ST-3 refuses a move that is not legal). A
    message is deleted only after its action committed.
    """
    require_sweep_allowed("J3", ctx.limits.dr_mode)
    if ctx.dead_letters is None or ctx.starter is None:
        raise ValueError("J3 needs EngineContext.dead_letters and .starter")
    redriven = drained = left = pages = 0
    seen = 0
    stay: list[DeadLetter] = []  # released at the end: invisible while this pass reads on
    while seen < max_messages:
        batch = await ctx.dead_letters.receive(10)
        if not batch:
            break
        seen += len(batch)
        for m in batch:
            kind, tenant, version = _read_dead_letter(m.body)
            poison = bool(m.attributes.get("DLQReason"))
            if kind in ERASE_EVENTS:
                pages += 1
                stay.append(m)
            elif kind == "TenderDocumentVersionReceived" and not poison:
                await ctx.dead_letters.redrive(m)
                redriven += 1
            elif kind == "TenderDocumentVersionReceived" and tenant and version:
                if await _drain_poison_handover(ctx, tenant, version):
                    await ctx.dead_letters.delete(m)
                    drained += 1
                else:
                    stay.append(m)
                    left += 1
            elif kind in REDRIVEN_TYPES and not poison:
                await ctx.dead_letters.redrive(m)
                redriven += 1
            else:
                stay.append(m)  # unroutable: a runbook decides
                left += 1
    for m in stay:
        await ctx.dead_letters.release(m)
    return J3Result(redriven, drained, left, pages)


def _read_dead_letter(body: str) -> tuple[str, UUID | None, UUID | None]:
    """The event type, the envelope's tenant and the handover's version id; best effort.

    The type is read first and kept whatever else the body holds: an erase event
    (``TenderPurged``, ``TenantMembershipsPurged``) has no ``document_version_id``, and without
    its type J3 would count it as unroutable instead of paging (LLD 13.4). The version is read
    only when the data names one, and is None when it is missing or not an id.
    """
    try:
        env: Any = json.loads(body)
        kind = str(env.get("type", ""))
        data: Any = env.get("data") or {}
        tenant = UUID(str(env.get("tenant_id")))
    except ValueError, AttributeError, TypeError:
        return "", None, None
    version: UUID | None = None
    if isinstance(data, dict):
        try:
            if "tenant_id" in data and UUID(str(data["tenant_id"])) != tenant:
                return kind, None, None  # a confused message is left, never acted on
            if data.get("document_version_id") is not None:
                version = UUID(str(data["document_version_id"]))
        except ValueError, TypeError:
            version = None
    return kind, tenant, version


async def _drain_poison_handover(ctx: EngineContext, tenant_id: UUID, version_id: UUID) -> bool:
    """Quarantine ``dlq_drained`` when the row is `received` and no workflow is open."""
    assert ctx.starter is not None
    registry = await ctx.runner.run(tenant_id, lambda tx: ctx.intake.peek_tenant(tx, tenant_id))
    if registry != "active":  # a tenant being erased is not written into
        return False
    st = await ctx.runner.run(tenant_id, lambda tx: ctx.holds.state(tx, version_id))
    if st != "received":
        return False  # no row, or a version that has moved on: a dead letter never touches it
    attempt = await ctx.runner.run(
        tenant_id, lambda tx: need_sweeps(ctx).ingest_attempt(tx, version_id)
    )
    if await ctx.starter.is_open(f"ingest:{version_id}:{attempt}"):
        return False
    try:
        await quarantine_version(
            ctx, tenant_id, version_id, "stage_failure", "intake", "dlq_drained"
        )
    except Gone:
        return False
    return True


# --- J4 ------------------------------------------------------------------------------------


async def sweep_j4(ctx: EngineContext, tenant_id: UUID) -> J4Result:
    """Close ``reindex_request`` rows stuck ``running`` past the workflow bound (the half kept).

    The bound is ``workflow.bound_s``: a re-index runs the ingest tail inside that bound, so a
    request older than it has no run behind it. The ``promotion_job`` half waits with promotion.
    """
    bound = timedelta(seconds=ctx.limits.workflow_bound_s)
    n = await ctx.runner.run(tenant_id, lambda tx: need_sweeps(ctx).close_stale_reindex(tx, bound))
    return J4Result(n)


# --- J5 ------------------------------------------------------------------------------------


async def sweep_j5(ctx: EngineContext, tenant_id: UUID) -> J5Result:
    """Finish steps 9 to 11 for `indexed` versions that are unnotified or hidden though not deleted.

    Show (the visibility step), activate a provisioning collection (C-I4) and write the
    ``DocumentIndexed`` event once, each a compare-and-set or a no-op when done. **Not done here:**
    retrying open ``c_i6_intent`` rows: there is no C-I6 client (R&G's consumer replaces it, OQ-43)
    and this sweep does not call R&G for it.
    """
    if ctx.chunks is None or ctx.intents is None:
        raise ValueError("J5 needs EngineContext.chunks and .intents")
    stage = StoreStage(
        ctx.runner, ctx.versions, ctx.chunks, ctx.index, ctx.resolver, ctx.outbox, ctx.intents,
        ctx.roles,
    )  # fmt: skip
    ids = await ctx.runner.run(tenant_id, need_sweeps(ctx).unfinished_indexed)
    done = 0
    for v in ids:
        done += int(await stage.resume(tenant_id, v) is not None)
    return J5Result(len(ids), done)


# --- J6 ------------------------------------------------------------------------------------


async def sweep_j6(ctx: EngineContext, tenant_id: UUID) -> J6Report:
    """Compare Qdrant, rows and S3 for one tenant and report; it repairs nothing (Lead, L12).

    Reads the placements, then Qdrant, then the rows again, so a point written in between is not
    called an orphan. Versions still `received` or `parsing` are skipped (a store may be in
    flight). Reports: points no row names, rows of a kept version (`indexed`, `superseded`) with
    no point, chunk rows with an empty ``tsv``, content still held for a `purged` or
    `quarantined` version, and object prefixes under ``{tenant}/ingestion/`` that no live version
    names.
    """
    require_sweep_allowed("J6", ctx.limits.dr_mode)
    sw = need_sweeps(ctx)
    first = await ctx.runner.run(tenant_id, sw.version_data)
    refs: dict[tuple[UUID, int], CollectionRef] = {}
    for v in first:
        if v.collection_id and v.physical_collection and v.shard_key:
            gens = {c[1] for c in v.chunks}
            if v.index_generation is not None:
                gens.add(v.index_generation)
            for g in gens:
                refs[(v.collection_id, g)] = CollectionRef(
                    tenant_id, v.tender_id or TENANT_WIDE_ID, v.collection_id,
                    v.physical_collection, v.shard_key, g,
                )  # fmt: skip
    in_qdrant = {k: await ctx.index.generation_point_ids(ref) for k, ref in refs.items()}
    rows = await ctx.runner.run(tenant_id, sw.version_data)
    known: dict[tuple[UUID, int], set[str]] = {}
    expected: dict[tuple[UUID, int], set[str]] = {}
    terminal_ids: dict[tuple[UUID, int], set[str]] = {}
    empty_tsv = terminal_rows = 0
    for v in rows:
        if v.collection_id is None:
            continue
        for ordinal, g, no_tsv in v.chunks:
            pid = point_id(v.version_id, ordinal, g)
            known.setdefault((v.collection_id, g), set()).add(pid)
            if v.state in OPEN:
                continue
            if v.state in KEPT:
                expected.setdefault((v.collection_id, g), set()).add(pid)
                empty_tsv += int(no_tsv)
            elif v.state in TERMINAL:
                terminal_rows += 1
                terminal_ids.setdefault((v.collection_id, g), set()).add(pid)
    orphans = missing = terminal_points = 0
    for k, found in in_qdrant.items():
        orphans += len(found - known.get(k, set()))
        missing += len(expected.get(k, set()) - found)
        terminal_points += len(found & terminal_ids.get(k, set()))
    orphan_objects = 0
    if ctx.objects is not None:
        live = {v.version_id for v in rows if v.state != "purged"}
        orphan_objects = len(await ctx.objects.ingestion_version_ids(tenant_id) - live)
    return J6Report(orphans, missing, empty_tsv, terminal_rows + terminal_points, orphan_objects)


# --- J8 ------------------------------------------------------------------------------------


async def sweep_j8(
    ctx: EngineContext,
    *,
    replay: bool = False,
    soak_days: int = 3,
    tenants: Collection[UUID] | None = None,
) -> J8Result:
    """Check the S3 ledger against the stores; after a restore, replay it (LLD 8.6, 17.8).

    Reads the entries from S3, never from the database. For a completed entry that still finds
    data (a restore brought it back) it counts it, and with ``replay`` runs the scope's deletes
    from the entry's own placement, then verifies zero. An incomplete entry is taken up: normally
    through the starter, so the erase gate runs (the S3 entry holds the ledger id and the soak is
    counted from its ``started_at``); with ``replay`` (restore mode, when no start is allowed)
    the steps run directly, except for a tenant erase, which waits for the gate. ``tenants`` limits
    the check to those tenants' entries (an operator's replay of one tenant).
    """
    if ctx.durable is None:
        raise ValueError("J8 needs EngineContext.durable (LEDGER_BUCKET)")
    entries = await ctx.durable.entries()
    found_data = replayed = resumed = skipped = malformed = disagrees = 0
    for e in entries:
        try:
            scope, target, tenant = e["scope"], UUID(e["target_id"]), UUID(e["tenant_id"])
            e["placement"], e["ledger_id"], e["started_at"]  # noqa: B018 - must be there
        except KeyError, ValueError, TypeError:
            malformed += 1
            continue
        if tenants is not None and tenant not in tenants:
            continue
        completed = e.get("status") == "completed"
        if scope not in ("document_version", "tender", "tenant"):
            continue
        if scope == "tenant":
            # Valid only for its own tenant and under its own id (the path of the locked object).
            if target != tenant or e["ledger_id"] != str(ledger_id("tenant", target)):
                malformed += 1  # forged or damaged: nothing is written
                continue
            status = await ctx.runner.run(tenant, partial(ctx.intake.peek_tenant, tenant_id=tenant))
            if status not in ("purging", "purged"):
                # The locked entry says a purge was authorised but the registry does not (a restore
                # reverted it, or lost its row). Only the consumers may write the registry (the
                # worker role has SELECT only, migration 0011), so nothing is written and nothing is
                # erased here (M1): the disagreement is counted, and data a completed entry finds is
                # reported (open-items B14).
                disagrees += 1
                if completed and await _data_left(ctx, tenant, scope, target, e["placement"]):
                    found_data += 1
                continue
        if completed:
            if await _data_left(ctx, tenant, scope, target, e["placement"]):
                found_data += 1
                if replay:
                    await _replay(ctx, tenant, scope, target, e, finish=False)
                    replayed += 1
        elif scope == "tenant" and replay:
            skipped += 1
        elif replay:
            await _replay(ctx, tenant, scope, target, e, finish=True)
            resumed += 1
        elif ctx.starter is not None and not ctx.limits.dr_mode:  # no erase start in restore mode
            started = datetime.fromisoformat(e["started_at"])
            q = need_queries(ctx)
            await ctx.runner.run(  # the gate counts the soak from the database row: rebuild it
                tenant,
                lambda tx: q.restore_intent(tx, tenant, scope, target, started),  # noqa: B023
            )
            soon = int((started + timedelta(days=soak_days)).timestamp())
            await ctx.starter.start_erase(
                tenant, scope, target, UUID(e["ledger_id"]), "", soon if scope == "tenant" else 0
            )
            resumed += 1
    return J8Result(len(entries), found_data, replayed, resumed, skipped, malformed, disagrees)


async def _data_left(
    ctx: EngineContext, tenant: UUID, scope: str, target: UUID, placement: dict[str, Any]
) -> bool:
    """Whether any store still holds data of a completed erase, counted from the entry itself."""
    body = placement or {"tender_id": str(target), "collections": []}
    points = 0
    for c in body.get("collections", []):
        for g in c["generations"]:
            ref = CollectionRef(
                tenant, UUID(c.get("tender_id") or body["tender_id"]), UUID(c["collection_id"]),
                c["physical_collection"], c["shard_key"], int(g),
            )  # fmt: skip
            points += (
                await ctx.index.count_version(ref, target)
                if scope == "document_version"
                else await ctx.index.count_generation(ref)
            )
    rows = await ctx.runner.run(
        tenant, lambda tx: need_queries(ctx).erase_rows_left(tx, scope, target)
    )
    objects = 0
    if ctx.objects is not None:
        for prefix in scope_prefixes(tenant, scope, target, body):
            objects += await ctx.objects.count(prefix)
    return bool(points or rows or objects)


async def _replay(
    ctx: EngineContext, tenant: UUID, scope: str, target: UUID, e: dict[str, Any], *, finish: bool
) -> None:
    """Run the scope's deletes again from the S3 entry's placement, then verify zero.

    The database row of the ledger is rebuilt from the entry first (a restore may have lost it).
    ``finish`` closes the erase the normal way (an incomplete entry); a completed one is only
    re-closed in the database, with no second event: R&G already has ``DocumentPurged``.
    """
    if ctx.objects is None or ctx.caches is None:
        raise ValueError("a replay needs EngineContext.objects and .caches: it never skips a store")
    q = need_queries(ctx)
    body = e["placement"]
    rebuilt = False
    if body and body.get("collections"):
        cids = [UUID(c["collection_id"]) for c in body["collections"]]
        await ctx.runner.run(
            tenant,
            lambda tx: q.save_placement(tx, tenant, scope, target, cids, json.dumps(body)),
        )
    else:
        # An entry with no placement means the erase stopped before ``read_placement`` wrote it, so
        # no delete step has run and the rows a restore brings back still name the collections.
        # Rebuild the placement the way the normal path does (R&G unavailable is a ``Hold`` that
        # reaches the caller); a non-empty placement already saved is never replaced by a smaller
        # one.
        saved = await ctx.runner.run(tenant, lambda tx: q.saved_placement(tx, scope, target))
        if saved is None or not json.loads(saved).get("collections"):
            await read_placement(ctx, tenant, scope, target)
            rebuilt = True
        if not finish and ctx.durable is not None and rebuilt:
            # read_placement wrote a `running` object: the newest one must stay the completed entry
            now = await ctx.runner.run(tenant, lambda tx: q.saved_placement(tx, scope, target))
            kept = {k: v for k, v in e.items() if k != "ledger_id"}
            await ctx.durable.put(
                UUID(e["ledger_id"]), {**kept, "placement": json.loads(now) if now else {}}
            )
    if scope == "document_version":
        await fence_and_hide(ctx, tenant, target)
    await delete_points(ctx, tenant, scope, target)
    await delete_rows(ctx, tenant, scope, target)
    await delete_objects(ctx, tenant, scope, target)
    await delete_caches(ctx, tenant, scope, target)
    v = await verify(ctx, tenant, scope, target)
    if finish:
        await ledger_and_publish(ctx, tenant, scope, target, v)
    else:
        if any(dataclasses.astuple(v)):
            raise Hold(HoldReason.UNCLASSIFIED.value)
        await ctx.runner.run(tenant, lambda tx: q.close_ledger(tx, tenant, scope, target))
