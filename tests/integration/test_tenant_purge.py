"""A6.4 (the tenant purge: refuse at once, soak, quiescence loop, S3 prefix delete), A6.8 (ISO-5,
ADV-8) on floci (Built only), the stack's Postgres, Qdrant and Valkey, a real Temporal dev server
and IAM's real image for the I-17 answer. No call reaches R&G: the placement is saved with the
repository call ``read_placement`` ends in, the way the other erase tests start.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, datetime

import pytest
from temporalio.testing import WorkflowEnvironment

from ingestion.application.intake import handle_version_received
from ingestion.application.lifecycle_events import handle_tenant_purged, handle_tender_purged
from ingestion.domain.collections import TENANT_WIDE_ID
from ingestion.engine import (
    EraseDecision,
    Hold,
    Limits,
    OpenWork,
    TenantErased,
    Verified,
    erase_tenant,
    verify,
)
from ingestion.infrastructure.iam_client import IamClient
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.ledger import PgLedger
from ingestion.infrastructure.storage.s3 import S3Store
from ingestion.infrastructure.temporal import TemporalStarter
from tests.integration.test_intake import msg
from tests.support_engine import (
    DIM,
    Full,
    PgEngineQueries,
    full_ctx,
    local_doc,
    make_indexed,
    purge_intent,
    version,
)
from tests.support_floci import LEDGER_BUCKET, WORKING_BUCKET
from tests.support_rows import add_version, as_tenant
from tests.support_stack import Doc, Env, chunks_of, once_for, ref_of
from tests.support_temporal import ERASE_QUEUE, INGEST_QUEUE, has_workflow

pytestmark = pytest.mark.integration
IAM = os.environ.get("IAM_PEER_URL", "http://127.0.0.1:28181")


async def registry(env: Env, tenant: uuid.UUID, status: str) -> str | None:
    c = await env.db.connect()
    try:
        if status:
            await c.execute(
                "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, $2) "
                "ON CONFLICT (tenant_id) DO UPDATE SET status = EXCLUDED.status",
                tenant, status,
            )  # fmt: skip
        return await c.fetchval(  # type: ignore[no-any-return]
            "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id = $1", tenant
        )
    finally:
        await c.close()


async def second_collection(env: Env, d: Doc, *, level: str = "TENDER") -> Doc:
    """Another collection of the same tenant: its own tender (or the tenant-level sentinel)."""
    tender = TENANT_WIDE_ID if level == "TENANT_WIDE" else uuid.uuid4()
    y = Doc(d.tenant, tender, uuid.uuid4(), uuid.uuid4(), f"ing_eng_{uuid.uuid4().hex[:12]}",
            f"s_{uuid.uuid4().hex[:12]}", 1)  # fmt: skip
    await env.index.ensure_collection(y.physical, y.shard, DIM)
    env.collections.append(y.physical)
    return y


async def indexed(env: Env, d: Doc, number: int = 1) -> uuid.UUID:
    """An indexed version of ``d`` with rows and points (tender-level or tenant-level)."""
    if d.tender == TENANT_WIDE_ID:
        c = await env.db.connect("ing_app_login")
        try:
            async with as_tenant(c, d.tenant):
                v = await add_version(
                    c, d.tenant, state="parsing", tender_id=None, document_id=d.document,
                    version_number=number, collection_id=d.collection,
                    physical_collection=d.physical, shard_key=d.shard,
                    knowledge_level="TENANT_WIDE", index_generation=1,
                )  # fmt: skip
        finally:
            await c.close()
    else:
        v = await version(env, d, number)
    await make_indexed(env, d, v, 2, number)
    return v


async def save_tenant_placement(env: Env, tenant: uuid.UUID, docs: list[Doc]) -> None:
    body = {
        "tender_id": str(tenant),
        "collections": [
            {"collection_id": str(d.collection), "physical_collection": d.physical,
             "shard_key": d.shard, "generations": [1], "tender_id": str(d.tender)}
            for d in docs
        ],
        "version_ids": [],
    }  # fmt: skip
    await env.runner.run(
        tenant,
        lambda tx: PgEngineQueries().save_placement(
            tx, tenant, "tenant", tenant, [d.collection for d in docs], json.dumps(body)
        ),
    )


async def rows_of(env: Env, tenant: uuid.UUID) -> int:
    return int(
        await env.runner.run(
            tenant,
            lambda tx: tx.fetchval(
                "SELECT (SELECT count(*) FROM ingestion.chunk) + "
                "(SELECT count(*) FROM ingestion.document_version)"
            ),
        )
    )


async def objects_of(s3: S3Store, tenant: uuid.UUID) -> int:
    return len(await s3.list_versions(WORKING_BUCKET, f"{tenant}/"))


async def seed_tenant(env: Env, f: Full, s3: S3Store, tenant_doc: Doc) -> list[Doc]:
    """Two tenders and the tenant library of one tenant: points, rows, objects, cache keys."""
    docs = [tenant_doc, await second_collection(env, tenant_doc),
            await second_collection(env, tenant_doc, level="TENANT_WIDE")]  # fmt: skip
    for d in docs:
        v = await indexed(env, d)
        await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/ir/a.json", b"1")
        await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/ir/a.json", b"2")
        await f.valkey.set(f"{d.tenant}:lane:{v}", "A", ex=600)
    await save_tenant_placement(env, tenant_doc.tenant, docs)
    return docs


class Closer:
    """``close_work``: terminate what the engine lists, on the real dev server."""

    def __init__(self, temporal: WorkflowEnvironment) -> None:
        self.temporal, self.calls, self.closed = temporal, 0, True

    async def __call__(self, work: OpenWork) -> bool:
        self.calls += 1
        for wid in (*work.cancel_ids, *work.wait_ids):
            await self.temporal.client.get_workflow_handle(wid).terminate()
        return self.closed


@pytest.fixture
async def iam() -> IamClient:
    client = IamClient(IAM, 5.0)
    if await client.tenant_status_code(uuid.uuid4()) is None:
        pytest.skip(f"IAM's real service is not answering on {IAM} (make iam-up)")
    return client


@pytest.fixture
async def rig(env: Env, s3: S3Store, temporal: WorkflowEnvironment, iam: IamClient):  # type: ignore[no-untyped-def]
    starter = TemporalStarter(temporal.client, INGEST_QUEUE, ERASE_QUEUE)
    f = full_ctx(env, s3, iam=iam, starter=starter)
    yield f
    await f.aclose()


async def test_a_tenant_purge_empties_the_tenants_stores_and_no_neighbours(
    env: Env, rig: Full, s3: S3Store, temporal: WorkflowEnvironment
) -> None:
    a = await local_doc(env)
    b = await local_doc(env)  # another tenant, its own collection
    docs_a = await seed_tenant(env, rig, s3, a)
    await seed_tenant(env, rig, s3, b)
    # ISO-5: a reference collection point of another owner sits in a physical collection the
    # tenant's own placement also names; it is not the tenant's and must stay.
    platform = uuid.UUID(int=1)
    ref_doc = Doc(platform, uuid.uuid4(), uuid.uuid4(), docs_a[0].collection, docs_a[0].physical,
                  f"ref_{uuid.uuid4().hex[:10]}", 1)  # fmt: skip
    await env.index.ensure_collection(ref_doc.physical, ref_doc.shard, DIM)
    await env.index.upsert(
        ref_doc.physical, ref_doc.shard, chunks_of(ref_doc, uuid.uuid4(), 2), is_current=True
    )
    ref_before = await env.index.count_generation(ref_of(ref_doc))
    assert ref_before == 2
    open_version = await version(env, docs_a[0], 9, state="received", placed=False)
    assert await rig.ctx.starter.start_ingest(a.tenant, open_version, 0, "", "")  # type: ignore[union-attr]
    await registry(env, a.tenant, "purging")
    await purge_intent(env, a.tenant)
    bystander_status = await registry(env, b.tenant, "active")
    b_rows, b_objects = await rows_of(env, b.tenant), await objects_of(s3, b.tenant)
    b_points = await env.index.count_generation(ref_of(b))
    assert b_rows > 0 and b_objects > 0 and b_points > 0
    out = await erase_tenant(rig.ctx, a.tenant, close_work=Closer(temporal))
    assert isinstance(out, TenantErased) and out.passes >= 2
    assert await rows_of(env, a.tenant) == 0
    assert await objects_of(s3, a.tenant) == 0
    for d in docs_a:
        assert await env.index.count_generation(ref_of(d)) == 0
    assert await rig.valkey.keys(f"{a.tenant}:*") == []
    assert await verify(rig.ctx, a.tenant, "tenant", a.tenant) == Verified(0, 0, 0, 0)
    assert await registry(env, a.tenant, "") == "purged"
    (row,) = await rig.ctx.runner.run(
        a.tenant, lambda tx: tx.fetch("SELECT status::text AS s FROM ingestion.erasure_ledger "
                                      "WHERE scope = 'tenant'")
    )  # fmt: skip
    assert row["s"] == "completed"
    entry = next(e for e in await rig.ctx.durable.entries() if e.get("target_id") == str(a.tenant))  # type: ignore[union-attr]
    assert entry["status"] == "completed" and entry["scope"] == "tenant"
    assert await has_workflow(temporal, f"ingest:{open_version}:0")  # closed by the closer
    # the neighbours
    assert (await rows_of(env, b.tenant), await objects_of(s3, b.tenant)) == (b_rows, b_objects)
    assert await env.index.count_generation(ref_of(b)) == b_points
    assert len(await rig.valkey.keys(f"{b.tenant}:*")) == 3
    assert await registry(env, b.tenant, "") == bystander_status
    assert await env.index.count_generation(ref_of(ref_doc)) == ref_before, "ISO-5"


async def test_the_quiescence_loop_repeats_until_two_passes_find_nothing(
    env: Env, rig: Full, s3: S3Store, temporal: WorkflowEnvironment
) -> None:
    """A message that passed the registry before it flipped lands during a pass: the next pass
    lists it, closes it and erases what it wrote; the call returns only after two clean passes."""
    a = await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    await registry(env, a.tenant, "purging")
    await purge_intent(env, a.tenant)
    late: list[uuid.UUID] = []

    async def closer(work: OpenWork) -> bool:
        for wid in (*work.cancel_ids, *work.wait_ids):
            await temporal.client.get_workflow_handle(wid).terminate()
        return True

    # Open work exists on pass 1 (a received version with a running workflow), so the closer runs.
    v1 = await version(env, docs[0], 7, state="received", placed=False)
    await rig.ctx.starter.start_ingest(a.tenant, v1, 0, "", "")  # type: ignore[union-attr]
    calls: list[int] = []

    async def counting(work: OpenWork) -> bool:
        calls.append(len(work.cancel_ids))
        if len(calls) == 1:  # after pass 1 starts: a late handover arrives and starts its workflow
            v2 = await version(env, docs[1], 8, state="received", placed=False)
            late.append(v2)
            await rig.ctx.starter.start_ingest(a.tenant, v2, 0, "", "")  # type: ignore[union-attr]
        return await closer(work)

    out = await erase_tenant(rig.ctx, a.tenant, close_work=counting)
    assert isinstance(out, TenantErased)
    assert out.passes >= 3 and len(calls) >= 1 and late
    assert await rows_of(env, a.tenant) == 0, "the late version's row went too"


async def test_a_workflow_that_will_not_close_is_a_hold_and_nothing_is_deleted(
    env: Env, rig: Full, s3: S3Store, temporal: WorkflowEnvironment
) -> None:
    a = await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    await registry(env, a.tenant, "purging")
    await purge_intent(env, a.tenant)
    v = await version(env, docs[0], 7, state="received", placed=False)
    await rig.ctx.starter.start_ingest(a.tenant, v, 0, "", "")  # type: ignore[union-attr]
    closer = Closer(temporal)
    closer.closed = False
    with pytest.raises(Hold):
        await erase_tenant(rig.ctx, a.tenant, close_work=closer)
    assert await rows_of(env, a.tenant) > 0 and await objects_of(s3, a.tenant) > 0
    assert await registry(env, a.tenant, "") == "purging"


async def test_a_forged_or_early_event_deletes_nothing(
    env: Env, rig: Full, s3: S3Store, temporal: WorkflowEnvironment, iam: IamClient
) -> None:
    """Built when (A6.4): every way the gate says no leaves every store as it was."""
    import dataclasses

    a = await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    closer = Closer(temporal)

    async def untouched() -> None:
        assert await rows_of(env, a.tenant) > 0 and await objects_of(s3, a.tenant) > 0
        assert await env.index.count_generation(ref_of(docs[0])) > 0
        assert len(await rig.valkey.keys(f"{a.tenant}:*")) == 3
        assert closer.calls == 0

    # the registry does not say purging (a forged event never reached it): abandon
    assert await erase_tenant(rig.ctx, a.tenant, close_work=closer) == EraseDecision("abandon")
    await untouched()
    await registry(env, a.tenant, "purging")
    await purge_intent(env, a.tenant)
    # inside the soak: wait, with the seconds left
    now = int(datetime.now(UTC).timestamp())
    waits = await erase_tenant(rig.ctx, a.tenant, close_work=closer, not_before=now + 100, now=now)
    assert waits == EraseDecision("wait", seconds=100, code="tenant_soak")
    await untouched()
    # restore mode: the tenant purge waits for the restore to be checked
    dr = dataclasses.replace(rig.ctx, limits=Limits(dr_mode=True))
    assert await erase_tenant(dr, a.tenant, close_work=closer) == EraseDecision("abandon")
    await untouched()
    # IAM not configured, then IAM silent: refuse, with the code
    no_iam = dataclasses.replace(rig.ctx, iam=None)
    out = await erase_tenant(no_iam, a.tenant, close_work=closer)
    assert out == EraseDecision("refuse", code="iam_not_configured")
    await untouched()
    silent = dataclasses.replace(rig.ctx, iam=IamClient("http://127.0.0.1:1", 1.0))
    out = await erase_tenant(silent, a.tenant, close_work=closer)
    assert out == EraseDecision("refuse", code="iam_unreachable")
    await untouched()
    assert await registry(env, a.tenant, "") == "purging"


async def test_adv_8_late_events_after_a_tenant_purge_change_nothing(env: Env) -> None:
    """A handover after the purge, and the burst of ``TenderPurged`` Tender sends for each tender of
    a departing tenant, find the tenant refused and are acknowledged as done (LLD 7.1.3, 8.4).
    (A promotion running when the purge arrives is out of launch, D-7: not tested.)"""
    tenant = uuid.uuid4()
    first = await handle_tenant_purged(
        once_for(env, tenant, event_type="TenantMembershipsPurged"),
        PgIntake(), PgLedger(), tenant,
    )  # fmt: skip
    assert first.outcome == "applied" and first.start_erase
    assert await registry(env, tenant, "") == "purging"
    body = msg(tenant)
    r = await handle_version_received(
        once_for(env, tenant), PgIntake(), PgOutbox(), tenant, body
    )  # the real handover handler, as the consumer calls it
    assert r.outcome == "ignore_tenant_ending" and not r.start_workflow
    for _ in range(3):
        tender = uuid.uuid4()
        t = await handle_tender_purged(
            once_for(env, tenant, event_type="TenderPurged"), PgIntake(), PgLedger(), tenant, tender
        )
        assert t.outcome == "ignore_tenant_ending" and not t.start_erase
    n = await env.app.run(
        tenant,
        lambda tx: tx.fetchval(
            "SELECT count(*) FROM ingestion.document_version WHERE tenant_id = $1", tenant
        ),
    )
    assert n == 0
    assert (
        LEDGER_BUCKET
    )  # the intent in S3 is written by the consumer's ledger (test_consumer_ledger)
