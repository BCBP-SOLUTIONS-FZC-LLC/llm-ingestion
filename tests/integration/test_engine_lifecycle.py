"""Engine functions of the version's life that need no R&G: intake check 1 in `resolve_collection`
(EA-11), `supersede_after_cancel` (EA-7), `prepare_reindex`. Real Postgres with row security and
real Qdrant, as the worker role. R&G's client is a closed port, so nothing here can reach R&G."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest

from ingestion.engine import (
    EngineContext,
    Gone,
    Hold,
    Quarantine,
    resolve_collection,
)
from ingestion.engine.control import prepare_reindex, supersede_after_cancel
from tests.integration.test_engine_control import row_count
from tests.integration.test_store_faults import points
from tests.support_engine import (
    engine_ctx,
    local_doc,
    make_indexed,
    version,
    write_partial,
)
from tests.support_stack import Env, events, state_of, tombstone

pytestmark = pytest.mark.integration


@pytest.fixture
async def ectx(env: Env) -> AsyncIterator[EngineContext]:
    ctx, rg = engine_ctx(env)
    yield ctx
    await rg.aclose()


async def test_check_1_refuses_a_foreign_key_before_any_r_and_g_call_and_writes_the_quarantine(
    env: Env, ectx: EngineContext
) -> None:
    """EA-11: the key is outside the tenant's prefix. The quarantine is written, then raised; the
    R&G client is a closed port, so a call to R&G would have ended as a Hold instead."""
    d = await local_doc(env)
    v = await version(env, d, 1, "received", placed=False, object_key=f"tenants/{uuid.uuid4()}/o")
    with pytest.raises(Quarantine) as q:
        await resolve_collection(ectx, d.tenant, v)
    assert (q.value.reason, q.value.stage, q.value.cause) == (
        "input_contract_violation", "intake", "tenant_mismatch",
    )  # fmt: skip
    assert await state_of(env, d, v) == "quarantined"
    with pytest.raises(Quarantine):  # a repeat raises again and writes no second row or event
        await resolve_collection(ectx, d.tenant, v)
    got = [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]
    assert len(got) == 1
    assert [e for e in await events(env, v) if e["event_type"] == "DocumentReceived"] == []


@pytest.mark.parametrize(
    "key", ["no/prefix", "tenants/{t}/../x", "tenants/{t}//x", "tenants/{t}/%2e%2e/x", ""]
)
async def test_check_1_refuses_each_odd_key(env: Env, ectx: EngineContext, key: str) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1, "received", placed=False, object_key=key.format(t=d.tenant))
    with pytest.raises(Quarantine) as q:
        await resolve_collection(ectx, d.tenant, v)
    assert q.value.cause == "tenant_mismatch"


async def test_a_good_key_passes_check_1_and_goes_on_to_r_and_g(
    env: Env, ectx: EngineContext
) -> None:
    """The closed port answers as an unreachable R&G: a hold, so check 1 let the version through."""
    d = await local_doc(env)
    v = await version(env, d, 1, "received", placed=False)
    with pytest.raises(Hold):
        await resolve_collection(ectx, d.tenant, v)
    assert await state_of(env, d, v) == "received"


async def test_supersede_after_cancel_removes_partial_data_by_id_and_writes_s07_once(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    low = await version(env, d, 1)
    await write_partial(env, d, low, 3)
    high = await version(env, d, 2)
    await make_indexed(env, d, high, 2, 2)
    assert await points(env, d, low) == 3 and await row_count(env, d, low) == 3

    r = await supersede_after_cancel(ectx, d.tenant, low)
    assert (r.points_removed, r.rows_removed, r.already) == (3, 3, False)
    assert await state_of(env, d, low) == "superseded"
    assert await points(env, d, low) == 0 and await row_count(env, d, low) == 0
    assert await points(env, d, high) == 2, "the successor's data is untouched"
    got = [e for e in await events(env, low) if e["event_type"] == "DocumentSuperseded"]
    assert len(got) == 1  # schema-checked by `events`

    again = await supersede_after_cancel(ectx, d.tenant, low)
    assert again.already is True
    assert len([e for e in await events(env, low) if e["event_type"] == "DocumentSuperseded"]) == 1


async def test_supersede_after_cancel_refuses_without_a_higher_indexed_version_and_for_indexed(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    alone = await version(env, d, 1)
    with pytest.raises(Hold):
        await supersede_after_cancel(ectx, d.tenant, alone)
    assert await state_of(env, d, alone) == "parsing"
    top = await version(env, d, 2)
    await make_indexed(env, d, top, 1, 2)
    with pytest.raises(Gone):
        await supersede_after_cancel(ectx, d.tenant, top)
    assert await points(env, d, top) == 1
    with pytest.raises(Gone):
        await supersede_after_cancel(ectx, d.tenant, uuid.uuid4())


async def test_supersede_after_cancel_works_from_received_and_quarantined(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    a = await version(env, d, 1, "received", placed=False)
    b = await version(env, d, 2, "quarantined")
    top = await version(env, d, 3)
    await make_indexed(env, d, top, 1, 3)
    for v in (a, b):
        r = await supersede_after_cancel(ectx, d.tenant, v)
        assert (r.points_removed, r.already) == (0, False)
        assert await state_of(env, d, v) == "superseded"


async def test_a_chunkless_superseded_version_never_revives(env: Env, ectx: EngineContext) -> None:
    """LLD 6.4: a predecessor that never reached `indexed` can never be revived. Delete the
    successor and run the visibility step: the old version must not become `indexed` with no data."""
    from ingestion.application import visibility
    from ingestion.infrastructure.outbox import PgOutbox
    from ingestion.infrastructure.postgres.chunks import PgChunks
    from ingestion.infrastructure.postgres.intents import PgIntents
    from ingestion.infrastructure.postgres.versions import PgVersions

    d = await local_doc(env)
    low = await version(env, d, 1)
    top = await version(env, d, 2)
    await make_indexed(env, d, top, 1, 2)
    await supersede_after_cancel(ectx, d.tenant, low)
    await tombstone(env, d, top, "deleted")
    await visibility.run(
        env.runner, PgVersions(), PgChunks(), env.index, d.tenant, d.tender, d.document,
        outbox=PgOutbox(), intents=PgIntents(),
    )  # fmt: skip
    assert await state_of(env, d, low) == "superseded", "no data: it must stay superseded"


async def request(env: Env, d, v: uuid.UUID, status: str = "pending") -> uuid.UUID:  # type: ignore[no-untyped-def]
    from tests.support_rows import as_tenant

    rid = uuid.uuid4()
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            await c.execute(
                "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id,"
                " reason, requested_by, status) VALUES ($1, $2, $3, 'manual_retry', 'tender', "
                "$4::ingestion.reindex_status)", rid, d.tenant, v, status,
            )  # fmt: skip
    finally:
        await c.close()
    return rid


async def request_status(env: Env, d, rid: uuid.UUID) -> str:  # type: ignore[no-untyped-def]
    from tests.support_rows import as_tenant

    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return str(
                await c.fetchval(
                    "SELECT status::text FROM ingestion.reindex_request WHERE request_id = $1", rid
                )
            )
    finally:
        await c.close()


async def test_prepare_reindex_moves_s06_once_and_numbers_the_attempt(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1, "quarantined")
    rid = await request(env, d, v)
    plan = await prepare_reindex(ectx, d.tenant, v, rid)
    assert (plan.keep_ir, plan.attempt, plan.moved) == (True, 1, True)
    assert await state_of(env, d, v) == "parsing" and await request_status(env, d, rid) == "running"
    again = await prepare_reindex(ectx, d.tenant, v, rid)
    assert (again.attempt, again.moved) == (1, False), "a repeat moves nothing"


async def test_prepare_reindex_refuses_a_deleted_a_superseded_and_an_unknown_request(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    deleted = await version(env, d, 1, "quarantined")
    await tombstone(env, d, deleted, "deleted")
    rid = await request(env, d, deleted)
    with pytest.raises(Gone):
        await prepare_reindex(ectx, d.tenant, deleted, rid)
    assert await state_of(env, d, deleted) == "quarantined"
    assert await request_status(env, d, rid) == "failed", "I-1 can be asked again"

    low = await version(env, d, 2, "quarantined")
    top = await version(env, d, 3)
    await make_indexed(env, d, top, 1, 3)
    rid2 = await request(env, d, low)
    with pytest.raises(Gone):
        await prepare_reindex(ectx, d.tenant, low, rid2)
    assert await state_of(env, d, low) == "quarantined"

    with pytest.raises(Gone):
        await prepare_reindex(ectx, d.tenant, top, uuid.uuid4())  # no such request
    indexed_rid = await request(env, d, top)
    with pytest.raises(Gone):
        await prepare_reindex(ectx, d.tenant, top, indexed_rid)  # indexed is never re-run (ST-3)
    assert await state_of(env, d, top) == "indexed"


async def test_functions_that_need_the_queries_port_refuse_a_context_without_it(
    env: Env, ectx: EngineContext
) -> None:
    import dataclasses

    from ingestion.engine import list_open_work

    bare = dataclasses.replace(ectx, queries=None)
    d = await local_doc(env)
    v = await version(env, d, 1, "quarantined")
    with pytest.raises(ValueError):
        await prepare_reindex(bare, d.tenant, v, uuid.uuid4())
    with pytest.raises(ValueError):
        await list_open_work(bare, d.tenant, "tender", d.tender)


async def test_a_tenant_that_is_being_erased_ends_the_control_calls_as_gone(
    env: Env, ectx: EngineContext
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1, "quarantined")
    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging')",
            d.tenant,
        )
    finally:
        await c.close()
    with pytest.raises(Gone):
        await supersede_after_cancel(ectx, d.tenant, v)
    with pytest.raises(Gone):
        await prepare_reindex(ectx, d.tenant, v, uuid.uuid4())
