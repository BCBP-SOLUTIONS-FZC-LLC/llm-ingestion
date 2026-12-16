"""A2.6: engine control functions EA-1 to EA-4 and EA-6 on real Postgres and Qdrant, as the worker
role. Each is idempotent; ``Gone`` is raised for purged, superseded and tenant-ending versions."""

from __future__ import annotations

import json
import os
import uuid

import pytest

from ingestion.engine import (
    EngineContext,
    Gone,
    Hold,
    Quarantine,
    admit_version,
    quarantine_version,
    record_hold,
    release_hold,
    resolve_collection,
    version_state,
)
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.erase import PgVersionErase
from ingestion.infrastructure.postgres.holds import PgHolds
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.rg_client import RgClient
from tests.integration.test_store_faults import Crash, Faulty, points, run, stage_with
from tests.support_rows import add_version, as_tenant
from tests.support_stack import (
    Env,
    add_ver,
    events,
    found_in_search,
    new_doc,
    set_rg_status,
    state_of,
    store,
)

pytestmark = pytest.mark.integration
RG_BASE = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")


async def row_count(env: Env, d, v) -> int:  # type: ignore[no-untyped-def]
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return int(
                await c.fetchval(
                    "SELECT count(*) FROM ingestion.chunk WHERE document_version_id=$1", v
                )
            )
    finally:
        await c.close()


def ctx(env: Env) -> EngineContext:
    return EngineContext(
        env.runner,
        PgVersions(),
        PgHolds(),
        PgIntake(),
        PgVersionErase(),
        env.index,
        PgOutbox(),
        RgClient(RG_BASE, 5.0),
    )


async def test_version_state_reports_what_a_workflow_needs(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    s = await version_state(ctx(env), d.tenant, v)
    assert (s.state, s.tombstone, s.hold_reason, s.role_version, s.has_collection) == (
        "parsing", None, None, 1, True,
    )  # fmt: skip
    with pytest.raises(Gone):
        await version_state(ctx(env), d.tenant, uuid.uuid4())


async def test_record_and_release_hold_are_idempotent_and_keep_the_first_reason(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    c = ctx(env)
    a = await record_hold(c, d.tenant, v, "collection_frozen")
    b = await record_hold(c, d.tenant, v, "key_service_unavailable")
    assert (a.set, a.alert, b.set) == (True, False, False), "the first reason and time stay"
    assert (await version_state(c, d.tenant, v)).hold_reason == a.hold_reason
    assert (await release_hold(c, d.tenant, v)).released is True
    assert (await release_hold(c, d.tenant, v)).released is False
    assert (await version_state(c, d.tenant, v)).hold_reason is None
    odd = await record_hold(c, d.tenant, v, "no_such_reason")
    assert (odd.hold_reason, odd.alert) == ("unclassified", True), "outside the closed list alerts"


async def test_quarantine_removes_partial_data_then_writes_row_and_event_once(env: Env) -> None:
    d = await new_doc(env)
    keep = await add_ver(env, d, 1)
    await store(env, d, keep, 2)  # an indexed version that must stay untouched
    v = await add_ver(env, d, 2)
    with pytest.raises(Crash):  # rows and points are written, then the verify dies
        await run(stage_with(env, index=Faulty(env.index, "count_version")), env, d, v)
    assert await points(env, d, v) == 3 and await row_count(env, d, v) == 3

    r = await quarantine_version(ctx(env), d.tenant, v, "embed_failure", "embed", "retry_exhausted")
    assert (r.reason, r.klass, r.already, r.failure_count) == (
        "embed_failure",
        "platform",
        False,
        1,
    )
    assert await state_of(env, d, v) == "quarantined"
    assert await points(env, d, v) == 0 and await row_count(env, d, v) == 0, "partial data is gone"
    again = await quarantine_version(
        ctx(env), d.tenant, v, "embed_failure", "embed", "retry_exhausted"
    )
    assert again.already and again.failure_count == 1, "a repeat writes nothing"
    q = [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]
    assert len(q) == 1  # schema-checked by events()
    body = json.loads(q[0]["payload"]) if isinstance(q[0]["payload"], str) else q[0]["payload"]
    assert body["data"]["reason"] == "embed_failure" and body["data"]["failure_count"] == 1
    assert await found_in_search(env, d) == {f"{keep}:0", f"{keep}:1"}


async def test_quarantine_of_an_indexed_version_changes_nothing(env: Env) -> None:
    """A late quarantine (a time bound firing just after the store committed) must not delete
    the vectors of a version that is `indexed`: the move to `quarantined` is illegal for it, so
    the call ends as `Gone` before any Qdrant call and the document stays searchable."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    assert await state_of(env, d, v) == "indexed"
    assert await points(env, d, v) == 2 and await row_count(env, d, v) == 2

    with pytest.raises(Gone):
        await quarantine_version(ctx(env), d.tenant, v, "embed_failure", "embed", "retry_exhausted")

    assert await state_of(env, d, v) == "indexed"
    assert await points(env, d, v) == 2, "the vectors are still there"
    assert await row_count(env, d, v) == 2
    assert not [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]


async def test_gone_for_purged_superseded_and_tenant_ending_versions(env: Env) -> None:
    d = await new_doc(env)
    c = ctx(env)
    old, new = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, old, 1)
    await store(env, d, new, 1, number=2)  # v2 indexes and supersedes v1
    assert await state_of(env, d, old) == "superseded"
    for fn in (record_hold,):
        with pytest.raises(Gone):
            await fn(c, d.tenant, old, "collection_frozen")
    with pytest.raises(Gone):
        await release_hold(c, d.tenant, old)
    with pytest.raises(Gone):
        await admit_version(c, d.tenant, old)
    with pytest.raises(Gone):
        await quarantine_version(c, d.tenant, old, "embed_failure", "embed", "retry_exhausted")
    conn = await env.db.connect()
    try:
        await conn.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging')",
            d.tenant,
        )
    finally:
        await conn.close()
    with pytest.raises(Gone):
        await record_hold(c, d.tenant, new, "collection_frozen")


async def test_admit_version_through_the_engine_holds_over_the_cap(env: Env) -> None:
    d = await new_doc(env)
    vs = [await add_ver(env, d, n, "received") for n in range(1, 5)]
    got = [await admit_version(ctx(env), d.tenant, v) for v in vs]
    assert [g.admitted for g in got] == [True, True, True, False]
    assert (await version_state(ctx(env), d.tenant, vs[3])).hold_reason == "admission"


async def test_a_deleted_version_is_not_gone_the_work_goes_on_hidden(env: Env) -> None:
    """EA-6 covers purged, superseded and tenant-ending only; a delete only hides (LLD 6.5)."""
    from tests.support_stack import tombstone

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await tombstone(env, d, v, "deleted")
    c = ctx(env)
    assert (await version_state(c, d.tenant, v)).tombstone == "deleted"
    assert (await record_hold(c, d.tenant, v, "collection_frozen")).set is True
    assert (await release_hold(c, d.tenant, v)).released is True
    r = await quarantine_version(c, d.tenant, v, "embed_failure", "embed", "retry_exhausted")
    assert r.already is False and await state_of(env, d, v) == "quarantined"
    p = await add_ver(env, d, 2)
    await tombstone(env, d, p, "purged")
    with pytest.raises(Gone):
        await record_hold(c, d.tenant, p, "collection_frozen")


async def fresh(env: Env, d, tender: uuid.UUID | None | bool = True, **over):  # type: ignore[no-untyped-def]
    """A `received` version with no placement yet (what intake leaves, LLD 7.1)."""
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return await add_version(
                c, d.tenant, state="received", document_id=d.document,
                tender_id=d.tender if tender is True else None, **over,
            )  # fmt: skip
    finally:
        await c.close()


async def test_resolve_collection_stores_the_placement_once_with_one_document_received(
    env: Env,
) -> None:
    """P-1 against R&G's real C-I1; a repeat makes no second call and no second event."""
    d = await new_doc(env)
    v = await fresh(env, d)
    out = await resolve_collection(ctx(env), d.tenant, v)
    assert (out.collection_id, out.physical_collection, out.shard_key) == (
        d.collection, d.physical, d.shard,
    )  # fmt: skip
    assert out.index_generation == d.generation and out.stored_now is True
    again = await resolve_collection(ctx(env), d.tenant, v)
    assert again.stored_now is False and again.collection_id == out.collection_id
    got = [e for e in await events(env, v) if e["event_type"] == "DocumentReceived"]
    assert len(got) == 1  # `events` validates the envelope against the AsyncAPI schema
    assert (await version_state(ctx(env), d.tenant, v)).has_collection is True


async def test_resolve_collection_maps_every_r_and_g_refusal_as_the_lld_says(env: Env) -> None:
    d = await new_doc(env)
    frozen = await fresh(env, d)
    await set_rg_status(d.tenant, d.collection, "frozen")
    with pytest.raises(Hold) as h:
        await resolve_collection(ctx(env), d.tenant, frozen)
    assert h.value.reason == "collection_frozen"
    await set_rg_status(d.tenant, d.collection, "purging")
    with pytest.raises(Quarantine) as q:
        await resolve_collection(ctx(env), d.tenant, frozen)
    assert (q.value.reason, q.value.stage) == ("collection_purging", "intake")
    assert await state_of(env, d, frozen) == "received", "the workflow quarantines, not this call"
    assert [e for e in await events(env, frozen) if e["event_type"] == "DocumentReceived"] == []


async def test_a_tenant_level_version_resolves_to_the_tenant_collection_and_a_purged_one_is_gone(
    env: Env,
) -> None:
    """R&G D1: C-I1 with the TENANT_WIDE sentinel gives an active tenant collection, no hold."""
    d = await new_doc(env)
    t = await fresh(env, d, tender=False)
    out = await resolve_collection(ctx(env), d.tenant, t)
    assert (out.stored_now, out.index_generation) == (True, 1)
    assert out.physical_collection.startswith("t_"), "R&G names a tenant collection t_<tenant>"
    row = await version_state(ctx(env), d.tenant, t)
    assert row.has_collection is True
    assert out.collection_id != d.collection, "the tenant collection is not the tender's"
    other = await fresh(env, d, tender=False, version_number=2)  # the same collection
    assert (await resolve_collection(ctx(env), d.tenant, other)).collection_id == out.collection_id
    got = [e for e in await events(env, t) if e["event_type"] == "DocumentReceived"]
    assert len(got) == 1  # schema-checked by `events`
    data = (
        got[0]["payload"]["data"]
        if isinstance(got[0]["payload"], dict)
        else json.loads(got[0]["payload"])["data"]
    )  # type: ignore[index]
    assert "tender_id" not in data, "a tenant-level event carries no tender id"
    gone = await fresh(env, d)
    from tests.support_stack import tombstone

    await tombstone(env, d, gone, "purged")
    with pytest.raises(Gone):
        await resolve_collection(ctx(env), d.tenant, gone)


async def test_a_410_from_r_and_g_ends_as_collection_purging_class_platform(env: Env) -> None:
    """INT-10: `resolve_collection` raises, the workflow hands the same values to
    `quarantine_version`, and the row and the event say `collection_purging` (class platform)."""
    d = await new_doc(env)
    v = await fresh(env, d)
    await set_rg_status(d.tenant, d.collection, "purging")
    with pytest.raises(Quarantine) as q:
        await resolve_collection(ctx(env), d.tenant, v)
    r = await quarantine_version(
        ctx(env), d.tenant, v, q.value.reason, q.value.stage, q.value.cause
    )
    assert (r.reason, r.klass, r.stage, r.cause) == (
        "collection_purging",
        "platform",
        "intake",
        None,
    )
    assert await state_of(env, d, v) == "quarantined"
    got = [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]
    assert len(got) == 1
    again = await quarantine_version(ctx(env), d.tenant, v, q.value.reason, q.value.stage, None)
    assert again.already is True


async def test_a_model_name_mismatch_on_the_real_gateway_ends_as_embed_failure_in_the_row(
    env: Env,
) -> None:
    """A4.2: the stopped embed maps to the engine's `Quarantine`, `quarantine_version` writes it,
    and the row and the event say `embed_failure`/`model_version_mismatch` (stage `embed`)."""
    from ingestion.application.embed import EmbedBlocked
    from ingestion.domain.embedding import Embedded
    from ingestion.engine.control import embed_blocked_error
    from ingestion.infrastructure.gateway_client import GatewayClient
    from tests.realmodel.test_gateway_embed import TEXTS, run

    real = GatewayClient("http://127.0.0.1:1975", "/v1/embeddings", 60)

    class OtherModel:
        async def embed(self, *a, **k):  # type: ignore[no-untyped-def]
            out = await real.embed(*a, **k)
            assert isinstance(out, Embedded)
            return Embedded(out.vectors, "some-other-model")

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    try:
        with pytest.raises(EmbedBlocked) as b:
            await run(OtherModel(), TEXTS[:1], batch=1)
    finally:
        await real.aclose()
    err = embed_blocked_error(b.value)
    assert isinstance(err, Quarantine)
    r = await quarantine_version(ctx(env), d.tenant, v, err.reason, err.stage, err.cause)
    assert (r.reason, r.klass, r.stage, r.cause) == (
        "embed_failure", "platform", "embed", "model_version_mismatch",
    )  # fmt: skip
    assert await state_of(env, d, v) == "quarantined"
    got = [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]
    assert len(got) == 1 and json.loads(str(got[0]["payload"]))["data"]["reason"] == "embed_failure"


def test_a_stopped_embed_maps_a_hold_to_the_engine_hold_with_its_reason() -> None:
    from ingestion.application.embed import EmbedBlocked
    from ingestion.domain.embedding import EmbedHold
    from ingestion.domain.reasons import HoldReason
    from ingestion.engine.control import embed_blocked_error

    for reason in (
        HoldReason.GATEWAY_QUOTA,
        HoldReason.RESIDENCY_CAPACITY,
        HoldReason.RETRIES_EXHAUSTED,
    ):
        err = embed_blocked_error(EmbedBlocked(EmbedHold(reason)))
        assert isinstance(err, Hold) and err.reason == reason.value
