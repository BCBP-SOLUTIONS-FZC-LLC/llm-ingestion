"""Sweep J8 and the S3 ledger: an entry with no placement (B9) and a tenant entry the registry
disagrees with (B10), on the real stack.

Real: Postgres with row-level security, Qdrant, Valkey, floci (Built only) for the working and the
ledger bucket, R&G's service (C-I1, C-I2) for the placements. R&G's outage is the closed port the
engine tests use for it (`CLOSED_PORT_RG`): a fault we inject, nothing about R&G is proven.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from ingestion.domain.ledger import ledger_id
from ingestion.engine import Hold, Verified, sweep_j8, verify
from ingestion.infrastructure.storage.ledger import S3Ledger
from ingestion.infrastructure.storage.s3 import S3Store
from tests.integration.test_tenant_purge import objects_of, registry, rows_of, seed_tenant
from tests.support_engine import Full, full_ctx, local_doc, save_placement
from tests.support_floci import LEDGER_BUCKET, WORKING_BUCKET
from tests.support_stack import Env, add_ver, events, new_doc, ref_of, store

pytestmark = pytest.mark.integration


@pytest.fixture
async def rig(env: Env, s3: S3Store):  # type: ignore[no-untyped-def]
    f = full_ctx(env, s3)
    yield f
    await f.aclose()


def put_entry(
    s3: S3Store, scope: str, target: uuid.UUID, tenant: uuid.UUID, status: str,
    placement: dict[str, Any] | None = None, *, started: datetime | None = None,
    entry_id: uuid.UUID | None = None,
) -> Any:  # fmt: skip
    return S3Ledger(s3, LEDGER_BUCKET).put(
        entry_id or ledger_id(scope, target),
        {"scope": scope, "target_id": str(target), "tenant_id": str(tenant), "status": status,
         "started_at": (started or datetime.now(UTC) - timedelta(days=5)).isoformat(),
         "placement": placement or {}, "counts": {}},
    )  # fmt: skip


async def newest(f: Full, scope: str, target: uuid.UUID) -> dict[str, Any]:
    lid = str(ledger_id(scope, target))
    return next(e for e in await f.ctx.durable.entries() if e["ledger_id"] == lid)  # type: ignore[union-attr]


async def seeded_version(env: Env, f: Full, s3: S3Store):  # type: ignore[no-untyped-def]
    """An indexed version of a real R&G placement, with an object and a cache key."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 3)
    await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/ir/a.json", b"1")
    await f.valkey.set(f"{d.tenant}:lane:{v}", "A", ex=600)
    return d, v


async def left(f: Full, d: Any, v: uuid.UUID) -> tuple[int, int, int]:
    rows = await f.ctx.runner.run(
        d.tenant,
        lambda tx: f.ctx.queries.erase_rows_left(tx, "document_version", v),  # type: ignore[union-attr]
    )
    return (
        int(rows),
        await f.ctx.index.count_version(ref_of(d), v),
        await f.ctx.objects.count(f"{d.tenant}/ingestion/{v}/"),  # type: ignore[union-attr]
    )


async def test_an_incomplete_entry_with_no_placement_is_replayed_from_a_rebuilt_placement(
    env: Env, rig: Full, s3: S3Store
) -> None:
    d, v = await seeded_version(env, rig, s3)
    await put_entry(s3, "document_version", v, d.tenant, "intent")
    assert await left(rig, d, v) == (3, 3, 1)
    ctx = dataclasses.replace(rig.ctx, resolver=env.rg)
    out = await sweep_j8(ctx, replay=True, tenants={d.tenant})
    assert (out.resumed, out.found_data) == (1, 0)
    assert await left(rig, d, v) == (0, 0, 0)
    assert await verify(ctx, d.tenant, "document_version", v) == Verified(0, 0, 0, 0)
    assert await rig.valkey.keys(f"{d.tenant}:lane:*") == []
    done = await newest(rig, "document_version", v)
    assert done["status"] == "completed"
    assert [c["collection_id"] for c in done["placement"]["collections"]] == [str(d.collection)]


async def test_with_r_and_g_unavailable_the_replay_holds_and_deletes_and_closes_nothing(
    env: Env, rig: Full, s3: S3Store
) -> None:
    d, v = await seeded_version(env, rig, s3)
    await put_entry(s3, "document_version", v, d.tenant, "intent")
    with pytest.raises(Hold) as h:
        await sweep_j8(rig.ctx, replay=True, tenants={d.tenant})  # `full_ctx`: R&G is a closed port
    assert h.value.reason == "rg_unavailable"
    assert await left(rig, d, v) == (3, 3, 1)
    assert (await newest(rig, "document_version", v))["status"] == "intent"
    row = await env.runner.run(
        d.tenant,
        lambda tx: rig.ctx.queries.ledger_entry(tx, "document_version", v),  # type: ignore[union-attr]
    )
    assert row is None or row.status != "completed"


async def test_a_completed_entry_that_lost_its_placement_is_erased_again_and_stays_completed(
    env: Env, rig: Full, s3: S3Store
) -> None:
    """A restore brought the data of a finished erase back; the entry the sweep reads is the
    newest one, and it carries no placement: the rows name the collections."""
    d, v = await seeded_version(env, rig, s3)
    await put_entry(s3, "document_version", v, d.tenant, "completed")
    ctx = dataclasses.replace(rig.ctx, resolver=env.rg)
    check = await sweep_j8(ctx, tenants={d.tenant})
    assert (check.found_data, check.replayed) == (1, 0)
    assert await left(rig, d, v) == (3, 3, 1), "the check alone repairs nothing"
    out = await sweep_j8(ctx, replay=True, tenants={d.tenant})
    assert (out.found_data, out.replayed) == (1, 1)
    assert await left(rig, d, v) == (0, 0, 0)
    done = await newest(rig, "document_version", v)
    assert done["status"] == "completed", "the newest object stays the completed entry"
    assert done["placement"]["collections"][0]["collection_id"] == str(d.collection)
    assert not [e for e in await events(env, v) if e["event_type"] == "DocumentPurged"], (
        "a replay of a completed erase sends no DocumentPurged"
    )
    again = await sweep_j8(ctx, replay=True, tenants={d.tenant})
    assert (again.found_data, again.replayed) == (0, 0)


async def test_a_completed_entry_with_no_placement_and_nothing_left_is_a_no_op(
    env: Env, rig: Full, s3: S3Store
) -> None:
    d = await local_doc(env)
    v = uuid.uuid4()
    await put_entry(s3, "document_version", v, d.tenant, "completed")
    before = len(
        await s3.list_versions(LEDGER_BUCKET, f"ledger/{ledger_id('document_version', v)}/")
    )
    for replay in (False, True):
        out = await sweep_j8(rig.ctx, replay=replay, tenants={d.tenant})  # closed-port R&G: unused
        assert (out.found_data, out.replayed, out.resumed) == (0, 0, 0)
    after = await s3.list_versions(LEDGER_BUCKET, f"ledger/{ledger_id('document_version', v)}/")
    assert len(after) == before, "nothing was written"
    row = await env.runner.run(
        d.tenant,
        lambda tx: rig.ctx.queries.ledger_entry(tx, "document_version", v),  # type: ignore[union-attr]
    )
    assert row is None


async def test_an_entry_that_has_a_placement_is_replayed_from_it_without_asking_r_and_g(
    env: Env, rig: Full, s3: S3Store
) -> None:
    d = await local_doc(env)  # a placement of our own: R&G knows nothing of it
    from tests.support_engine import make_indexed, version

    v = await version(env, d, 1)
    await make_indexed(env, d, v, 2, 1)
    body = {
        "tender_id": str(d.tender),
        "collections": [{"collection_id": str(d.collection), "physical_collection": d.physical,
                         "shard_key": d.shard, "generations": [d.generation]}],
    }  # fmt: skip
    await put_entry(s3, "document_version", v, d.tenant, "intent", body)
    out = await sweep_j8(rig.ctx, replay=True, tenants={d.tenant})  # R&G is a closed port
    assert out.resumed == 1
    assert await left(rig, d, v) == (0, 0, 0)


async def test_a_placement_already_saved_is_never_replaced_by_the_empty_one_of_the_entry(
    env: Env, rig: Full, s3: S3Store
) -> None:
    from tests.support_engine import make_indexed, version

    d = await local_doc(env)
    v = await version(env, d, 1)
    await make_indexed(env, d, v, 2, 1)
    await save_placement(env, d, "document_version", v)  # the row of the database names it
    saved = await rig.ctx.runner.run(
        d.tenant,
        lambda tx: rig.ctx.queries.saved_placement(tx, "document_version", v),  # type: ignore[union-attr]
    )
    await put_entry(s3, "document_version", v, d.tenant, "intent")  # the entry: no placement
    out = await sweep_j8(rig.ctx, replay=True, tenants={d.tenant})  # no R&G call is possible
    assert out.resumed == 1 and await left(rig, d, v) == (0, 0, 0)
    after = await rig.ctx.runner.run(
        d.tenant,
        lambda tx: rig.ctx.queries.saved_placement(tx, "document_version", v),  # type: ignore[union-attr]
    )
    assert json.loads(after)["collections"] == json.loads(saved)["collections"]  # type: ignore[arg-type]


# --- B10: a tenant entry the registry disagrees with ------------------------------------------


async def tenant_entry(env: Env, rig: Full, s3: S3Store, status: str) -> tuple[Any, uuid.UUID]:
    """A seeded tenant whose purge the S3 ledger records, and its collections' placement."""
    a = await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    body = {
        "tender_id": str(a.tenant),
        "collections": [
            {"collection_id": str(x.collection), "physical_collection": x.physical,
             "shard_key": x.shard, "generations": [1], "tender_id": str(x.tender)}
            for x in docs
        ],
        "version_ids": [],
    }  # fmt: skip
    await put_entry(s3, "tenant", a.tenant, a.tenant, status, body)
    return a, a.tenant


async def test_a_reverted_registry_is_counted_and_nothing_is_written_or_erased(
    env: Env, rig: Full, s3: S3Store
) -> None:
    """After a completed purge a restore brought the data back and reverted the registry to
    `active`: the locked entry says the purge was authorised, the registry does not. The sweep
    reports both and writes nothing, in either mode (M1: only a `purging` tenant is erased)."""
    a, t = await tenant_entry(env, rig, s3, "completed")
    await registry(env, t, "active")
    rows, objs = await rows_of(env, t), await objects_of(s3, t)
    assert rows > 0 and objs > 0
    ledger_before = await ledger_rows(env, t)
    for replay in (False, True):
        out = await sweep_j8(rig.ctx, replay=replay, tenants={t})
        assert (out.registry_disagrees, out.found_data, out.replayed) == (1, 1, 0)
        assert (out.resumed, out.skipped_tenant) == (0, 0)
        assert await registry(env, t, "") == "active"
        assert (await rows_of(env, t), await objects_of(s3, t)) == (rows, objs)
    assert await ledger_rows(env, t) == ledger_before, "no ledger row was rebuilt or changed"


async def ledger_rows(env: Env, t: uuid.UUID) -> list[tuple[str, str]]:
    c = await env.db.connect()
    try:
        rows = await c.fetch(
            "SELECT scope::text, status::text FROM ingestion.erasure_ledger WHERE tenant_id = $1", t
        )
    finally:
        await c.close()
    return sorted((r[0], r[1]) for r in rows)


async def test_a_lost_registry_row_is_the_same_disagreement_and_an_incomplete_entry_too(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a, t = await tenant_entry(env, rig, s3, "running")  # no registry row at all
    out = await sweep_j8(rig.ctx, tenants={t})
    assert (out.registry_disagrees, out.found_data, out.resumed, out.malformed) == (
        1,
        0,
        0,
        out.malformed,
    )
    assert await registry(env, t, "") is None and await rows_of(env, t) > 0


async def test_the_worker_role_cannot_write_the_registry_which_is_why_the_sweep_does_not(
    env: Env, rig: Full
) -> None:
    t = uuid.uuid4()
    await registry(env, t, "active")
    for sql in (
        "UPDATE ingestion.tenant_registry SET status = 'purging' WHERE tenant_id = $1",
        "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging')",
    ):
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await rig.ctx.runner.run(t, lambda tx, q=sql: tx.execute(q, t))
    assert await registry(env, t, "") == "active"


async def test_a_forged_or_misplaced_tenant_entry_stays_malformed_and_writes_nothing(
    env: Env, rig: Full, s3: S3Store
) -> None:
    victim = await local_doc(env)
    await seed_tenant(env, rig, s3, victim)
    await registry(env, victim.tenant, "purging")
    rows, objs = await rows_of(env, victim.tenant), await objects_of(s3, victim.tenant)
    base = (await sweep_j8(rig.ctx, tenants={victim.tenant})).malformed
    other = uuid.uuid4()
    # its tenant is the victim's, its target is another uuid: not its own tenant
    await put_entry(s3, "tenant", other, victim.tenant, "completed")
    # its target is its tenant, but it sits under another entry's id
    await put_entry(s3, "tenant", victim.tenant, victim.tenant, "completed", entry_id=uuid.uuid4())
    for replay in (False, True):
        out = await sweep_j8(rig.ctx, replay=replay, tenants={victim.tenant})
        assert out.malformed == base + 2 and out.registry_disagrees == 0
        assert (out.found_data, out.replayed) == (0, 0)
    assert (await rows_of(env, victim.tenant), await objects_of(s3, victim.tenant)) == (rows, objs)
    assert await registry(env, victim.tenant, "") == "purging"


async def test_an_active_tenant_with_no_entry_is_untouched(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a = await local_doc(env)
    await seed_tenant(env, rig, s3, a)
    await registry(env, a.tenant, "active")
    rows, objs = await rows_of(env, a.tenant), await objects_of(s3, a.tenant)
    for replay in (False, True):
        out = await sweep_j8(rig.ctx, replay=replay, tenants={a.tenant})
        assert (out.registry_disagrees, out.found_data, out.replayed, out.resumed) == (0, 0, 0, 0)
    assert (await rows_of(env, a.tenant), await objects_of(s3, a.tenant)) == (rows, objs)
    assert await registry(env, a.tenant, "") == "active"
