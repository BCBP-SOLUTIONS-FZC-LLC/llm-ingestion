"""A tenant erase touches only a tenant that is being purged, and only after its soak (LLD 8.4).

M1: ``read_placement`` for a tenant that is not `purging` reads, saves and writes nothing (no
ledger row, no locked S3 entry, R&G not asked). L2: the engine counts the soak itself from the
ledger intent (``Limits.tenant_purge_soak_s``); a caller's ``not_before`` of zero does not skip it.
Real Postgres, Qdrant and Valkey, floci (Built only) for the S3 ledger and working bucket. R&G is
a closed port: a call that reached it would fail the test as a ``Hold``.
"""

from __future__ import annotations

import dataclasses
import uuid

import pytest

from ingestion.engine import (
    EraseDecision,
    Hold,
    Limits,
    OpenWork,
    delete_caches,
    delete_objects,
    delete_points,
    delete_rows,
    erase_should_proceed,
    erase_tenant,
    read_placement,
)
from ingestion.infrastructure.iam_client import IamClient
from ingestion.infrastructure.storage.s3 import S3Store
from tests.integration.test_engine_erase import registry
from tests.integration.test_tenant_purge import indexed, rows_of, save_tenant_placement
from tests.support_engine import full_ctx, local_doc, purge_intent
from tests.support_floci import WORKING_BUCKET
from tests.support_stack import Env, ref_of

pytestmark = pytest.mark.integration
SILENT_IAM = (
    "http://127.0.0.1:1"  # a closed port: a call that reaches IAM answers `iam_unreachable`
)


async def ledger_rows(env: Env, tenant: uuid.UUID) -> int:
    return int(
        await env.runner.run(
            tenant, lambda tx: tx.fetchval("SELECT count(*) FROM ingestion.erasure_ledger")
        )
    )


async def entries_of(f, tenant: uuid.UUID) -> list[dict]:  # type: ignore[no-untyped-def,type-arg]
    return [e for e in await f.ctx.durable.entries() if e.get("tenant_id") == str(tenant)]


async def no_work(_: OpenWork) -> bool:
    raise AssertionError("nothing may be listed or closed for a tenant that is not purging")


@pytest.mark.parametrize("status", ["", "active", "purged"])
async def test_read_placement_of_a_tenant_that_is_not_purging_writes_nothing(
    env: Env, s3: S3Store, status: str
) -> None:
    f = full_ctx(env, s3)
    try:
        d = await local_doc(env)
        await indexed(env, d)  # the tenant has collections and rows: R&G would be asked if it ran
        if status:
            await registry(env, d.tenant, status)
        got = await read_placement(f.ctx, d.tenant, "tenant", d.tenant)
        assert (got.collections, got.generations, got.from_saved) == (0, 0, 0)
        assert await ledger_rows(env, d.tenant) == 0
        assert await entries_of(f, d.tenant) == [], "no locked S3 ledger entry either"
        assert await rows_of(env, d.tenant) > 0
    finally:
        await f.aclose()


async def test_read_placement_of_a_purging_tenant_runs_and_a_foreign_target_is_refused(
    env: Env, s3: S3Store
) -> None:
    f = full_ctx(env, s3)
    try:
        d = await local_doc(env)
        await indexed(env, d)
        await purge_intent(env, d.tenant)
        with pytest.raises(ValueError):
            await read_placement(f.ctx, d.tenant, "tenant", uuid.uuid4())
        with pytest.raises(Hold):  # past the guard: it asked R&G, which is a closed port here
            await read_placement(f.ctx, d.tenant, "tenant", d.tenant)
        await registry(env, d.tenant, "active")
        assert (await read_placement(f.ctx, d.tenant, "tenant", d.tenant)).collections == 0
    finally:
        await f.aclose()


async def test_the_engine_counts_the_soak_itself(env: Env, s3: S3Store) -> None:
    silent = IamClient(SILENT_IAM, 1.0)
    f = full_ctx(env, s3, iam=silent)
    try:
        t = uuid.uuid4()
        await purge_intent(env, t, age_s=60)  # flipped a minute ago: three days to go
        got = await erase_should_proceed(f.ctx, t, "tenant", t)
        assert got.decision == "wait" and got.code == "tenant_soak"
        assert 3 * 86_400 - 120 <= (got.seconds or 0) <= 3 * 86_400
        short = dataclasses.replace(f.ctx, limits=Limits(tenant_purge_soak_s=100))
        got = await erase_should_proceed(short, t, "tenant", t)
        assert got.decision == "wait" and 1 <= (got.seconds or 0) <= 40
        await purge_intent(env, t, age_s=100)  # exactly the soak: IAM is asked, not another wait
        assert await erase_should_proceed(short, t, "tenant", t) == EraseDecision(
            "refuse", code="iam_unreachable"
        )
    finally:
        await silent.aclose()
        await f.aclose()


async def test_a_tenant_with_no_ledger_intent_is_abandoned(env: Env, s3: S3Store) -> None:
    f = full_ctx(env, s3, iam=IamClient(SILENT_IAM, 1.0))
    try:
        t = uuid.uuid4()
        await registry(env, t, "purging")  # a flip with no intent: not a purge this service began
        assert await erase_should_proceed(f.ctx, t, "tenant", t) == EraseDecision("abandon")
    finally:
        await f.aclose()


async def test_a_not_before_of_zero_does_not_skip_the_soak(env: Env, s3: S3Store) -> None:
    f = full_ctx(env, s3, iam=IamClient(SILENT_IAM, 1.0))
    try:
        d = await local_doc(env)
        await indexed(env, d)
        await save_tenant_placement(env, d.tenant, [d])
        await purge_intent(env, d.tenant, age_s=3600)
        out = await erase_tenant(f.ctx, d.tenant, close_work=no_work, not_before=0)
        assert isinstance(out, EraseDecision) and out.decision == "wait"
        assert 3 * 86_400 - 3700 <= (out.seconds or 0) <= 3 * 86_400 - 3500
        assert await rows_of(env, d.tenant) > 0
        assert await env.index.count_generation(ref_of(d)) > 0
    finally:
        await f.aclose()


async def test_the_tenant_delete_steps_refuse_a_tenant_that_is_not_being_purged(
    env: Env, s3: S3Store
) -> None:
    f = full_ctx(env, s3)
    try:
        d = await local_doc(env)
        await indexed(env, d)
        await save_tenant_placement(env, d.tenant, [d])
        await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{uuid.uuid4()}/ir/a.json", b"1")
        for status in ("", "active"):
            if status:
                await registry(env, d.tenant, status)
            for step in (delete_points, delete_rows, delete_objects, delete_caches):
                with pytest.raises(ValueError):
                    await step(f.ctx, d.tenant, "tenant", d.tenant)
            with pytest.raises(ValueError):
                await delete_points(f.ctx, d.tenant, "tenant", uuid.uuid4())
        assert await rows_of(env, d.tenant) > 0
        assert await env.index.count_generation(ref_of(d)) > 0
        assert len(await s3.list_versions(WORKING_BUCKET, f"{d.tenant}/")) == 1
    finally:
        await f.aclose()


async def test_the_deadline_is_the_consumers_not_before_to_the_second(
    env: Env, s3: S3Store
) -> None:
    """The consumer passes ``int((started_at + soak).timestamp())``: a workflow that wakes at that
    instant must meet IAM's answer and not a second, soak ``wait`` that IAM's ``200`` rule would
    count against it."""
    from datetime import timedelta

    silent = IamClient(SILENT_IAM, 1.0)
    f = full_ctx(env, s3, iam=silent)
    try:
        t = uuid.uuid4()
        await purge_intent(env, t, age_s=0)
        entry = await env.runner.run(t, lambda tx: f.ctx.queries.ledger_entry(tx, "tenant", t))  # type: ignore[union-attr]
        not_before = int((entry.started_at + timedelta(days=3)).timestamp())  # type: ignore[union-attr]
        short = dataclasses.replace(f.ctx, limits=Limits(tenant_purge_soak_s=3 * 86_400))
        import time

        got = await erase_should_proceed(short, t, "tenant", t)
        assert got.code == "tenant_soak" and got.decision == "wait"
        assert abs((got.seconds or 0) - (not_before - time.time())) <= 2
        await purge_intent(
            env, t, age_s=3 * 86_400 + 0.9
        )  # a fraction past: the whole second rules
        assert (await erase_should_proceed(short, t, "tenant", t)).decision == "refuse"
    finally:
        await silent.aclose()
        await f.aclose()


async def test_the_completed_s3_entry_is_not_written_for_a_tenant_that_is_not_purging(
    env: Env, s3: S3Store
) -> None:
    from ingestion.engine import Verified, ledger_and_publish

    f = full_ctx(env, s3)
    try:
        d = await local_doc(env)
        await save_tenant_placement(env, d.tenant, [d])  # saved while it was purging, say
        await registry(env, d.tenant, "active")
        before = await entries_of(f, d.tenant)
        with pytest.raises(ValueError):
            await ledger_and_publish(f.ctx, d.tenant, "tenant", d.tenant, Verified(0, 0, 0, 0))
        assert await entries_of(f, d.tenant) == before, "no locked 'completed' entry was written"
    finally:
        await f.aclose()
