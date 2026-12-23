"""The erase steps on the real stack, where IAM's answer or a store's failure is SCRIPTED.

Our logic only, proves nothing about IAM or about S3: IAM's real image only ever answers `404
TENANT_NOT_FOUND` for a tenant it never had, so the other answers of I-17 (`200`, `403`, `5xx`) are
scripted through the client's own `transport=` (the same client class, the same headers), and the
working bucket and the S3 ledger are wrapped to raise the errors our S3 client maps to. The tenant
purge itself, the stores it empties and the registry it flips are real: Postgres with row-level
security, Qdrant, Valkey, floci (Built only) and R&G's service for the tender scope's C-I2. These
tests need no IAM image and no Gateway, so both CI jobs run them.
"""

from __future__ import annotations

import dataclasses
import json
import time
import uuid
from typing import Any

import httpx
import pytest

from ingestion.application.source import ObjectFailure, ObjectGone, ObjectUnavailable
from ingestion.engine import (
    EraseDecision,
    Hold,
    Interrupted,
    Limits,
    OpenWork,
    TenantErased,
    Verified,
    delete_caches,
    delete_objects,
    delete_points,
    delete_rows,
    erase_should_proceed,
    erase_tenant,
    ledger_and_publish,
    read_placement,
    verify,
)
from ingestion.engine import erase as erase_mod
from ingestion.infrastructure.iam_client import IamClient
from ingestion.infrastructure.storage.s3 import S3Store
from tests.integration.test_tenant_purge import objects_of, registry, rows_of, seed_tenant
from tests.support_engine import Full, PgEngineQueries, full_ctx, local_doc, purge_intent, version
from tests.support_floci import WORKING_BUCKET
from tests.support_stack import Env, add_ver, new_doc, ref_of, store

pytestmark = pytest.mark.integration
GONE = {"errorCode": "TENANT_NOT_FOUND"}


def scripted_iam(*answers: tuple[int, Any]) -> tuple[IamClient, list[httpx.Request]]:
    """An IamClient whose I-17 answers come from ``answers`` in turn (the last one repeats)."""
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        status, body = answers[min(len(seen), len(answers)) - 1]
        return httpx.Response(status, json=body)

    return IamClient("http://iam.invalid", 1.0, transport=httpx.MockTransport(handler)), seen


async def no_work(_: OpenWork) -> bool:
    raise AssertionError("no open work was listed: nothing to close")


async def purging(env: Env, tenant: uuid.UUID, age_s: float = 4 * 86_400) -> None:
    await purge_intent(env, tenant, age_s=age_s)


@pytest.fixture
async def rig(env: Env, s3: S3Store):  # type: ignore[no-untyped-def]
    f = full_ctx(env, s3)
    yield f
    await f.aclose()


def with_iam(f: Full, *answers: tuple[int, Any]) -> tuple[Any, list[httpx.Request]]:
    iam, seen = scripted_iam(*answers)
    return dataclasses.replace(f.ctx, iam=iam), seen


async def test_a_tenant_purge_runs_to_the_end_when_iam_says_the_tenant_is_gone(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a, b = await local_doc(env), await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    await seed_tenant(env, rig, s3, b)
    open_version = await version(env, docs[0], 9, state="received", placed=False)
    await purging(env, a.tenant)
    await registry(env, a.tenant, "purging")
    b_rows, b_objects = await rows_of(env, b.tenant), await objects_of(s3, b.tenant)
    ctx, seen = with_iam(rig, (404, GONE))
    closed: list[OpenWork] = []
    beats: list[dict[str, int]] = []

    async def close(work: OpenWork) -> bool:
        closed.append(work)  # nothing to terminate here: the version has no workflow
        return True

    out = await erase_tenant(
        ctx, a.tenant, close_work=close, heartbeat=lambda c: beats.append(dict(c))
    )
    assert (
        isinstance(out, TenantErased)
        and out.passes >= 3
        and out.chunk_rows > 0
        and out.points > 0
        and out.objects > 0
        and out.caches > 0
    )
    assert len(seen) == 1 and seen[0].headers["x-tenant-id"] == str(a.tenant)
    assert closed and closed[0].cancel_ids == (f"ingest:{open_version}:0",)
    assert await rows_of(env, a.tenant) == 0 and await objects_of(s3, a.tenant) == 0
    for d in docs:
        assert await env.index.count_generation(ref_of(d)) == 0
    assert await rig.valkey.keys(f"{a.tenant}:*") == []
    assert await registry(env, a.tenant, "") == "purged"
    assert any("chunk_rows" in c for c in beats) and any("prefixes_done" in c for c in beats)
    assert (await rows_of(env, b.tenant), await objects_of(s3, b.tenant)) == (b_rows, b_objects)
    # a replay of the steps after the purge is a no-op that the registry allows (`purged`)
    again = await delete_objects(ctx, a.tenant, "tenant", a.tenant)
    assert again.objects == 0
    assert await erase_should_proceed(ctx, a.tenant, "tenant", a.tenant) == EraseDecision("abandon")


async def test_a_workflow_that_will_not_close_is_a_hold_with_nothing_deleted(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a = await local_doc(env)
    docs = await seed_tenant(env, rig, s3, a)
    await version(env, docs[0], 9, state="received", placed=False)
    await purging(env, a.tenant)
    await registry(env, a.tenant, "purging")
    ctx, _ = with_iam(rig, (404, GONE))

    async def not_yet(_: OpenWork) -> bool:
        return False

    with pytest.raises(Hold) as h:
        await erase_tenant(ctx, a.tenant, close_work=not_yet)
    assert h.value.reason == "dependency_paused"
    assert await rows_of(env, a.tenant) > 0 and await objects_of(s3, a.tenant) > 0
    assert await registry(env, a.tenant, "") == "purging"


async def test_a_stop_asked_during_the_purge_interrupts_before_the_first_delete(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a = await local_doc(env)
    await seed_tenant(env, rig, s3, a)
    await purging(env, a.tenant)
    await registry(env, a.tenant, "purging")
    ctx, _ = with_iam(rig, (404, GONE))
    with pytest.raises(Interrupted):
        await erase_tenant(ctx, a.tenant, close_work=no_work, stop=lambda: True)
    assert await rows_of(env, a.tenant) > 0 and await objects_of(s3, a.tenant) > 0


@pytest.mark.parametrize(
    ("answers", "decision", "asked"),
    [
        (((200, {}),), EraseDecision("wait", seconds=3600), 1),
        (((403, {}),), EraseDecision("refuse", code="iam_denied"), 1),
        (((401, {}),), EraseDecision("refuse", code="iam_denied"), 1),
        (((409, {}),), EraseDecision("refuse", code="iam_error"), 1),
        (((500, {}),), EraseDecision("refuse", code="iam_error"), 3),
        (((404, {"errorCode": "ROUTE_NOT_FOUND"}),), EraseDecision("refuse", code="iam_error"), 3),
        (((503, {}), (500, {}), (404, GONE)), EraseDecision("proceed"), 3),
        (((503, {}), (404, GONE)), EraseDecision("proceed"), 2),
    ],
)
async def test_what_iam_answers_decides_whether_a_purge_proceeds(
    env: Env, rig: Full, monkeypatch: pytest.MonkeyPatch,
    answers: tuple[tuple[int, Any], ...], decision: EraseDecision, asked: int,
) -> None:  # fmt: skip
    monkeypatch.setattr(erase_mod, "_IAM_BACKOFF_S", (0.0, 0.0))
    t = uuid.uuid4()
    await purging(env, t)
    await registry(env, t, "purging")
    ctx, seen = with_iam(rig, *answers)
    got = await erase_should_proceed(ctx, t, "tenant", t)
    if decision.decision == "wait":
        assert (got.decision, got.code) == ("wait", None) and got.seconds
    else:
        assert got == decision
    assert len(seen) == asked, "an answer is never retried; silence and 5xx are, three times"
    assert await registry(env, t, "") == "purging", "the gate changes nothing itself"


async def test_a_soak_that_has_not_run_out_and_restore_mode_stop_every_delete_step(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a = await local_doc(env)
    await seed_tenant(env, rig, s3, a)
    await registry(env, a.tenant, "purging")
    await purging(env, a.tenant, age_s=10)  # a purge that began ten seconds ago
    ctx, seen = with_iam(rig, (404, GONE))
    with pytest.raises(ValueError, match="soak"):
        await delete_objects(ctx, a.tenant, "tenant", a.tenant)
    waits = await erase_should_proceed(ctx, a.tenant, "tenant", a.tenant)
    assert (waits.decision, waits.code) == ("wait", "tenant_soak") and seen == []
    await purging(env, a.tenant)
    dr = dataclasses.replace(ctx, limits=Limits(dr_mode=True))
    assert await erase_should_proceed(dr, a.tenant, "tenant", a.tenant) == EraseDecision("abandon")
    assert seen == [], "restore mode never asks IAM"
    assert await objects_of(s3, a.tenant) > 0


class Faulty:
    """A real store with the listed methods replaced by ones that raise ``error``."""

    def __init__(self, inner: Any, error: Exception, *names: str) -> None:
        self._inner, self._error, self._names = inner, error, names

    def __getattr__(self, name: str) -> Any:
        if name in self._names:

            async def boom(*a: Any, **k: Any) -> Any:
                raise self._error

            return boom
        return getattr(self._inner, name)


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (ObjectUnavailable("busy"), "source_throttled"),
        (ObjectFailure("refused"), "unclassified"),
        (ObjectGone("gone"), "unclassified"),
    ],
)
async def test_a_failing_store_is_a_hold_never_a_quarantine_in_every_erase_step(
    env: Env, rig: Full, error: Exception, reason: str
) -> None:
    d, ghost = await local_doc(env), uuid.uuid4()
    ctx = rig.ctx
    await read_placement(ctx, d.tenant, "document_version", ghost)  # saves an empty placement
    for broken, call in (
        (dataclasses.replace(ctx, objects=Faulty(ctx.objects, error, "delete_prefix")),
         lambda c: delete_objects(c, d.tenant, "document_version", ghost)),
        (dataclasses.replace(ctx, objects=Faulty(ctx.objects, error, "count")),
         lambda c: verify(c, d.tenant, "document_version", ghost)),
        (dataclasses.replace(ctx, durable=Faulty(ctx.durable, error, "put")),
         lambda c: read_placement(c, d.tenant, "document_version", ghost)),
        (dataclasses.replace(ctx, durable=Faulty(ctx.durable, error, "put")),
         lambda c: ledger_and_publish(c, d.tenant, "document_version", ghost, Verified(0, 0))),
    ):  # fmt: skip
        with pytest.raises(Hold) as h:
            await call(broken)
        assert h.value.reason == reason
    # a cache that fails in any other way pauses the erase
    boom = RuntimeError("valkey is down")
    for broken, call in (
        (dataclasses.replace(ctx, caches=Faulty(ctx.caches, boom, "delete")),
         lambda c: delete_caches(c, d.tenant, "document_version", ghost)),
        (dataclasses.replace(ctx, caches=Faulty(ctx.caches, boom, "count")),
         lambda c: verify(c, d.tenant, "document_version", ghost)),
    ):  # fmt: skip
        with pytest.raises(Hold) as h:
            await call(broken)
        assert h.value.reason == "dependency_paused"


async def test_a_step_without_the_store_it_needs_says_so(env: Env, rig: Full) -> None:
    d, ghost = await local_doc(env), uuid.uuid4()
    await read_placement(rig.ctx, d.tenant, "document_version", ghost)
    with pytest.raises(ValueError, match="objects"):
        await delete_objects(
            dataclasses.replace(rig.ctx, objects=None), d.tenant, "document_version", ghost
        )
    with pytest.raises(ValueError, match="caches"):
        await delete_caches(
            dataclasses.replace(rig.ctx, caches=None), d.tenant, "document_version", ghost
        )
    other = await local_doc(env)
    with pytest.raises(ValueError, match="no ledger row"):
        await erase_mod._put_ledger(rig.ctx, other.tenant, "document_version", ghost, "running")


async def test_a_tender_erase_through_the_engine_reads_r_and_gs_placement_and_empties_the_scope(
    env: Env, rig: Full, s3: S3Store
) -> None:
    """The tender scope of the engine's steps with R&G's real C-I2 (the placement is R&G's)."""
    d = await new_doc(env)
    other = await new_doc(env, d.tenant)  # the same tenant's other tender stays
    v, vo = await add_ver(env, d, 1), await add_ver(env, other, 1)
    await store(env, d, v, 3)
    await store(env, other, vo, 2)
    ctx = dataclasses.replace(rig.ctx, resolver=env.rg)
    await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{v}/ir/a.json", b"1")
    await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{vo}/ir/a.json", b"1")
    await rig.valkey.set(f"{d.tenant}:lane:{v}", "A", ex=600)
    await rig.valkey.set(f"{d.tenant}:lane:{vo}", "A", ex=600)
    got = await read_placement(ctx, d.tenant, "tender", d.tender)
    assert (got.collections, got.from_saved) == (1, 0)
    assert (await delete_points(ctx, d.tenant, "tender", d.tender)).points == 3
    assert (await delete_rows(ctx, d.tenant, "tender", d.tender)).versions == 1
    assert (await delete_objects(ctx, d.tenant, "tender", d.tender)).objects == 1
    assert (await delete_caches(ctx, d.tenant, "tender", d.tender)).caches == 1
    assert await verify(ctx, d.tenant, "tender", d.tender) == Verified(0, 0, 0, 0)
    assert (
        await ledger_and_publish(ctx, d.tenant, "tender", d.tender, Verified(0, 0, 0, 0))
    ).closed
    assert await env.index.count_generation(ref_of(other)) == 2, "the other tender stays"
    assert (
        await objects_of(s3, d.tenant) == 1
        and len(await rig.valkey.keys(f"{d.tenant}:lane:*")) == 1
    )


async def test_a_collection_r_and_g_no_longer_knows_keeps_the_placement_saved_before(
    env: Env, rig: Full
) -> None:
    d = await new_doc(env)
    await store(env, d, await add_ver(env, d, 1), 2)
    ctx = dataclasses.replace(rig.ctx, resolver=env.rg)
    lost = uuid.uuid4()  # a collection of an earlier placement that R&G answers 404 for
    body = {
        "tender_id": str(d.tender),
        "collections": [
            {"collection_id": str(lost), "physical_collection": "ing_lost", "shard_key": "s_lost",
             "generations": [3], "tender_id": str(d.tender)}
        ],
        "version_ids": [],
    }  # fmt: skip
    await ctx.runner.run(
        d.tenant,
        lambda tx: PgEngineQueries().save_placement(
            tx, d.tenant, "tender", d.tender, [lost], json.dumps(body)
        ),
    )
    got = await read_placement(ctx, d.tenant, "tender", d.tender)
    assert (got.collections, got.from_saved) == (2, 1)
    saved = json.loads(
        await ctx.runner.run(
            d.tenant, lambda tx: PgEngineQueries().saved_placement(tx, "tender", d.tender)
        )
    )
    kept = {c["collection_id"]: c for c in saved["collections"]}
    assert kept[str(lost)]["generations"] == [3] and kept[str(lost)]["shard_key"] == "s_lost"
    assert kept[str(d.collection)]["physical_collection"] == d.physical, "R&G's own answer"


async def test_a_purge_with_no_saved_placement_asks_r_and_g_and_stops_if_the_registry_changes(
    env: Env, rig: Full, s3: S3Store
) -> None:
    """R&G's real C-I2 is the placement of a tenant that no `read_placement` saved yet; a registry
    that stops saying `purging` between two passes ends the loop with `abandon` (ID-26)."""
    a = await new_doc(env)
    b = await new_doc(env, a.tenant)
    for d in (a, b):
        await store(env, d, await add_ver(env, d, 1), 2)
    await purging(env, a.tenant)
    await registry(env, a.tenant, "purging")
    ctx, _ = with_iam(rig, (404, GONE))
    ctx = dataclasses.replace(ctx, resolver=env.rg)

    class EndsThePurge:
        """The real Valkey caches; a count (the last step of a pass) also flips the registry, as a
        concurrent restore of the tenant would."""

        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def count(self, *args: Any) -> Any:
            n = await self._inner.count(*args)
            await registry(env, a.tenant, "active")
            return n

    ctx = dataclasses.replace(ctx, caches=EndsThePurge(ctx.caches))

    async def close(_: OpenWork) -> bool:
        raise AssertionError("no open work was listed")

    out = await erase_tenant(ctx, a.tenant, close_work=close)
    assert out == EraseDecision("abandon")
    assert await registry(env, a.tenant, "") == "active", "nothing set it back to purged"
    assert await rows_of(env, a.tenant) == 0, "pass one finished its deletes before the flip"


async def test_a_purge_that_iam_refuses_or_that_is_called_early_deletes_nothing(
    env: Env, rig: Full, s3: S3Store
) -> None:
    a = await local_doc(env)
    await seed_tenant(env, rig, s3, a)
    await purging(env, a.tenant)
    await registry(env, a.tenant, "purging")
    ctx, seen = with_iam(rig, (403, {}))
    now = int(time.time())
    early = await erase_tenant(ctx, a.tenant, close_work=no_work, not_before=now + 60, now=now)
    assert early == EraseDecision("wait", seconds=60, code="tenant_soak") and seen == []
    refused = await erase_tenant(ctx, a.tenant, close_work=no_work)
    assert refused == EraseDecision("refuse", code="iam_denied") and len(seen) == 1
    assert await rows_of(env, a.tenant) > 0 and await objects_of(s3, a.tenant) > 0
    assert await registry(env, a.tenant, "") == "purging"
