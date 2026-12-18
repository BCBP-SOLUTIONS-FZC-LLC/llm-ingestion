"""Erase-side engine functions: `erase_should_proceed` (EA-8) with IAM's real I-17 and
`list_open_work` (EA-5), on the real stack as the worker role. IAM is the real image of our
compose (`make iam-up`, `IAM_PEER_URL`). A tenant that exists in IAM is not created here, so the
`200` answer is proven on the mapping only (`iam_decision`), not on the wire."""

from __future__ import annotations

import os
import uuid

import pytest

from ingestion.engine import EraseDecision, erase_should_proceed, list_open_work
from ingestion.engine.erase import iam_decision
from ingestion.infrastructure.iam_client import IamClient
from tests.support_engine import engine_ctx, local_doc, version
from tests.support_rows import as_tenant
from tests.support_stack import Env

pytestmark = pytest.mark.integration
IAM = os.environ.get("IAM_PEER_URL", "http://127.0.0.1:28181")


async def registry(env: Env, tenant: uuid.UUID, status: str) -> None:
    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, $2) "
            "ON CONFLICT (tenant_id) DO UPDATE SET status = EXCLUDED.status",
            tenant, status,
        )  # fmt: skip
    finally:
        await c.close()


async def test_a_document_or_tender_erase_always_proceeds(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        t = uuid.uuid4()
        for scope in ("document_version", "tender"):
            assert (await erase_should_proceed(ctx, t, scope, uuid.uuid4())).decision == "proceed"
        with pytest.raises(ValueError):
            await erase_should_proceed(ctx, t, "collection", uuid.uuid4())
        with pytest.raises(ValueError):
            await erase_should_proceed(ctx, t, "tenant", uuid.uuid4())  # not its own tenant
    finally:
        await rg.aclose()


async def test_a_tenant_erase_is_abandoned_unless_the_registry_says_purging(env: Env) -> None:
    iam = IamClient(IAM, 5.0)
    ctx, rg = engine_ctx(env, iam)
    try:
        for status in (None, "active", "purged"):
            t = uuid.uuid4()
            if status:
                await registry(env, t, status)
            assert await erase_should_proceed(ctx, t, "tenant", t) == EraseDecision("abandon")
    finally:
        await iam.aclose()
        await rg.aclose()


async def test_a_purging_tenant_that_iam_does_not_know_proceeds_on_the_real_404(env: Env) -> None:
    iam = IamClient(IAM, 5.0)
    ctx, rg = engine_ctx(env, iam)
    try:
        t = uuid.uuid4()
        await registry(env, t, "purging")
        assert await erase_should_proceed(ctx, t, "tenant", t) == EraseDecision("proceed")
    finally:
        await iam.aclose()
        await rg.aclose()


async def test_a_tenant_erase_never_proceeds_when_iam_cannot_be_asked(env: Env) -> None:
    t = uuid.uuid4()
    await registry(env, t, "purging")
    dead = IamClient("http://127.0.0.1:1", 1.0)  # a closed port: nothing answers
    for iam, code in ((dead, "iam_unreachable"), (None, "iam_not_configured")):
        ctx, rg = engine_ctx(env, iam)
        try:
            got = await erase_should_proceed(ctx, t, "tenant", t)
            assert got == EraseDecision("refuse", code=code)
        finally:
            await rg.aclose()
    await dead.aclose()


def test_every_iam_answer_maps_as_id_38_says() -> None:
    assert iam_decision(404) == EraseDecision("proceed")
    assert iam_decision(502) == EraseDecision("refuse", code="iam_error")  # a 404 that is not IAM's
    assert iam_decision(200) == EraseDecision("wait", seconds=600)
    assert iam_decision(None) == EraseDecision("refuse", code="iam_unreachable")
    for s in (401, 403):
        assert iam_decision(s) == EraseDecision("refuse", code="iam_denied")
    for s in (400, 429, 500, 503):
        assert iam_decision(s) == EraseDecision("refuse", code="iam_error")


async def request(env: Env, tenant: uuid.UUID, v: uuid.UUID, reason: str, status: str) -> None:
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, tenant):
            await c.execute(
                "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id,"
                " reason, role_version, requested_by, status) VALUES ($1, $2, $3, "
                "$4::ingestion.reindex_reason, $5, 'tender', $6::ingestion.reindex_status)",
                uuid.uuid4(), tenant, v, reason, 2 if reason == "role_corrected" else None, status,
            )  # fmt: skip
    finally:
        await c.close()


async def test_list_open_work_names_the_workflows_of_the_scope_from_the_rows(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        first = await version(env, d, 1, "received", placed=False)
        parsing = await version(env, d, 2)
        retried = await version(env, d, 3)  # parsing again after two manual retries
        await request(env, d.tenant, retried, "manual_retry", "done")
        await request(env, d.tenant, retried, "manual_retry", "running")
        await request(env, d.tenant, retried, "role_corrected", "done")  # runs no workflow
        await version(env, d, 4, "indexed")
        await version(env, d, 5, "quarantined")
        other_tender = await local_doc(env)
        elsewhere = await version(env, other_tender, 1)

        got = await list_open_work(ctx, d.tenant, "tender", d.tender)
        assert sorted(got.cancel_ids) == sorted(
            [f"ingest:{first}:0", f"ingest:{parsing}:0", f"ingest:{retried}:2"]
        )
        assert got.wait_ids == (), "only a tenant erase waits for other erases"
        one = await list_open_work(ctx, d.tenant, "document_version", retried)
        assert one.cancel_ids == (f"ingest:{retried}:2",)
        none = await list_open_work(ctx, d.tenant, "document_version", elsewhere)
        assert none.cancel_ids == (), "row security: another tenant's version is not visible"
    finally:
        await rg.aclose()


async def test_a_tenant_scope_lists_every_open_version_and_the_open_erases_to_wait_for(
    env: Env,
) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = await version(env, d, 1)
        tender_erase, version_erase, done, own = (uuid.uuid4() for _ in range(4))
        c = await env.db.connect()
        try:
            for scope, target, status in (
                ("tender", tender_erase, "running"),
                ("document_version", version_erase, "intent"),
                ("document_version", done, "completed"),
                ("tenant", own, "running"),
            ):
                await c.execute(
                    "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id,"
                    " status) VALUES ($1, $2, $3::ingestion.erasure_scope, $4, "
                    "$5::ingestion.erasure_status)",
                    uuid.uuid4(), d.tenant, scope, target, status,
                )  # fmt: skip
        finally:
            await c.close()
        got = await list_open_work(ctx, d.tenant, "tenant", d.tenant)
        assert got.cancel_ids == (f"ingest:{v}:0",)
        assert sorted(got.wait_ids) == sorted(
            [f"erase:tender:{tender_erase}", f"erase:document_version:{version_erase}"]
        ), "a completed erase and the tenant's own are not waited for"
    finally:
        await rg.aclose()


# ---- the erase steps (document version and tender) ----------------------------------------------

import json  # noqa: E402

from ingestion.engine import (  # noqa: E402
    Hold,
    Interrupted,
    Verified,
    delete_points,
    delete_rows,
    fence_and_hide,
    ledger_and_publish,
    read_placement,
    verify,
)
from tests.integration.test_engine_control import row_count  # noqa: E402
from tests.integration.test_store_faults import points  # noqa: E402
from tests.support_engine import make_indexed, save_placement  # noqa: E402
from tests.support_stack import events, row_flags, state_of  # noqa: E402


async def ledger(env: Env, tenant: uuid.UUID, scope: str, target: uuid.UUID) -> dict[str, object]:
    c = await env.db.connect()
    try:
        r = await c.fetchrow(
            "SELECT status::text AS status, counts::text AS counts FROM ingestion.erasure_ledger "
            "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2", scope, target,
        )  # fmt: skip
        return {"status": r["status"], "counts": json.loads(r["counts"])}
    finally:
        await c.close()


async def test_a_document_version_erase_runs_every_step_and_publishes_once(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = await version(env, d, 1)
        await make_indexed(env, d, v, 3, 1)
        await save_placement(env, d, "document_version", v)
        beats: list[dict[str, int]] = []

        f = await fence_and_hide(ctx, d.tenant, v)
        assert (f.found, f.already) == (True, False)
        assert await state_of(env, d, v) == "purged"
        assert await row_flags(env, d, v) == [False] * 3, "hidden at once"
        assert (await fence_and_hide(ctx, d.tenant, v)).already is True

        assert await points(env, d, v) == 3
        out = await delete_points(ctx, d.tenant, "document_version", v, heartbeat=beats.append)
        assert out.points == 3 and beats and beats[-1]["points"] == 3
        assert await points(env, d, v) == 0
        assert (await delete_points(ctx, d.tenant, "document_version", v)).points == 0

        rows = await delete_rows(ctx, d.tenant, "document_version", v)
        assert rows.chunk_rows == 3 and await row_count(env, d, v) == 0
        assert (await delete_rows(ctx, d.tenant, "document_version", v)).chunk_rows == 0
        c = await env.db.connect()
        try:
            keys = await c.fetchrow(
                "SELECT object_key, wrapped_data_key FROM ingestion.document_version "
                "WHERE document_version_id = $1", v,
            )  # fmt: skip
        finally:
            await c.close()
        assert (keys["object_key"], keys["wrapped_data_key"]) == (None, None)

        left = await verify(ctx, d.tenant, "document_version", v)
        assert left == Verified(0, 0)
        pub = await ledger_and_publish(ctx, d.tenant, "document_version", v, left)
        assert (pub.closed, pub.events) == (True, 1)
        got = [e for e in await events(env, v) if e["event_type"] == "DocumentPurged"]
        assert len(got) == 1  # schema-checked by `events`
        again = await ledger_and_publish(ctx, d.tenant, "document_version", v, left)
        assert (again.closed, again.events) == (False, 0)
        assert len([e for e in await events(env, v) if e["event_type"] == "DocumentPurged"]) == 1
        done = await ledger(env, d.tenant, "document_version", v)
        assert done["status"] == "completed" and done["counts"] == {"points": 3, "chunk_rows": 3}
    finally:
        await rg.aclose()


async def test_verify_sees_a_late_write_and_the_ledger_refuses_to_close_on_it(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = await version(env, d, 1)
        await make_indexed(env, d, v, 2, 1)
        await save_placement(env, d, "document_version", v)
        await fence_and_hide(ctx, d.tenant, v)
        await delete_points(ctx, d.tenant, "document_version", v)
        await delete_rows(ctx, d.tenant, "document_version", v)
        from tests.support_engine import write_partial

        await write_partial(env, d, v, 1)  # a late attempt writes after the first delete
        left = await verify(ctx, d.tenant, "document_version", v)
        assert left == Verified(1, 1)
        with pytest.raises(Hold):
            await ledger_and_publish(ctx, d.tenant, "document_version", v, left)
        assert (await ledger(env, d.tenant, "document_version", v))["status"] != "completed"
    finally:
        await rg.aclose()


async def test_a_stop_asked_before_a_generation_ends_as_interrupted_and_a_rerun_finishes(
    env: Env,
) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = await version(env, d, 1)
        await make_indexed(env, d, v, 2, 1)
        await save_placement(env, d, "document_version", v)
        with pytest.raises(Interrupted):
            await delete_points(ctx, d.tenant, "document_version", v, stop=lambda: True)
        assert await points(env, d, v) == 2, "nothing was deleted"
        assert (await delete_points(ctx, d.tenant, "document_version", v)).points == 2
        with pytest.raises(ValueError):  # no saved placement: the step order is wrong
            await delete_points(ctx, d.tenant, "document_version", uuid.uuid4())
    finally:
        await rg.aclose()


async def test_a_version_never_received_has_nothing_to_fence_and_closes_without_an_event(
    env: Env,
) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        ghost = uuid.uuid4()
        assert (await fence_and_hide(ctx, d.tenant, ghost)).found is False
        assert (await read_placement(ctx, d.tenant, "document_version", ghost)).collections == 0
        pub = await ledger_and_publish(ctx, d.tenant, "document_version", ghost, Verified(0, 0))
        assert (pub.closed, pub.events) == (True, 0)
    finally:
        await rg.aclose()


async def test_a_tender_erase_deletes_every_generation_then_the_rows_and_sends_no_event(
    env: Env,
) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        a, b = await version(env, d, 1), await version(env, d, 2)
        await make_indexed(env, d, a, 2, 1)
        await make_indexed(env, d, b, 3, 2)
        await save_placement(env, d, "tender", d.tender)
        assert (await delete_points(ctx, d.tenant, "tender", d.tender)).points == 5
        assert await points(env, d, a) == 0 and await points(env, d, b) == 0
        rows = await delete_rows(ctx, d.tenant, "tender", d.tender)
        assert (rows.chunk_rows, rows.versions) == (5, 2)
        left = await verify(ctx, d.tenant, "tender", d.tender)
        assert left == Verified(0, 0)
        pub = await ledger_and_publish(ctx, d.tenant, "tender", d.tender, left)
        assert (pub.closed, pub.events) == (True, 0)
        assert (await ledger(env, d.tenant, "tender", d.tender))["status"] == "completed"
    finally:
        await rg.aclose()


async def test_a_tenant_scope_is_refused_by_the_steps_not_yet_built(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        t = uuid.uuid4()
        for fn in (delete_points, delete_rows, verify):
            with pytest.raises(ValueError):
                await fn(ctx, t, "tenant", t)
    finally:
        await rg.aclose()


async def test_the_visibility_context_is_required_to_fence_and_a_stop_ends_delete_rows(
    env: Env,
) -> None:
    import dataclasses

    ctx, rg = engine_ctx(env)
    try:
        t = uuid.uuid4()
        with pytest.raises(ValueError):
            await fence_and_hide(dataclasses.replace(ctx, chunks=None), t, uuid.uuid4())
        with pytest.raises(Interrupted):
            await delete_rows(ctx, t, "tender", uuid.uuid4(), stop=lambda: True)
    finally:
        await rg.aclose()


async def test_the_ledger_does_not_close_on_a_caller_s_zero_while_rows_or_points_remain(
    env: Env,
) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = await version(env, d, 1)
        await make_indexed(env, d, v, 2, 1)
        await save_placement(env, d, "document_version", v)
        await fence_and_hide(ctx, d.tenant, v)
        with pytest.raises(Hold):  # points and rows are still there; the argument says zero
            await ledger_and_publish(ctx, d.tenant, "document_version", v, Verified(0, 0))
        await delete_points(ctx, d.tenant, "document_version", v)
        with pytest.raises(Hold):  # rows remain
            await ledger_and_publish(ctx, d.tenant, "document_version", v, Verified(0, 0))
        assert (await ledger(env, d.tenant, "document_version", v))["status"] != "completed"
        assert [e for e in await events(env, v) if e["event_type"] == "DocumentPurged"] == []
    finally:
        await rg.aclose()


async def test_the_ledger_does_not_close_without_a_saved_placement(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        d = await local_doc(env)
        v = uuid.uuid4()
        with pytest.raises(ValueError):
            await ledger_and_publish(ctx, d.tenant, "document_version", v, Verified(0, 0))
        c = await env.db.connect()
        try:
            n = await c.fetchval(
                "SELECT count(*) FROM ingestion.erasure_ledger WHERE target_id=$1", v
            )
        finally:
            await c.close()
        assert n == 0, "no ledger row was created"
    finally:
        await rg.aclose()


async def test_a_tenant_scope_listing_must_target_its_own_tenant(env: Env) -> None:
    ctx, rg = engine_ctx(env)
    try:
        t = uuid.uuid4()
        with pytest.raises(ValueError):
            await list_open_work(ctx, t, "tenant", uuid.uuid4())
    finally:
        await rg.aclose()


async def test_fence_hides_every_generation_a_version_has_data_in(env: Env) -> None:
    """The row names generation 2, its data is at generation 1: both rows and points go dark."""
    import dataclasses

    from ingestion.domain.collections import CollectionRef
    from ingestion.infrastructure.postgres.chunks import PgChunks
    from tests.support_engine import write_partial

    ctx, rg = engine_ctx(env)
    try:
        d1 = await local_doc(env)
        d2 = dataclasses.replace(d1, generation=2)
        v = await version(env, d2, 1)
        await write_partial(env, d1, v, 2)  # generation 1, hidden
        ref = CollectionRef(d1.tenant, d1.tender, d1.collection, d1.physical, d1.shard, 1)
        await env.index.set_current(ref, v, True)
        await env.runner.run(
            d1.tenant, lambda tx: PgChunks().set_current(tx, v, 1, d1.collection, True)
        )
        assert await row_flags(env, d1, v) == [True, True]

        await fence_and_hide(ctx, d1.tenant, v)

        assert await row_flags(env, d1, v) == [False, False]
        pts = await env.qdrant.scroll(
            d1.physical, limit=50, with_payload=True, shard_key_selector=d1.shard
        )
        assert [p.payload["is_current"] for p in pts[0]] == [False, False]  # type: ignore[index]
    finally:
        await rg.aclose()
