"""A5.8 (sweeps J1, J2, J3, J5) and A8.1 (J4's request half, J6 report-only, J8) on floci (Built
only), the stack's Postgres and Qdrant, and a real Temporal dev server. One tenant per call, under
that tenant's setting. No call reaches R&G: each test builds placements of its own.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from typing import Any

import pytest
from temporalio.testing import WorkflowEnvironment

from ingestion.application.dr_mode import DrModeOn
from ingestion.domain.lifecycle import State
from ingestion.engine import (
    J1Result,
    Limits,
    list_tenants,
    sweep_j1,
    sweep_j2,
    sweep_j3,
    sweep_j4,
    sweep_j5,
    sweep_j6,
    sweep_j8,
)
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.storage.queues import open_dead_letters
from ingestion.infrastructure.storage.s3 import S3Store
from ingestion.infrastructure.temporal import TemporalStarter
from tests.support_engine import Full, full_ctx, local_doc, make_indexed, version, write_partial
from tests.support_floci import REGION, URL, WORKING_BUCKET
from tests.support_queue import envelope, make_queue, session
from tests.support_stack import Doc, Env, chunks_of, sql, state_of
from tests.support_temporal import ERASE_QUEUE, INGEST_QUEUE, has_workflow

pytestmark = pytest.mark.integration
LIMITS = Limits(cancel_ack_s=1.0)


@pytest.fixture
async def full(env: Env, s3: S3Store, temporal: WorkflowEnvironment):  # type: ignore[no-untyped-def]
    f = full_ctx(
        env, s3, starter=TemporalStarter(temporal.client, INGEST_QUEUE, ERASE_QUEUE), limits=LIMITS
    )
    yield f
    await f.aclose()


async def age(env: Env, d: Doc, v: uuid.UUID, **cols: str) -> None:
    """Move a row's clocks back (``created_at`` is not part of the immutable identity)."""
    sets = ", ".join(f"{c} = {expr}" for c, expr in cols.items())
    await sql(
        env, d, f"UPDATE ingestion.document_version SET {sets} WHERE document_version_id = $1", v
    )


async def quarantine_rows(env: Env, d: Doc, v: uuid.UUID) -> list[Any]:
    return await env.app.run(
        d.tenant,
        lambda tx: tx.fetch(
            "SELECT reason::text AS reason, stage_failed, cause FROM ingestion.quarantine "
            "WHERE document_version_id = $1", v,
        ),
    )  # fmt: skip


# --- J1 ------------------------------------------------------------------------------------


async def test_j1_quarantines_a_version_past_the_workflow_bound_after_its_workflow_is_gone(
    env: Env, full: Full
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1, state="received", placed=False)
    fresh = await version(env, d, 2, state="received", placed=False)
    await age(env, d, v, created_at="now() - interval '5 hours'")
    out = await sweep_j1(full.ctx, d.tenant)
    assert out == J1Result(quarantined=1, not_cancelled=0, alerts=0)
    assert (
        await state_of(env, d, v) == "quarantined" and await state_of(env, d, fresh) == "received"
    )
    (q,) = await quarantine_rows(env, d, v)
    assert (q["reason"], q["cause"]) == ("parse_timeout", "workflow_timeout")


async def test_j1_never_touches_a_version_whose_workflow_does_not_acknowledge_the_cancel(
    env: Env, full: Full, temporal: WorkflowEnvironment
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1, state="received", placed=False)
    await age(env, d, v, created_at="now() - interval '5 hours'")
    assert await full.ctx.starter.start_ingest(d.tenant, v, 0, "", "")  # type: ignore[union-attr]
    first = await sweep_j1(
        full.ctx, d.tenant
    )  # no worker is polling: the cancel is not acknowledged
    assert (first.quarantined, first.not_cancelled) == (0, 1)
    assert await state_of(env, d, v) == "received"
    await temporal.client.get_workflow_handle(f"ingest:{v}:0").terminate()  # closed at last
    second = await sweep_j1(full.ctx, d.tenant)
    assert second.quarantined == 1 and await state_of(env, d, v) == "quarantined"


async def test_j1_holds_are_judged_by_their_own_limit_and_exempt_holds_only_alert(
    env: Env, full: Full
) -> None:
    d = await local_doc(env)
    old_hold = await version(env, d, 1, state="received", placed=False)
    young_hold = await version(env, d, 2, state="received", placed=False)
    frozen = await version(env, d, 3, state="received", placed=False)
    long_wait_but_held = await version(env, d, 4, state="received", placed=False)
    for v, reason, held in (
        (old_hold, "rg_unavailable", "2 days"), (young_hold, "rg_unavailable", "1 hour"),
        (frozen, "collection_frozen", "9 days"), (long_wait_but_held, "rg_unavailable", "30 minutes"),
    ):  # fmt: skip
        await age(env, d, v, hold_reason=f"'{reason}'", held_since=f"now() - interval '{held}'")
    # created 5 hours ago, but 4.5 hours of it were recorded holds: active time is 30 minutes
    await age(
        env, d, long_wait_but_held, created_at="now() - interval '5 hours'", hold_seconds="16200"
    )
    out = await sweep_j1(full.ctx, d.tenant)
    assert out == J1Result(quarantined=1, not_cancelled=0, alerts=1)
    assert await state_of(env, d, old_hold) == "quarantined"
    (q,) = await quarantine_rows(env, d, old_hold)
    assert (q["reason"], q["cause"]) == ("stage_failure", "hold_timeout")
    for untouched in (young_hold, frozen, long_wait_but_held):
        assert await state_of(env, d, untouched) == "received"


# --- J2 ------------------------------------------------------------------------------------


async def test_j2_starts_what_has_no_workflow_once_and_leaves_young_versions_alone(
    env: Env, full: Full, temporal: WorkflowEnvironment
) -> None:
    d = await local_doc(env)
    orphan = await version(env, d, 1, state="received", placed=False)
    young = await version(env, d, 2, state="received", placed=False)
    retried = await version(env, d, 3, state="received", placed=False)
    for v in (orphan, retried):
        await age(env, d, v, created_at="now() - interval '10 minutes'")
    await sql(
        env, d,
        "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id, reason, "
        "requested_by, status) VALUES ($1, $2, $3, 'manual_retry', 'test', 'done')",
        uuid.uuid4(), d.tenant, retried,
    )  # fmt: skip
    first = await sweep_j2(full.ctx, d.tenant)
    assert (first.checked, first.started) == (2, 2)
    assert await has_workflow(temporal, f"ingest:{orphan}:0")
    assert await has_workflow(temporal, f"ingest:{retried}:1"), "the attempt is the request count"
    assert not await has_workflow(temporal, f"ingest:{young}:0")
    again = await sweep_j2(full.ctx, d.tenant)
    assert (again.checked, again.started) == (2, 0), (
        "a start of a running id is success, not a second run"
    )


# --- J3 ------------------------------------------------------------------------------------


async def put_dead(dlq_url: str, env_: Any, **attributes: str) -> None:
    attrs = {k: {"DataType": "String", "StringValue": v} for k, v in attributes.items()}
    async with session().client("sqs", endpoint_url=URL) as sqs:
        await sqs.send_message(
            QueueUrl=dlq_url, MessageBody=env_.to_json() if hasattr(env_, "to_json") else env_,
            MessageAttributes=attrs,
        )  # fmt: skip


async def test_j3_works_the_dead_letter_queue_by_event_type(
    env: Env, full: Full, temporal: WorkflowEnvironment, floci: str
) -> None:
    d = await local_doc(env)
    c = await env.db.connect()
    try:  # the intake consumer inserts `active` on a tenant's first event
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'active')",
            d.tenant,
        )
    finally:
        await c.close()
    q = await make_queue()
    dl = await open_dead_letters(q.url, REGION, URL)
    ctx = dataclasses.replace(full.ctx, dead_letters=dl)
    try:
        # the six cases of LLD 13.4
        infra = uuid.uuid4()  # an infrastructure dead letter: no DLQReason
        poison_received = await version(env, d, 1, state="received", placed=False)
        poison_running = await version(env, d, 2, state="received", placed=False)
        assert await full.ctx.starter.start_ingest(d.tenant, poison_running, 0, "", "")  # type: ignore[union-attr]
        poison_no_row, poison_moved = uuid.uuid4(), await version(env, d, 3)  # parsing
        handover = "TenderDocumentVersionReceived"
        for vid, attrs in (
            (infra, {}), (poison_received, {"DLQReason": "schema_violation"}),
            (poison_running, {"DLQReason": "schema_violation"}),
            (poison_no_row, {"DLQReason": "schema_violation"}),
            (poison_moved, {"DLQReason": "schema_violation"}),
        ):  # fmt: skip
            e = envelope(handover, d.tenant, {"document_version_id": str(vid)})
            await put_dead(q.dlq_url, e, **attrs)
        await put_dead(
            q.dlq_url, envelope("TenderDocumentPurged", d.tenant, {"document_version_id": str(uuid.uuid4())}),
            DLQReason="max_receive_count",
        )  # fmt: skip
        await put_dead(
            q.dlq_url,
            envelope("TenderDocumentRoleCorrected", d.tenant, {"document_version_id": str(infra)}),
        )  # fmt: skip
        out = await sweep_j3(ctx)
        assert (out.redriven, out.drained, out.left, out.erase_pages) == (2, 1, 3, 1)
        assert await state_of(env, d, poison_received) == "quarantined"
        (row,) = await quarantine_rows(env, d, poison_received)
        assert (row["reason"], row["cause"]) == ("stage_failure", "dlq_drained")
        assert await state_of(env, d, poison_running) == "received", "an open workflow: untouched"
        assert await state_of(env, d, poison_moved) == "parsing", (
            "a dead letter never moves a version"
        )
        assert (await q.counts())[0] == 2, "two messages were put back on the source queue"
        left = await q.dead_letters()
        kinds = sorted(json.loads(m["Body"])["type"] for m in left)
        assert kinds == ["TenderDocumentPurged", handover, handover, handover], (
            "an erase event is never drained"
        )
    finally:
        await dl.aclose()


async def test_j3_and_the_other_destructive_sweeps_refuse_to_run_in_restore_mode(
    env: Env, full: Full
) -> None:
    dr = dataclasses.replace(full.ctx, limits=Limits(dr_mode=True))
    d = await local_doc(env)
    for call in (
        sweep_j1(dr, d.tenant),
        sweep_j2(dr, d.tenant),
        sweep_j3(dr),
        sweep_j6(dr, d.tenant),
    ):
        with pytest.raises(DrModeOn):
            await call
    assert (await sweep_j4(dr, d.tenant)).closed == 0  # J4 and J5 are not on the list (LLD 17.8)


# --- J4 ------------------------------------------------------------------------------------


async def test_j4_closes_requests_stuck_running_past_the_bound(env: Env, full: Full) -> None:
    d = await local_doc(env)
    made: dict[str, uuid.UUID] = {}
    for n, (name, status, old) in enumerate(
        [("stale", "running", "6 hours"), ("young", "running", "5 minutes"),
         ("pending", "pending", "6 hours")], start=1
    ):  # fmt: skip
        v = await version(env, d, n, state="quarantined", placed=False)  # one open request each
        made[name] = rid = uuid.uuid4()
        await sql(
            env, d,
            "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id, "
            "reason, requested_by, status, updated_at) VALUES ($1, $2, $3, 'manual_retry', 't', "
            f"$4::ingestion.reindex_status, now() - interval '{old}')",
            rid, d.tenant, v, status,
        )  # fmt: skip
    assert (await sweep_j4(full.ctx, d.tenant)).closed == 1
    rows = await env.app.run(
        d.tenant,
        lambda tx: tx.fetch("SELECT request_id, status::text AS s FROM ingestion.reindex_request"),
    )
    by = {r["request_id"]: r["s"] for r in rows}
    assert by[made["stale"]] == "failed"
    assert by[made["young"]] == "running" and by[made["pending"]] == "pending"
    assert (await sweep_j4(full.ctx, d.tenant)).closed == 0


# --- J5 ------------------------------------------------------------------------------------


async def test_j5_shows_an_indexed_version_that_is_hidden_and_not_deleted(
    env: Env, full: Full
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1)
    await make_indexed(env, d, v, 3, 1)  # rows and points exist, both hidden, state indexed
    out = await sweep_j5(full.ctx, d.tenant)
    assert out.unfinished == 1 and out.finished == 1
    flags = await env.app.run(
        d.tenant,
        lambda tx: tx.fetch(
            "SELECT is_current FROM ingestion.chunk WHERE document_version_id = $1", v
        ),
    )
    assert [r["is_current"] for r in flags] == [True] * 3, "shown: the visibility step ran"
    assert PgVersions  # the step is the application's own (``StoreStage.resume``)


# --- J6 ------------------------------------------------------------------------------------


async def test_j6_reports_what_stores_disagree_on_and_repairs_nothing(
    env: Env, full: Full, s3: S3Store
) -> None:
    d = await local_doc(env)
    good = await version(env, d, 1)
    await make_indexed(env, d, good, 3, 1)
    clean = await sweep_j6(full.ctx, d.tenant)
    assert clean.clean, clean
    # a point no row names
    stray = uuid.uuid4()
    await env.index.upsert(d.physical, d.shard, chunks_of(d, stray, 1), is_current=False)
    # a row of a kept version whose point is gone
    from ingestion.domain.chunks import point_id
    from tests.support_stack import ref_of

    await env.index.delete_ids(ref_of(d), [point_id(good, 0, 1)])
    # content held for a quarantined version
    dead = await version(env, d, 2)
    await write_partial(env, d, dead, 2, 2)
    await env.runner.run(
        d.tenant, lambda tx: PgVersions().move(tx, dead, State.PARSING, State.QUARANTINED)
    )
    # an object prefix no version names
    await s3.put(WORKING_BUCKET, f"{d.tenant}/ingestion/{uuid.uuid4()}/ir/x.json", b"1")
    before = (
        await env.index.count_generation(ref_of(d)),
        len(await s3.list_versions(WORKING_BUCKET, f"{d.tenant}/")),
    )
    report = await sweep_j6(full.ctx, d.tenant)
    assert (report.orphan_points, report.missing_points) == (1, 1)
    assert report.terminal_content == 4  # two rows and two points of the quarantined version
    assert report.orphan_objects == 1 and not report.clean
    after = (
        await env.index.count_generation(ref_of(d)),
        len(await s3.list_versions(WORKING_BUCKET, f"{d.tenant}/")),
    )
    assert after == before, "report only: nothing was repaired or deleted"
    assert await sweep_j6(full.ctx, d.tenant) == report


async def test_j6_skips_a_version_that_is_still_being_stored(env: Env, full: Full) -> None:
    d = await local_doc(env)
    parsing = await version(env, d, 1)  # `parsing`: a store may be in flight
    await write_partial(env, d, parsing, 3)
    assert (await sweep_j6(full.ctx, d.tenant)).clean


# --- J8 ------------------------------------------------------------------------------------


async def test_j8_takes_up_an_incomplete_entry_through_the_starter_so_the_gate_runs(
    env: Env, full: Full, temporal: WorkflowEnvironment, s3: S3Store
) -> None:
    from ingestion.infrastructure.ledger_s3 import DurableIntentLedger
    from ingestion.infrastructure.storage.ledger import S3Ledger
    from tests.support_floci import LEDGER_BUCKET

    d = await local_doc(env)
    v = uuid.uuid4()
    ledger = DurableIntentLedger(S3Ledger(s3, LEDGER_BUCKET))
    await env.app.run(d.tenant, lambda tx: ledger.write_intent(tx, d.tenant, "document_version", v))
    out = await sweep_j8(full.ctx, tenants={d.tenant})
    assert (out.resumed, out.found_data, out.replayed) == (1, 0, 0)
    assert await has_workflow(temporal, f"erase:document_version:{v}")
    # restore mode: no start is allowed, so a document erase is run by the replay itself; a tenant
    # erase is left for the gate
    t = uuid.uuid4()
    other = await local_doc(env)
    await env.app.run(other.tenant, lambda tx: ledger.mark_tenant_purging(tx, other.tenant))
    await env.app.run(
        other.tenant, lambda tx: ledger.write_intent(tx, other.tenant, "tenant", other.tenant)
    )
    w = uuid.uuid4()
    await env.app.run(
        other.tenant, lambda tx: ledger.write_intent(tx, other.tenant, "document_version", w)
    )
    dr = dataclasses.replace(full.ctx, limits=Limits(dr_mode=True), starter=None)
    out = await sweep_j8(dr, replay=True, tenants={other.tenant})
    assert (out.resumed, out.skipped_tenant) == (1, 1)
    closed = await env.app.run(
        other.tenant,
        lambda tx: tx.fetchval(
            "SELECT status::text FROM ingestion.erasure_ledger WHERE target_id = $1", w
        ),
    )
    assert closed == "completed"
    assert t


async def test_the_registry_lists_the_tenants_a_sweep_visits(env: Env, full: Full) -> None:
    a, b = uuid.uuid4(), uuid.uuid4()
    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'active'), "
            "($2, 'purged')", a, b,
        )  # fmt: skip
    finally:
        await c.close()
    got = await list_tenants(full.ctx)
    assert a in got and b not in got, "a purged tenant is never visited"


async def test_a_job_builds_the_engine_from_settings_and_runs_a_sweep_over_the_tenants(
    env: Env, floci: str, temporal: WorkflowEnvironment
) -> None:
    """``python -m ingestion.engine.jobs j2``: ``bootstrap.build`` with the S3, Valkey, ledger and
    Temporal addresses, then the sweep over every tenant of the registry (the worker role)."""
    from ingestion.engine.jobs import run
    from tests.support_engine import VALKEY_URL
    from tests.support_floci import floci_settings
    from tests.support_stack import BOUNCER, QDRANT

    d = await local_doc(env)
    v = await version(env, d, 1, state="received", placed=False)
    await age(env, d, v, created_at="now() - interval '10 minutes'")
    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'active') "
            "ON CONFLICT DO NOTHING", d.tenant,
        )  # fmt: skip
    finally:
        await c.close()
    s = floci_settings(
        database_url=env.db.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/"),
        qdrant_url=QDRANT, rg_base_url="http://127.0.0.1:1", valkey_url=VALKEY_URL,
        temporal_address=temporal.client.service_client.config.target_host,
    )  # fmt: skip
    totals = await run("j2", s)
    assert totals["started"] >= 1
    assert await has_workflow(temporal, f"ingest:{v}:0")


async def test_j8_rebuilds_a_lost_tenant_ledger_row_so_the_gate_counts_the_soak_from_the_entry(
    env: Env, full: Full, temporal: WorkflowEnvironment, s3: S3Store
) -> None:
    """After a restore the S3 entry exists and the database row does not: the start must not make
    the gate abandon the purge, and the soak is the entry's, not a new one from now."""
    from datetime import UTC, datetime, timedelta

    from ingestion.domain.ledger import ledger_id
    from ingestion.infrastructure.storage.ledger import S3Ledger
    from tests.support_engine import purge_intent
    from tests.support_floci import LEDGER_BUCKET

    t = uuid.uuid4()
    await purge_intent(env, t, age_s=5 * 86_400)
    started = datetime.now(UTC) - timedelta(days=5)
    await S3Ledger(s3, LEDGER_BUCKET).put(  # a fresh id: the test must find only its own entry
        ledger_id("tenant", t),
        {"scope": "tenant", "target_id": str(t), "tenant_id": str(t), "status": "running",
         "started_at": started.isoformat(), "placement": {}, "counts": {}},
    )  # fmt: skip
    c = await env.db.connect()
    try:
        await c.execute("DELETE FROM ingestion.erasure_ledger WHERE target_id = $1", t)  # lost
    finally:
        await c.close()
    out = await sweep_j8(full.ctx, tenants={t})
    assert out.resumed == 1
    row = await env.runner.run(
        t,
        lambda tx: full.ctx.queries.ledger_entry(tx, "tenant", t),  # type: ignore[union-attr]
    )
    assert row is not None and abs((row.started_at - started).total_seconds()) < 1
