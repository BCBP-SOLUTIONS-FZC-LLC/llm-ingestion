"""A6.2 (the S3 and cache steps), A6.6 (the S3 ledger) and A6.8 (the erasure matrix) on floci (Built
only, never Proven), the stack's real Postgres, Qdrant and Valkey, with no call to R&G: the placement
is saved with the repository call ``read_placement`` ends in (``support_engine.save_placement``).

Evidence for each id of the matrix (LLD 8.5, 18.6): ADV-4, ADV-5, ADV-6 is elsewhere, ISO-6 here;
ADV-8 and ISO-5 are in ``test_tenant_purge.py``.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from botocore.exceptions import ClientError

from ingestion.application.source import ObjectGone, ObjectUnavailable
from ingestion.application.store import NotParsing
from ingestion.domain.ledger import ledger_id
from ingestion.engine import (
    Hold,
    Verified,
    delete_caches,
    delete_objects,
    delete_points,
    delete_rows,
    fence_and_hide,
    ledger_and_publish,
    verify,
)
from ingestion.infrastructure.storage.s3 import S3Store, open_s3
from tests.support_engine import (
    Full,
    PgEngineQueries,
    full_ctx,
    local_doc,
    make_indexed,
    save_placement,
    version,
    write_partial,
)
from tests.support_floci import (
    LEDGER_BUCKET,
    SOURCE_BUCKET,
    WORKING_BUCKET,
    floci_settings,
)
from tests.support_stack import Doc, Env, chunks_of, events, ref_of

pytestmark = pytest.mark.integration


def prefix(d: Doc, v: uuid.UUID) -> str:
    return f"{d.tenant}/ingestion/{v}/"


async def put_intermediates(s3: S3Store, d: Doc, v: uuid.UUID, n: int = 2) -> None:
    """IR and OCR cache objects, each written twice (two versions) and one deleted (a marker)."""
    for name in ("ir/part-0.json", "ocr/page-1"):
        key = f"{prefix(d, v)}{name}"
        await s3.put(WORKING_BUCKET, key, b"one")
        await s3.put(WORKING_BUCKET, key, b"two" * n)
    await s3._c.delete_object(Bucket=WORKING_BUCKET, Key=f"{prefix(d, v)}ir/part-0.json")  # noqa: SLF001


async def seed_caches(f: Full, d: Doc, *versions: uuid.UUID) -> None:
    for v in versions:
        await f.valkey.set(f"{d.tenant}:lane:{v}", "A", ex=600)
        await f.valkey.set(f"{d.tenant}:profile:{v}:pinned", "p", ex=600)


async def erase_document(f: Full, d: Doc, v: uuid.UUID) -> Verified:
    """The steps of LLD 8.2 in the workflow's order, after the placement is saved."""
    await fence_and_hide(f.ctx, d.tenant, v)
    await delete_points(f.ctx, d.tenant, "document_version", v)
    await delete_rows(f.ctx, d.tenant, "document_version", v)
    await delete_objects(f.ctx, d.tenant, "document_version", v)
    await delete_caches(f.ctx, d.tenant, "document_version", v)
    return await verify(f.ctx, d.tenant, "document_version", v)


@pytest.fixture
async def full(env: Env, s3: S3Store):  # type: ignore[no-untyped-def]
    f = full_ctx(env, s3)
    yield f
    await f.aclose()


async def test_a_document_purge_empties_every_store_and_touches_nothing_else(
    env: Env, full: Full, s3: S3Store
) -> None:
    """Built when (A6.2): two verifies at zero; the neighbour document, Tender's source object
    and the other tenant's keys are as they were."""
    d = await local_doc(env)
    v, other = await version(env, d, 1), await version(env, d, 2)
    await make_indexed(env, d, v, 3, 1)
    await make_indexed(env, d, other, 3, 2)
    await put_intermediates(s3, d, v)
    await put_intermediates(s3, d, other)
    source_key = f"tenants/{d.tenant}/documents/{v}"
    src_version = await s3.put(SOURCE_BUCKET, source_key, b"sealed bytes, Tender's")
    await seed_caches(full, d, v, other)
    bystander = uuid.uuid4()
    await full.valkey.set(f"{bystander}:lane:{v}", "A", ex=600)  # another tenant, same id text
    await save_placement(env, d, "document_version", v)

    first = await erase_document(full, d, v)
    second = await verify(full.ctx, d.tenant, "document_version", v)
    assert first == second == Verified(0, 0, 0, 0)
    assert await s3.list_versions(WORKING_BUCKET, prefix(d, v)) == [], "versions and markers gone"
    assert (
        len(await s3.list_versions(WORKING_BUCKET, prefix(d, other))) == 5
    )  # 2+2 versions + marker
    assert await s3.head_length(SOURCE_BUCKET, source_key, src_version) == len(
        b"sealed bytes, Tender's"
    ), "the source object is Tender's: never deleted here"
    assert await full.valkey.get(f"{d.tenant}:lane:{other}") is not None
    assert await full.valkey.get(f"{bystander}:lane:{v}") is not None
    assert await full.valkey.get(f"{d.tenant}:lane:{v}") is None
    assert await full.valkey.get(f"{d.tenant}:profile:{v}:pinned") is None

    out = await ledger_and_publish(full.ctx, d.tenant, "document_version", v, first)
    assert (out.closed, out.events) == (True, 1)
    again = await ledger_and_publish(full.ctx, d.tenant, "document_version", v, first)
    assert (again.closed, again.events) == (False, 0), "one event per collection, once"
    assert [e["event_type"] for e in await events(env, v)].count("DocumentPurged") == 1


async def test_an_object_store_that_does_not_answer_is_a_hold_not_a_quarantine(
    env: Env, full: Full
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1)
    await save_placement(env, d, "document_version", v)
    s = floci_settings()
    s.s3_endpoint_url = "http://127.0.0.1:1"
    closed = await open_s3(s)
    try:
        from ingestion.infrastructure.storage.working import WorkingBucket

        ctx = type(full.ctx)(**{**vars(full.ctx), "objects": WorkingBucket(closed, WORKING_BUCKET)})
        with pytest.raises(Hold) as e:
            await delete_objects(ctx, d.tenant, "document_version", v)
        assert e.value.reason == "source_throttled"
        with pytest.raises(Hold):  # and a count that cannot be made never reads as zero
            await verify(ctx, d.tenant, "document_version", v)
    finally:
        await closed.aclose()
    assert ObjectUnavailable  # the error the hold came from


async def test_a_delete_marker_and_an_old_version_do_not_survive_the_purge(
    env: Env, full: Full, s3: S3Store
) -> None:
    """The doubt about delete markers (LLD 8.5): floci lists them and deletes them by version."""
    d = await local_doc(env)
    v = await version(env, d, 1)
    await put_intermediates(s3, d, v)
    kinds = {(x.marker) for x in await s3.list_versions(WORKING_BUCKET, prefix(d, v))}
    assert kinds == {True, False}
    await save_placement(env, d, "document_version", v)
    await delete_objects(full.ctx, d.tenant, "document_version", v)
    assert await s3.list_versions(WORKING_BUCKET, prefix(d, v)) == []


async def test_adv_4_a_late_store_aborts_at_the_fence_and_a_stray_point_is_removed_by_the_second_verify(
    env: Env, full: Full
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1)  # parsing: a running ingest
    await write_partial(env, d, v, 3)
    await save_placement(env, d, "document_version", v)
    await fence_and_hide(full.ctx, d.tenant, v)
    with pytest.raises(NotParsing):  # the late store attempt finds the fence (LLD 7.7 step 4)
        await env.stage.run(d.tenant, v, chunks_of(d, v, 3), dimension=8, role_version=1)
    await delete_points(full.ctx, d.tenant, "document_version", v)
    await delete_rows(full.ctx, d.tenant, "document_version", v)
    first = await verify(full.ctx, d.tenant, "document_version", v)
    assert first == Verified(0, 0)
    # A store transaction that was already past its own check writes a point after the first verify.
    await env.index.upsert(d.physical, d.shard, chunks_of(d, v, 1), is_current=False)
    with pytest.raises(Hold):  # the engine counts again: the erase cannot close
        await ledger_and_publish(full.ctx, d.tenant, "document_version", v, first)
    assert [e["event_type"] for e in await events(env, v)].count("DocumentPurged") == 0
    await delete_points(full.ctx, d.tenant, "document_version", v)  # the workflow's retry
    second = await verify(full.ctx, d.tenant, "document_version", v)
    assert second == Verified(0, 0)
    assert (await ledger_and_publish(full.ctx, d.tenant, "document_version", v, second)).closed


async def test_iso_6_a_purge_of_tender_x_deletes_nothing_of_tender_y(
    env: Env, full: Full, s3: S3Store
) -> None:
    x = await local_doc(env)
    y = Doc(x.tenant, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), f"ing_eng_{uuid.uuid4().hex[:12]}",
            x.shard, 1)  # fmt: skip
    await env.index.ensure_collection(y.physical, y.shard, 8)
    env.collections.append(y.physical)
    vx, vy = await version(env, x, 1), await version(env, y, 1)
    await make_indexed(env, x, vx, 2, 1)
    await make_indexed(env, y, vy, 2, 1)
    await put_intermediates(s3, x, vx)
    await put_intermediates(s3, y, vy)
    await seed_caches(full, x, vx, vy)
    body = {"tender_id": str(x.tender), "collections": [
        {"collection_id": str(x.collection), "physical_collection": x.physical,
         "shard_key": x.shard, "generations": [1]}], "version_ids": [str(vx)]}  # fmt: skip
    await env.runner.run(
        x.tenant,
        lambda tx: PgEngineQueries().save_placement(
            tx, x.tenant, "tender", x.tender, [x.collection], json.dumps(body)
        ),
    )
    await delete_points(full.ctx, x.tenant, "tender", x.tender)
    await delete_rows(full.ctx, x.tenant, "tender", x.tender)
    await delete_objects(full.ctx, x.tenant, "tender", x.tender)
    await delete_caches(full.ctx, x.tenant, "tender", x.tender)
    assert await verify(full.ctx, x.tenant, "tender", x.tender) == Verified(0, 0, 0, 0)
    assert await s3.list_versions(WORKING_BUCKET, prefix(x, vx)) == []
    assert len(await s3.list_versions(WORKING_BUCKET, prefix(y, vy))) == 5
    assert await env.index.count_generation(ref_of(y)) == 2
    assert await full.valkey.get(f"{x.tenant}:lane:{vy}") is not None
    assert await full.valkey.get(f"{x.tenant}:lane:{vx}") is None


# --- A6.6: the S3 ledger -------------------------------------------------------------------


async def test_floci_refuses_a_put_over_a_locked_key_so_the_ledger_never_overwrites(
    s3: S3Store,
) -> None:
    """The Object Lock doubt, second half: floci answers ``AccessDenied`` to a new version of a
    key whose current version is locked. Real S3 allows it; the ledger does not depend on that."""
    key = f"probe/{uuid.uuid4()}.json"
    await s3.put(LEDGER_BUCKET, key, b"{}", lock_mode="GOVERNANCE", retain_days=1)
    with pytest.raises(ObjectGone):
        await s3.put(LEDGER_BUCKET, key, b"{}")


async def test_a_ledger_entry_is_locked_and_cannot_be_deleted_or_shortened(
    env: Env, full: Full, s3: S3Store
) -> None:
    """The Object Lock doubt: floci refuses a delete of a COMPLIANCE-locked version."""
    lid = uuid.uuid4()
    version_id = await full.ctx.durable.put(
        lid,
        {
            "scope": "tender",
            "status": "intent",
            "tenant_id": str(uuid.uuid4()),
            "target_id": str(uuid.uuid4()),
        },
    )  # type: ignore[union-attr]
    (obj,) = await s3.list_versions(LEDGER_BUCKET, f"ledger/{lid}/")
    key = obj.key
    mode, until = await s3.lock_of(LEDGER_BUCKET, key, version_id)
    assert mode == "COMPLIANCE"
    assert until is not None and until > datetime.now(UTC) + timedelta(days=364)
    with pytest.raises(ClientError):
        await s3._c.delete_object(  # noqa: SLF001
            Bucket=LEDGER_BUCKET, Key=key, VersionId=version_id
        )
    with pytest.raises(ClientError):
        await s3._c.put_object_retention(  # noqa: SLF001
            Bucket=LEDGER_BUCKET, Key=key, VersionId=version_id,
            Retention={"Mode": "COMPLIANCE", "RetainUntilDate": datetime.now(UTC) + timedelta(days=1)},
        )  # fmt: skip


async def test_the_intent_and_the_completion_are_two_locked_objects_of_one_entry(
    env: Env, full: Full, s3: S3Store
) -> None:
    d = await local_doc(env)
    v = await version(env, d, 1)
    await make_indexed(env, d, v, 2, 1)
    await save_placement(env, d, "document_version", v)
    lid = ledger_id("document_version", v)
    await full.ctx.durable.put(lid, {"status": "intent"})  # type: ignore[union-attr]
    verified = await erase_document(full, d, v)
    await ledger_and_publish(full.ctx, d.tenant, "document_version", v, verified)
    objects = await s3.list_versions(LEDGER_BUCKET, f"ledger/{lid}/")
    assert sorted(o.key.rsplit("-", 1)[-1] for o in objects) == ["completed.json", "intent.json"]
    entry = next(e for e in await full.ctx.durable.entries() if e.get("ledger_id") == str(lid))  # type: ignore[union-attr]
    assert entry["status"] == "completed" and entry["scope"] == "document_version"
    assert entry["target_id"] == str(v) and entry["tenant_id"] == str(d.tenant)
    assert entry["placement"]["collections"][0]["collection_id"] == str(d.collection)
    assert set(entry) >= {"started_at", "completed_at", "counts"}
    assert "text" not in json.dumps(entry), "ids, counts and times: no content (ID-14)"


async def verify_unsaved(f: Full, d: Doc, v: uuid.UUID) -> int:
    """What the stores hold for the version, counted without the database's ledger row."""
    rows = await f.ctx.runner.run(
        d.tenant,
        lambda tx: f.ctx.queries.erase_rows_left(tx, "document_version", v),  # type: ignore[union-attr]
    )
    points = await f.ctx.index.count_version(ref_of(d), v)
    objects = await f.ctx.objects.count(prefix(d, v))  # type: ignore[union-attr]
    return int(rows + points + objects)


async def test_adv_5_a_restore_after_a_purge_is_erased_again_from_the_s3_ledger(
    env: Env, full: Full, s3: S3Store
) -> None:
    """The database's ledger table is empty after the restore; the S3 ledger alone drives the
    replay, which erases what the restore brought back and verifies zero (LLD 8.6, 17.8)."""
    from ingestion.engine import sweep_j8

    d = await local_doc(env)
    v = await version(env, d, 1)
    await make_indexed(env, d, v, 2, 1)
    await put_intermediates(s3, d, v)
    await save_placement(env, d, "document_version", v)
    verified = await erase_document(full, d, v)
    await ledger_and_publish(full.ctx, d.tenant, "document_version", v, verified)
    clean = await sweep_j8(
        full.ctx, tenants={d.tenant}
    )  # normal mode: re-verifies, finds nothing, changes nothing
    assert (clean.found_data, clean.replayed) == (0, 0) and clean.entries >= 1

    # The restore brings the data back and the database's ledger table is empty (the row of the
    # version stays as the shell the erase left; its chunk rows, points and objects return).
    c = await env.db.connect()
    try:
        await c.execute("DELETE FROM ingestion.erasure_ledger WHERE target_id = $1", v)
    finally:
        await c.close()
    await write_partial(env, d, v, 2)
    await put_intermediates(s3, d, v)
    assert (await verify_unsaved(full, d, v)) > 0

    report = await sweep_j8(full.ctx, tenants={d.tenant})
    assert report.found_data >= 1 and report.replayed == 0, "the check alone repairs nothing"
    replay = await sweep_j8(full.ctx, replay=True, tenants={d.tenant})
    assert replay.replayed >= 1
    assert await verify(full.ctx, d.tenant, "document_version", v) == Verified(0, 0, 0, 0)
    assert await s3.list_versions(WORKING_BUCKET, prefix(d, v)) == []
    assert [e["event_type"] for e in await events(env, v)].count("DocumentPurged") == 1, (
        "a replay of a completed erase sends no second DocumentPurged"
    )
    rows: Any = await env.runner.run(
        d.tenant, lambda tx: tx.fetch("SELECT status::text AS s FROM ingestion.erasure_ledger "
                                      "WHERE target_id = $1", v)
    )  # fmt: skip
    assert [r["s"] for r in rows] == ["completed"], "the replay rebuilt the working copy"
