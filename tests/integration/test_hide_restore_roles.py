"""A5.2, A5.3, A5.4, A1.4, A1.5, A6.1, A6.9, ADV-3: hide, restore, purge and role events.

Consumers run as ``ing_app_login``; the visibility step and the role apply run as the worker role.
Event times and ids are test inputs; real Tender events are not available (tracked, not faked).
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from ingestion.application import visibility
from ingestion.application.lifecycle_events import handle_tombstone_event
from ingestion.application.role_events import apply_role, store_role_event
from ingestion.domain.tombstone import TombstoneStatus as TS
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.roles import PgRoles
from ingestion.infrastructure.postgres.tombstones import PgTombstones
from ingestion.infrastructure.postgres.versions import PgVersions
from tests.support_rows import as_tenant
from tests.support_stack import (
    Env,
    add_ver,
    events,
    found_in_search,
    new_doc,
    once_for,
    row_flags,
    state_of,
    store,
)

pytestmark = pytest.mark.integration
NOW = datetime(2026, 12, 1, tzinfo=UTC)


async def settle_for(env: Env, d):  # type: ignore[no-untyped-def]
    async def settle(tenant, tender, doc):  # type: ignore[no-untyped-def]
        return await visibility.run(
            env.runner, PgVersions(), PgChunks(), env.index, tenant, tender, doc,
            outbox=PgOutbox(), intents=PgIntents(),
        )  # fmt: skip

    return settle


async def tomb(env: Env, d, v, status: TS, when: datetime, event_id=None):  # type: ignore[no-untyped-def]
    eid = event_id or uuid.uuid4()
    return await handle_tombstone_event(
        once_for(env, d.tenant, eid, "TenderDocumentDeleted"),
        PgIntake(), PgTombstones(), PgVersions(), await settle_for(env, d),
        d.tenant, eid, v, status, when,
    )  # fmt: skip


async def names(env: Env, v) -> list[str]:  # type: ignore[no-untyped-def]
    return [e["event_type"] for e in await events(env, v)]


async def intents(env: Env, d) -> int:  # type: ignore[no-untyped-def]
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return int(await c.fetchval("SELECT count(*) FROM ingestion.c_i6_intent"))
    finally:
        await c.close()


async def test_delete_hides_with_events_and_restore_shows_again(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    assert await found_in_search(env, d) == {f"{v}:0", f"{v}:1"}
    r = await tomb(env, d, v, TS.DELETED, NOW)
    assert (r.outcome, r.visibility_ran) == ("applied", True)
    assert await found_in_search(env, d) == set() and await row_flags(env, d, v) == [False, False]
    assert await state_of(env, d, v) == "indexed", "delete changes no state"
    r = await tomb(env, d, v, TS.RESTORED, NOW + timedelta(seconds=1))
    assert r.outcome == "applied"
    assert await found_in_search(env, d) == {f"{v}:0", f"{v}:1"}
    evs = [e for e in await events(env, v) if e["event_type"] == "DocumentVisibilityChanged"]
    bodies = [
        (json.loads(e["payload"]) if isinstance(e["payload"], str) else e["payload"])["data"]
        for e in evs
    ]
    assert [(b["is_current"], b["reason"]) for b in bodies] == [
        (True, "shown"), (False, "hidden"), (True, "shown")
    ]  # fmt: skip
    assert await intents(env, d) == 3, "one c_i6_intent per visibility change until the switch"


async def test_a_restore_older_than_a_delete_is_dropped_and_a_redelivery_does_nothing(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    e1 = uuid.uuid4()
    await tomb(env, d, v, TS.DELETED, NOW + timedelta(seconds=5), e1)
    old = await tomb(env, d, v, TS.RESTORED, NOW)  # an older restore arrives late (ADV-3)
    assert old.outcome == "dropped" and not old.visibility_ran
    assert await found_in_search(env, d) == set()
    again = await tomb(env, d, v, TS.DELETED, NOW + timedelta(seconds=5), e1)
    assert again.outcome == "duplicate_event"


async def test_delete_before_the_handover_leaves_a_tombstone_the_version_commits_hidden(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = uuid.uuid4()
    r = await tomb(env, d, v, TS.DELETED, NOW)  # the version row does not exist yet
    assert (r.outcome, r.visibility_ran) == ("applied", False)
    vid = await add_ver(env, d, 1)  # the handover arrives later
    await tomb(env, d, vid, TS.DELETED, NOW)
    await store(env, d, vid, 2)
    assert await state_of(env, d, vid) == "indexed"
    assert await found_in_search(env, d) == set(), "committed and stays hidden (LLD 6.5)"


async def test_a_purge_wins_and_nothing_changes_it_after(env: Env) -> None:
    d = await new_doc(env)
    v = uuid.uuid4()
    p = await tomb(env, d, v, TS.PURGED, NOW)
    assert (p.outcome, p.start_erase) == ("applied", True)
    for st in (TS.DELETED, TS.RESTORED):
        late = await tomb(env, d, v, st, NOW + timedelta(days=1))
        assert late.outcome == "dropped" and not late.start_erase
    again = await tomb(env, d, v, TS.PURGED, NOW + timedelta(days=2))
    assert again.start_erase, "a repeat purge re-runs the idempotent erase (LLD 8.2)"


async def test_a_tenant_being_erased_refuses_these_events_too(env: Env) -> None:
    d = await new_doc(env)
    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging')",
            d.tenant,
        )
    finally:
        await c.close()
    v = uuid.uuid4()
    for st in (TS.DELETED, TS.RESTORED, TS.PURGED):
        assert (await tomb(env, d, v, st, NOW)).outcome == "ignore_tenant_ending"
    r = await store_role_event(
        once_for(env, d.tenant, event_type="TenderDocumentClassified"),
        PgIntake(), PgRoles(), PgVersions(), d.tenant, v, "specification", 2,
    )  # fmt: skip
    assert r.outcome == "ignore_tenant_ending"


async def _role(env: Env, d, v, role: str, n: int, event_id=None):  # type: ignore[no-untyped-def]
    return await store_role_event(
        once_for(env, d.tenant, event_id, "TenderDocumentClassified"),
        PgIntake(), PgRoles(), PgVersions(), d.tenant, v, role, n,
    )  # fmt: skip


async def _apply(env: Env, d, v):  # type: ignore[no-untyped-def]
    return await apply_role(
        env.runner, PgRoles(), PgVersions(), PgChunks(), env.index, PgOutbox(), PgIntents(),
        d.tenant, v,
    )  # fmt: skip


async def _roles_in_stores(env: Env, d, v):  # type: ignore[no-untyped-def]
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            rows = {
                r["document_role"]
                for r in await c.fetch(
                    "SELECT document_role FROM ingestion.chunk WHERE document_version_id=$1", v
                )
            }
            ver = await c.fetchrow(
                "SELECT document_role, role_version FROM ingestion.document_version "
                "WHERE document_version_id=$1",
                v,
            )
    finally:
        await c.close()
    pts = await env.qdrant.scroll(
        d.physical, limit=50, with_payload=True, shard_key_selector=d.shard
    )
    points = {p.payload["document_role"] for p in pts[0] if p.payload["document_version"] == 1}  # type: ignore[index]
    return rows, ver["document_role"], ver["role_version"], points


async def test_a_role_correction_updates_rows_and_points_in_place_and_echoes_indexed(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    assert (await _role(env, d, v, "boq", 2)).outcome == "stored_pending"
    r = await _apply(env, d, v)
    assert (r.outcome, r.events) == ("applied", ("DocumentVisibilityChanged", "DocumentIndexed"))
    rows, vrole, vnum, points = await _roles_in_stores(env, d, v)
    assert rows == {"boq"} and vrole == "boq" and vnum == 2 and points == {"boq"}
    evs = await events(env, v)
    echo = [
        (json.loads(e["payload"]) if isinstance(e["payload"], str) else e["payload"])["data"]
        for e in evs if e["event_type"] == "DocumentIndexed"
    ]  # fmt: skip
    assert [b["role_version"] for b in echo] == [1, 2], "first indexed, then the echo"
    assert await found_in_search(env, d) == {f"{v}:0", f"{v}:1"}, "still searchable, no re-embed"
    assert (await _apply(env, d, v)).outcome == "nothing_pending"


async def test_an_older_or_equal_role_number_is_ignored(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    await _role(env, d, v, "boq", 3)
    await _apply(env, d, v)
    for n in (3, 2, 1):
        assert (await _role(env, d, v, "drawing", n)).outcome == "ignored_older"
    assert (await _apply(env, d, v)).outcome == "nothing_pending"
    rows, vrole, vnum, points = await _roles_in_stores(env, d, v)
    assert (rows, vrole, vnum, points) == ({"boq"}, "boq", 3, {"boq"})


async def test_a_role_for_a_version_not_yet_indexed_waits_and_the_highest_wins(env: Env) -> None:
    d = await new_doc(env)
    ghost = uuid.uuid4()  # no row yet
    assert (await _role(env, d, ghost, "boq", 2)).outcome == "stored_pending"
    assert (await _role(env, d, ghost, "drawing", 1)).outcome == "ignored_older"
    assert (await _role(env, d, ghost, "contract", 5)).outcome == "stored_pending"
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            row = await c.fetchrow("SELECT document_role, role_version FROM ingestion.pending_role")
    finally:
        await c.close()
    assert (row["document_role"], row["role_version"]) == ("contract", 5)
    v = await add_ver(env, d, 1)  # a parsing version: apply must wait
    await _role(env, d, v, "boq", 9)
    assert (await _apply(env, d, v)).outcome == "waiting"


async def test_a_failed_in_place_update_is_recorded_and_never_silent(env: Env) -> None:
    from ingestion.application.role_events import RoleApplyFailed

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    await _role(env, d, v, "boq", 2)
    await env.qdrant.delete_collection(d.physical)  # the points' home is gone: Qdrant refuses
    with pytest.raises(RoleApplyFailed):
        await _apply(env, d, v)
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            req = await c.fetch(
                "SELECT status::text AS s, reason FROM ingestion.reindex_request "
                "WHERE document_version_id=$1",
                v,
            )
            role = await c.fetchval(
                "SELECT document_role FROM ingestion.document_version WHERE document_version_id=$1",
                v,
            )
    finally:
        await c.close()
    assert [(r["s"], r["reason"]) for r in req] == [("failed", "role_corrected")]
    assert role == "specification", "the row did not change when the points could not"


async def test_tender_and_tenant_purge_write_the_ledger_and_the_gate_first(env: Env) -> None:
    """A6.1, A6.9: ledger intent and the registry flip commit before anything is erased."""
    from ingestion.application.lifecycle_events import handle_tenant_purged, handle_tender_purged
    from ingestion.infrastructure.postgres.ledger import PgLedger

    d = await new_doc(env)
    e1 = uuid.uuid4()
    first = await handle_tender_purged(
        once_for(env, d.tenant, e1, "TenderPurged"), PgIntake(), PgLedger(), d.tenant, d.tender
    )
    assert (first.outcome, first.start_erase) == ("applied", True)
    again = await handle_tender_purged(
        once_for(env, d.tenant, e1, "TenderPurged"), PgIntake(), PgLedger(), d.tenant, d.tender
    )
    assert again.outcome == "duplicate_event"
    redo = await handle_tender_purged(
        once_for(env, d.tenant, event_type="TenderPurged"),
        PgIntake(),
        PgLedger(),
        d.tenant,
        d.tender,
    )
    assert redo.start_erase, "a redelivery while the erase is not complete restarts it by fixed id"
    c = await env.db.connect()
    try:
        await c.execute(
            "UPDATE ingestion.erasure_ledger SET status='completed' WHERE target_id=$1", d.tender
        )
    finally:
        await c.close()
    done = await handle_tender_purged(
        once_for(env, d.tenant, event_type="TenderPurged"),
        PgIntake(),
        PgLedger(),
        d.tenant,
        d.tender,
    )
    assert (done.outcome, done.start_erase) == ("already_erased", False)

    t = await handle_tenant_purged(
        once_for(env, d.tenant, event_type="TenantMembershipsPurged"),
        PgIntake(),
        PgLedger(),
        d.tenant,
    )
    assert (t.outcome, t.start_erase) == ("applied", True)
    c = await env.db.connect()
    try:
        assert (
            await c.fetchval(
                "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id=$1", d.tenant
            )
            == "purging"
        )
    finally:
        await c.close()
    # the burst of TenderPurged after the tenant flipped is acknowledged as done, writes no ledger
    other = uuid.uuid4()
    late = await handle_tender_purged(
        once_for(env, d.tenant, event_type="TenderPurged"), PgIntake(), PgLedger(), d.tenant, other
    )
    assert (late.outcome, late.start_erase) == ("ignore_tenant_ending", False)


async def test_a_document_purge_writes_its_ledger_intent_with_the_tombstone(env: Env) -> None:
    from ingestion.infrastructure.postgres.ledger import PgLedger

    d = await new_doc(env)
    v = uuid.uuid4()

    async def settle(*a):  # type: ignore[no-untyped-def]
        raise AssertionError("a purge never runs the visibility step here")

    eid = uuid.uuid4()
    r = await handle_tombstone_event(
        once_for(env, d.tenant, eid, "TenderDocumentPurged"),
        PgIntake(), PgTombstones(), PgVersions(), settle, d.tenant, eid, v,
        TS.PURGED, NOW, PgLedger(),
    )  # fmt: skip
    assert (r.outcome, r.start_erase) == ("applied", True)
    c = await env.db.connect()
    try:
        n = await c.fetchval(
            "SELECT count(*) FROM ingestion.erasure_ledger WHERE scope='document_version' "
            "AND target_id=$1",
            v,
        )
    finally:
        await c.close()
    assert n == 1


async def test_a_role_kept_while_parsing_is_applied_when_the_store_commits(env: Env) -> None:
    """A1.5: ``pending_role`` is consumed by the store, not left behind (LLD 10.2)."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)  # parsing
    assert (await _role(env, d, v, "boq", 4)).outcome == "stored_pending"
    await store(env, d, v, 2)
    rows, vrole, vnum, points = await _roles_in_stores(env, d, v)
    assert (rows, vrole, vnum, points) == ({"boq"}, "boq", 4, {"boq"})
    assert (await _apply(env, d, v)).outcome == "nothing_pending", "consumed, not left behind"
    echo = [e for e in await events(env, v) if e["event_type"] == "DocumentIndexed"]
    assert len(echo) == 2, "the first DocumentIndexed and the echo for the new role_version"


async def test_dr_mode_writes_the_tombstone_and_ledger_but_does_not_start_an_erase(
    env: Env,
) -> None:
    """A5.10 (ID-24): the replay finds the intent; the start waits. Refusal of the tenant is kept."""
    from ingestion.application.lifecycle_events import handle_tenant_purged, handle_tender_purged
    from ingestion.infrastructure.postgres.ledger import PgLedger

    d = await new_doc(env)
    v = uuid.uuid4()
    eid = uuid.uuid4()
    r = await handle_tombstone_event(
        once_for(env, d.tenant, eid, "TenderDocumentPurged"),
        PgIntake(), PgTombstones(), PgVersions(), settle_unused, d.tenant, eid,
        v, TS.PURGED, NOW, PgLedger(), dr_mode=True,
    )  # fmt: skip
    assert (r.outcome, r.start_erase, r.erase_deferred) == ("applied", False, True)
    t = await handle_tender_purged(
        once_for(env, d.tenant, event_type="TenderPurged"),
        PgIntake(),
        PgLedger(),
        d.tenant,
        d.tender,
        dr_mode=True,
    )
    assert (t.start_erase, t.erase_deferred) == (False, True)
    n = await handle_tenant_purged(
        once_for(env, d.tenant, event_type="TenantMembershipsPurged"),
        PgIntake(),
        PgLedger(),
        d.tenant,
        True,
    )
    assert (n.start_erase, n.erase_deferred) == (False, True)
    c = await env.db.connect()
    try:
        scopes = {
            r["scope"]
            for r in await c.fetch("SELECT scope::text AS scope FROM ingestion.erasure_ledger")
        }
        status = await c.fetchval(
            "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id=$1", d.tenant
        )
    finally:
        await c.close()
    assert scopes == {"document_version", "tender", "tenant"}, "every intent is on the ledger"
    assert status == "purging", "the tenant is still refused at once"


async def settle_unused(*a):  # type: ignore[no-untyped-def]
    raise AssertionError("a purge never runs the visibility step here")
