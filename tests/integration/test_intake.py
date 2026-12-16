"""A1.2, A1.3, A1.4 (early rows), A1.7, A6.9, ADV-3: the intake consumer on a real database.

The consumer runs as the service role ``ing_app_login`` through PgBouncer. Messages are test
inputs written here; the real Tender handover is not available (tracked, not faked).
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from eventcommon import Envelope

from ingestion.application.intake import CONSUMER, handle_version_received
from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.inbox import PgInbox
from ingestion.infrastructure.postgres.intake import PgIntake
from tests.support_db import Db, create_db, drop_db
from tests.support_rows import as_tenant
from tests.support_stack import BOUNCER, check_schema

pytestmark = pytest.mark.integration


@dataclass
class Intake:
    db: Db
    inbox: PgInbox

    async def send(self, tenant: uuid.UUID, payload: Any, event_id: uuid.UUID | None = None) -> Any:
        eid = event_id or uuid.uuid4()
        e: Envelope[Any] = Envelope(  # the real envelope type, stood in for the unbuilt SQS loop
            id=str(eid), type="TenderDocumentVersionReceived", source="tender", data=payload,
            time=datetime.now(UTC), tenant_id=str(tenant),
        )  # fmt: skip
        return await handle_version_received(
            self.inbox.once(CONSUMER, e, tenant), PgIntake(), PgOutbox(), tenant, payload
        )

    async def q(self, tenant: uuid.UUID, sql: str, *args: Any) -> list[Any]:
        c = await self.db.connect("ing_app_login")
        try:
            async with as_tenant(c, tenant):
                return list(await c.fetch(sql, *args))
        finally:
            await c.close()

    async def events(self, version: uuid.UUID) -> list[str]:
        c = await self.db.connect()
        try:
            rows = await c.fetch(
                "SELECT event_type FROM ingestion.outbox_events WHERE payload::text LIKE $1 "
                "ORDER BY created_at, id", f"%{version}%",
            )  # fmt: skip
            return [r["event_type"] for r in rows]
        finally:
            await c.close()


@pytest.fixture
async def intake() -> AsyncIterator[Intake]:
    d = await create_db()
    pool = await create_pool(
        d.dsn("ing_app_login").replace(":25435/", f":{BOUNCER}/"), "t",
        Settings(_env_file=None, environment="test"),  # type: ignore[call-arg]
    )  # fmt: skip
    yield Intake(d, PgInbox(pool))
    await pool.drain_and_close()
    await drop_db(d)


def msg(tenant: uuid.UUID, **over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "tenant_id": str(tenant), "tender_id": str(uuid.uuid4()), "document_id": str(uuid.uuid4()),
        "document_version_id": str(uuid.uuid4()), "version_number": 1,
        "object_key": f"tenants/{tenant}/o", "object_version_id": "ov1", "wrapped_data_key": "a2V5",
        "data_key_version": 1, "media_type": "application/pdf", "size_bytes": 10,
        "sha256": "a" * 64, "claimed_role": "specification", "role_confidence": 0.9,
        "role_set_by_person": False, "role_version": 1, "tender_restricted": False,
        "is_replacement": False,
    }  # fmt: skip
    base.update(over)
    return {k: v for k, v in base.items() if v is not ...}


async def state(i: Intake, t: uuid.UUID, v: str) -> str | None:
    rows = await i.q(
        t, "SELECT state::text AS s FROM ingestion.document_version WHERE document_version_id=$1",
        uuid.UUID(v),
    )  # fmt: skip
    return rows[0]["s"] if rows else None


async def test_a_handover_gives_a_received_row_and_starts_a_workflow(intake: Intake) -> None:
    t = uuid.uuid4()
    m = msg(t)
    r = await intake.send(t, m)
    assert (r.outcome, r.start_workflow) == ("receive", True)
    assert await state(intake, t, m["document_version_id"]) == "received"
    row = (await intake.q(t, "SELECT * FROM ingestion.document_version"))[0]
    assert row["collection_id"] is None and row["object_key"] == f"tenants/{t}/o"
    assert row["document_role"] == "specification" and row["wrapped_data_key"] == "a2V5"


async def test_a_tenant_level_version_is_valid(intake: Intake) -> None:
    t = uuid.uuid4()
    m = msg(t, tender_id=...)
    assert (await intake.send(t, m)).outcome == "receive"
    row = (await intake.q(t, "SELECT tender_id FROM ingestion.document_version"))[0]
    assert row["tender_id"] is None


async def test_the_same_event_twice_changes_nothing(intake: Intake) -> None:
    t, e = uuid.uuid4(), uuid.uuid4()
    m = msg(t)
    first = await intake.send(t, m, e)
    again = await intake.send(t, m, e)
    assert first.start_workflow and again.outcome == "duplicate_event" and not again.start_workflow
    assert len(await intake.q(t, "SELECT 1 FROM ingestion.document_version")) == 1


async def test_the_claim_is_in_the_ingestion_schema_through_eventcommon(intake: Intake) -> None:
    """DEP-9: eventcommon's unqualified ``processed_events`` resolves to ours, not R&G's public."""
    t, eid = uuid.uuid4(), uuid.uuid4()
    assert (await intake.send(t, msg(t), eid)).outcome == "receive"
    c = await intake.db.connect()
    try:
        mine = await c.fetchval(
            "SELECT count(*) FROM ingestion.processed_events WHERE event_id=$1 AND consumer=$2",
            eid, CONSUMER,
        )  # fmt: skip
        theirs = await c.fetchval("SELECT to_regclass('public.processed_events')")
    finally:
        await c.close()
    assert mine == 1
    assert theirs is None, "R&G's schema must not hold a copy of our ledger"


async def test_a_redelivery_of_the_same_version_in_a_new_event(intake: Intake) -> None:
    t = uuid.uuid4()
    m = msg(t)
    await intake.send(t, m)
    again = await intake.send(t, m)  # a new event id, same bytes, still `received`
    assert (again.outcome, again.start_workflow) == ("restart_received", True)
    assert len(await intake.q(t, "SELECT 1 FROM ingestion.document_version")) == 1


async def test_a_redelivery_after_the_version_moved_on_does_nothing(intake: Intake) -> None:
    t = uuid.uuid4()
    m = msg(t)
    await intake.send(t, m)
    c = await intake.db.connect("ing_activity_login")
    try:
        async with as_tenant(c, t):
            await c.execute(
                "UPDATE ingestion.document_version SET state='quarantined' "
                "WHERE document_version_id=$1", uuid.UUID(m["document_version_id"]),
            )  # fmt: skip
    finally:
        await c.close()
    r = await intake.send(t, m)
    assert (r.outcome, r.start_workflow) == ("do_nothing", False)


async def test_the_same_id_with_other_bytes_is_a_contract_violation_and_changes_nothing(
    intake: Intake,
) -> None:
    t = uuid.uuid4()
    m = msg(t)
    await intake.send(t, m)
    r = await intake.send(t, {**m, "sha256": "b" * 64})
    assert (r.outcome, r.alert, r.start_workflow) == ("contract_violation", True, False)
    row = (await intake.q(t, "SELECT sha256 FROM ingestion.document_version"))[0]
    assert row["sha256"] == "a" * 64


async def test_a_missing_role_is_quarantined_at_insert_with_one_event(intake: Intake) -> None:
    t = uuid.uuid4()
    m = msg(t, claimed_role=...)
    r = await intake.send(t, m)
    assert (r.outcome, r.start_workflow) == ("quarantine_role_absent", False)
    assert await state(intake, t, m["document_version_id"]) == "quarantined"
    q = await intake.q(t, "SELECT reason, class, stage_failed, cause FROM ingestion.quarantine")
    assert [tuple(x) for x in q] == [
        ("input_contract_violation", "contract", "intake", "role_absent")
    ]
    assert await intake.events(uuid.UUID(m["document_version_id"])) == ["DocumentQuarantined"]
    ev = await intake.db.connect()
    try:
        body = await ev.fetchval(
            "SELECT payload FROM ingestion.outbox_events WHERE payload::text LIKE $1",
            f"%{m['document_version_id']}%",
        )
    finally:
        await ev.close()
    check_schema("DocumentQuarantined", body)
    data = (json.loads(body) if isinstance(body, str) else body)["data"]
    assert data["reason"] == "input_contract_violation" and data["failure_count"] == 1
    assert data["stage"] == "intake"


async def test_a_logical_key_clash_is_quarantined_not_raised(intake: Intake) -> None:
    t = uuid.uuid4()
    first = msg(t)
    await intake.send(t, first)
    clash = msg(t, tender_id=first["tender_id"], document_id=first["document_id"])  # same key
    r = await intake.send(t, clash)
    assert r.outcome == "quarantine_key_conflict"
    assert await state(intake, t, clash["document_version_id"]) == "quarantined"
    assert await state(intake, t, first["document_version_id"]) == "received"
    q = await intake.q(t, "SELECT cause FROM ingestion.quarantine")
    assert [x["cause"] for x in q] == ["version_key_conflict"]


async def test_a_version_below_an_indexed_one_ends_superseded_with_an_event(intake: Intake) -> None:
    t = uuid.uuid4()
    hi = msg(t, version_number=5)
    await intake.send(t, hi)
    c = await intake.db.connect()  # drive the live row to `indexed` as the owner, for this fixture
    try:
        await c.execute("SELECT set_config('app.tenant_id', $1, false)", str(t))
        await c.execute(
            "UPDATE ingestion.document_version SET state='indexed', collection_id=$2, "
            "knowledge_level='TENDER'::ingestion.knowledge_level "
            "WHERE document_version_id=$1", uuid.UUID(hi["document_version_id"]), uuid.uuid4(),
        )  # fmt: skip
    finally:
        await c.close()
    lo = msg(t, tender_id=hi["tender_id"], document_id=hi["document_id"], version_number=3)
    r = await intake.send(t, lo)
    assert r.outcome == "supersede" and not r.start_workflow
    assert await state(intake, t, lo["document_version_id"]) == "superseded"
    assert await intake.events(uuid.UUID(lo["document_version_id"])) == ["DocumentSuperseded"]


async def test_a_tenant_being_erased_accepts_nothing_and_a_late_event_never_recreates_it(
    intake: Intake,
) -> None:
    t = uuid.uuid4()
    await intake.send(t, msg(t))  # registers the tenant
    c = await intake.db.connect()
    try:
        await c.execute(
            "UPDATE ingestion.tenant_registry SET status='purging' WHERE tenant_id=$1", t
        )
    finally:
        await c.close()
    late = msg(t)
    r = await intake.send(t, late)
    assert r.outcome == "ignore_tenant_ending" and not r.start_workflow
    assert await state(intake, t, late["document_version_id"]) is None


async def test_a_purged_tombstone_stops_the_handover_and_a_deleted_one_does_not(
    intake: Intake,
) -> None:
    t = uuid.uuid4()
    gone, hidden = msg(t), msg(t)
    c = await intake.db.connect("ing_app_login")
    try:
        async with as_tenant(c, t):
            for m, st in ((gone, "purged"), (hidden, "deleted")):
                await c.execute(
                    "INSERT INTO ingestion.version_tombstone (document_version_id, tenant_id, "
                    "status, event_time, event_id) VALUES ($1,$2,$3::ingestion.tombstone_status,"
                    "now(),$4)", uuid.UUID(m["document_version_id"]), t, st, uuid.uuid4(),
                )  # fmt: skip
    finally:
        await c.close()
    assert (await intake.send(t, gone)).outcome == "ignore_purged"
    assert await state(intake, t, gone["document_version_id"]) is None
    assert (await intake.send(t, hidden)).outcome == "receive", "delete-before-handover keeps it"
    assert await state(intake, t, hidden["document_version_id"]) == "received"


async def test_a_malformed_payload_dead_letters_and_writes_nothing(intake: Intake) -> None:
    t = uuid.uuid4()
    for bad in (msg(t, document_version_id=...), msg(t, sha256="x"), {"tenant_id": str(t)}, None):
        r = await intake.send(t, bad)
        assert r.outcome == "schema_violation" and r.alert and r.dead_letter_reason
    assert await intake.q(t, "SELECT 1 FROM ingestion.document_version") == []
    owner = await intake.db.connect()
    try:
        assert await owner.fetchval("SELECT count(*) FROM ingestion.processed_events") == 0
    finally:
        await owner.close()


async def test_a_payload_naming_another_tenant_is_refused(intake: Intake) -> None:
    mine, other = uuid.uuid4(), uuid.uuid4()
    r = await intake.send(mine, msg(other))  # the envelope says `mine`
    assert r.outcome == "schema_violation"
    assert await intake.q(other, "SELECT 1 FROM ingestion.document_version") == []
