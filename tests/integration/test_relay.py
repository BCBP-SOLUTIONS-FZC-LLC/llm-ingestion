"""A1.8: the outbox relay on floci's SNS (Built only, never Proven) and the real Postgres outbox.

The rows are written by the service's own ``PgOutbox`` in a real transaction; the relay is
``eventcommon``'s ``Runner`` behind our schema check; a probe queue on the real topic reads back
what was published. The Glue codec is exercised against floci's Glue: what that proves is that the
registry lookup call and the framing work end to end, not that AWS Glue answers the same way.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
from eventcommon.codec import unwrap_codec_payload

from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.relay import PUBLISHED, SchemaRefused, Schemas, start_relay
from tests.support_floci import ACCOUNT, REGION, URL, floci_settings
from tests.support_queue import TOPICS, Queue, make_queue, session, until
from tests.support_stack import Env

pytestmark = pytest.mark.integration
TOPIC = TOPICS["llm.document.events"]
FAST = {"poll_interval": 0.2, "retry_backoff": 0.2, "max_retry_backoff": 0.5, "gauge_interval": 1.0}


def settings(**over: Any) -> Settings:
    return floci_settings(document_events_topic_arn=TOPIC, **over)


def quarantined(tenant: uuid.UUID, version: uuid.UUID, **over: Any) -> dict[str, Any]:
    return {
        "tenant_id": str(tenant), "document_id": str(uuid.uuid4()),
        "document_version_id": str(version), "reason": "stage_failure", "failure_count": 1,
    } | over  # fmt: skip


async def write(env: Env, tenant: uuid.UUID, version: uuid.UUID, payload: dict[str, Any]) -> None:
    await env.app.run(
        tenant, lambda tx: PgOutbox().publish(tx, "DocumentQuarantined", tenant, version, payload)
    )


async def received(q: Queue, n: int = 1) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    async with session().client("sqs", endpoint_url=URL) as sqs:
        for _ in range(10):
            r = await sqs.receive_message(QueueUrl=q.url, MaxNumberOfMessages=10, WaitTimeSeconds=1)
            for m in r.get("Messages", []):
                out.append(json.loads(m["Body"]))
                await sqs.delete_message(QueueUrl=q.url, ReceiptHandle=m["ReceiptHandle"])
            if len(out) >= n:
                break
    return out


async def outbox_rows(env: Env, version: uuid.UUID) -> tuple[int, int]:
    """(rows not yet published, dead letters) for a version, read as the database owner."""
    c = await env.db.connect()
    try:
        waiting = await c.fetchval(
            "SELECT count(*) FROM ingestion.outbox_events WHERE published_at IS NULL "
            "AND payload::text LIKE $1",
            f"%{version}%",
        )
        dead = await c.fetchval(
            "SELECT count(*) FROM ingestion.outbox_dead_letters WHERE payload::text LIKE $1",
            f"%{version}%",
        )
        return int(waiting), int(dead)
    finally:
        await c.close()


async def test_a_valid_event_is_published_to_the_topic_and_is_marked_published(
    env: Env, floci: str
) -> None:
    q = await make_queue("llm.document.events")
    tenant, v = uuid.uuid4(), uuid.uuid4()
    await write(env, tenant, v, quarantined(tenant, v))
    relay = await start_relay(settings(), env.pools[1], **FAST)
    assert relay is not None
    try:
        (got,) = await received(q)
    finally:
        await relay.aclose()
    assert got["type"] == "DocumentQuarantined" and got["source"] == "llm-ingestion"
    assert got["tenant_id"] == str(tenant) and got["subject"] == str(v)
    assert got["data"]["document_version_id"] == str(v)
    await until(lambda: _gone(env, v))


async def _gone(env: Env, v: uuid.UUID) -> bool:
    return (await outbox_rows(env, v))[0] == 0


async def test_an_invalid_payload_is_refused_and_never_reaches_the_topic(
    env: Env, floci: str
) -> None:
    """Built when (A1.8): an invalid payload is refused. It is dead-lettered by the outbox after
    its attempts, so an operator sees it, and the good event beside it still goes."""
    q = await make_queue("llm.document.events")
    tenant, bad, good = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    await write(env, tenant, bad, quarantined(tenant, bad, failure_count="many"))
    await write(env, tenant, good, quarantined(tenant, good))
    relay = await start_relay(settings(), env.pools[1], max_attempts=2, **FAST)
    assert relay is not None
    try:
        (got,) = await received(q)
        assert got["subject"] == str(good)
        await until(lambda: _dead(env, bad), 30)
        assert await received(q, 1) == [], "the refused payload was never published"
    finally:
        await relay.aclose()


async def _dead(env: Env, v: uuid.UUID) -> bool:
    return (await outbox_rows(env, v)) == (0, 1)


def test_the_schema_check_knows_every_published_type_and_refuses_the_rest() -> None:
    s = Schemas()
    assert set(PUBLISHED) <= set(s.by_type)
    with pytest.raises(SchemaRefused):
        s.validate("NoSuchEvent", {})
    with pytest.raises(SchemaRefused):
        s.validate("DocumentPurged", {"tenant_id": str(uuid.uuid4())})  # required keys missing
    t = uuid.uuid4()
    s.validate("DocumentQuarantined", quarantined(t, uuid.uuid4()))
    with pytest.raises(SchemaRefused):
        s.validate("DocumentQuarantined", quarantined(t, uuid.uuid4(), tenant_id="not-a-uuid"))


async def test_under_dr_mode_the_relay_publishes_nothing_and_opens_no_sns_client(
    env: Env, floci: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LLD 17.8: a restored outbox must not re-send. No relay starts, so no SNS client exists."""
    opened: list[object] = []
    import ingestion.infrastructure.relay as relay_module

    real = relay_module.SNSPublisher
    monkeypatch.setattr(
        relay_module, "SNSPublisher", lambda *a, **k: opened.append(1) or real(*a, **k)
    )
    q = await make_queue("llm.document.events")
    tenant, v = uuid.uuid4(), uuid.uuid4()
    await write(env, tenant, v, quarantined(tenant, v))
    assert await start_relay(settings(dr_mode=True), env.pools[1], **FAST) is None
    assert opened == []
    assert await received(q, 1) == []
    assert (await outbox_rows(env, v))[0] == 1, "the row waits for the operator"


async def test_without_a_topic_there_is_no_relay(env: Env) -> None:
    assert await start_relay(floci_settings(), env.pools[1]) is None


async def test_the_glue_codec_frames_the_payload_from_floci_s_registry(
    env: Env, floci: str
) -> None:
    """LLD 11.2: ``eventcommon`` frames, this repository supplies the registry lookup. Registered
    here the way the platform pipeline would (we never register); the relay then publishes framed."""
    registry = f"relay-test-{uuid.uuid4().hex[:8]}"
    schemas = Schemas()
    versions: dict[str, str] = {}
    async with session().client("glue", endpoint_url=URL) as glue:
        await glue.create_registry(RegistryName=registry)
        for t, definition in schemas.definitions(list(PUBLISHED)).items():
            r = await glue.create_schema(
                RegistryId={"RegistryName": registry}, SchemaName=t, DataFormat="JSON",
                Compatibility="BACKWARD", SchemaDefinition=definition,
            )  # fmt: skip
            versions[t] = r["SchemaVersionId"]
    q = await make_queue("llm.document.events")
    tenant, v = uuid.uuid4(), uuid.uuid4()
    await write(env, tenant, v, quarantined(tenant, v))
    relay = await start_relay(settings(glue_registry_name=registry), env.pools[1], **FAST)
    assert relay is not None
    try:
        (got,) = await received(q)
    finally:
        await relay.aclose()
    framed = unwrap_codec_payload(got["data"])
    assert framed[:2] == bytes([0x03, 0x00])
    assert uuid.UUID(bytes=framed[2:18]) == uuid.UUID(versions["DocumentQuarantined"])
    assert json.loads(framed[18:])["document_version_id"] == str(v)
    assert ACCOUNT and REGION


async def test_a_type_missing_from_the_registry_stops_the_relay_at_start(
    env: Env, floci: str
) -> None:
    async with session().client("glue", endpoint_url=URL) as glue:
        name = f"empty-{uuid.uuid4().hex[:8]}"
        await glue.create_registry(RegistryName=name)
    with pytest.raises(ValueError, match="resolve schema"):
        await start_relay(settings(glue_registry_name=name), env.pools[1], **FAST)
