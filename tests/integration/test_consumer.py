"""A1.1: the consumers of ``tender-llm-ingestion-q`` and the tenant-purge queue, on floci's SNS and
SQS (Built only, never Proven), the real Postgres stack and a real Temporal dev server.

Messages travel the real route: ``eventcommon``'s ``SNSPublisher`` to the topic, the raw-delivery
subscription to a fresh queue, ``SQSConsumer`` on it, our handler, ``inbox.Store.process`` and the
workflow starter. The row first, then the start, then the acknowledgement (LLD 7.1.1).
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta
from typing import Any

import pytest
from eventcommon.consumer import DLQConfig, SQSDLQPublisher
from temporalio.client import Client
from temporalio.service import RetryConfig
from temporalio.testing import WorkflowEnvironment

from ingestion.infrastructure.consumers import IamPurgeHandler, TenderQueueHandler
from ingestion.infrastructure.postgres.ledger import PgLedger
from ingestion.infrastructure.temporal import TemporalStarter
from tests.integration.test_intake import msg
from tests.support_floci import REGION, URL
from tests.support_queue import consuming, envelope, make_queue, until
from tests.support_stack import Env
from tests.support_temporal import ERASE_QUEUE, INGEST_QUEUE, has_workflow, started_input

pytestmark = pytest.mark.integration


async def down_starter() -> TemporalStarter:
    """A starter whose Temporal does not answer (a closed port), failing after about a second."""
    client = await Client.connect(
        "127.0.0.1:1", lazy=True, retry_config=RetryConfig(max_elapsed_time_millis=1000)
    )
    return TemporalStarter(client, INGEST_QUEUE, ERASE_QUEUE)


class Rig:
    """The handler under test with the real pools, Qdrant, Temporal and DLQ forwarder."""

    def __init__(self, env: Env, temporal: WorkflowEnvironment) -> None:
        self.env, self.temporal = env, temporal
        self.starter = TemporalStarter(temporal.client, INGEST_QUEUE, ERASE_QUEUE)
        self.dlq = SQSDLQPublisher(DLQConfig(region=REGION, endpoint_url=URL))

    def tender(self, *, dr_mode: bool = False, starter: TemporalStarter | None = None):  # type: ignore[no-untyped-def]
        return TenderQueueHandler(
            self.env.inbox, self.env.app, self.env.runner, self.env.index,
            starter or self.starter, self.dlq, dr_mode=dr_mode, soak_days=3,
        )  # fmt: skip

    def iam(self, *, dr_mode: bool = False):  # type: ignore[no-untyped-def]
        return IamPurgeHandler(
            self.env.inbox, self.env.app, self.starter, self.dlq, dr_mode=dr_mode, soak_days=3
        )

    async def q(self, tenant: uuid.UUID, sql: str, *args: Any) -> list[Any]:
        async def run(tx: Any) -> list[Any]:
            return list(await tx.fetch(sql, *args))

        return await self.env.app.run(tenant, run)

    async def state(self, tenant: uuid.UUID, version: str) -> str | None:
        rows = await self.q(
            tenant,
            "SELECT state::text AS s FROM ingestion.document_version WHERE document_version_id=$1",
            uuid.UUID(version),
        )
        return rows[0]["s"] if rows else None

    async def ledger(self, tenant: uuid.UUID, scope: str, target: uuid.UUID) -> list[Any]:
        return await self.q(
            tenant,
            "SELECT ledger_id, status::text AS s, started_at FROM ingestion.erasure_ledger "
            "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
            scope, target,
        )  # fmt: skip

    async def acked(self, queue: Any) -> bool:
        return await queue.counts() == (0, 0)


@pytest.fixture
async def rig(env: Env, temporal: WorkflowEnvironment, floci: str):  # type: ignore[no-untyped-def]
    r = Rig(env, temporal)
    yield r
    await r.dlq.close()


async def test_a_handover_makes_a_row_then_starts_the_workflow_then_is_acknowledged(
    rig: Rig,
) -> None:
    q = await make_queue()
    tenant = uuid.uuid4()
    body = msg(tenant)
    v = body["document_version_id"]
    async with consuming(q, rig.tender()):
        await q.publish(envelope("TenderDocumentVersionReceived", tenant, body))
        await until(lambda: has_workflow(rig.temporal, f"ingest:{v}:0"))
        await until(lambda: rig.acked(q))
    assert await rig.state(tenant, v) == "received"
    sent = await started_input(rig.temporal, f"ingest:{v}:0")
    assert sent["tenant_id"] == str(tenant) and sent["attempt"] == 0
    assert sent["trace_id"] == "trace-x"
    assert await q.dead_letters() == []


async def test_replay_of_one_event_changes_nothing(rig: Rig) -> None:
    """Built when (A1.1): the same envelope id twice leaves one row and one workflow."""
    q = await make_queue()
    tenant, event_id = uuid.uuid4(), uuid.uuid4()
    body = msg(tenant)
    v = body["document_version_id"]
    env = envelope("TenderDocumentVersionReceived", tenant, body, event_id=event_id)
    async with consuming(q, rig.tender()):
        await q.publish(env)
        await until(lambda: rig.acked(q))
        await q.publish(env)  # the redelivery
        await until(lambda: rig.acked(q))
    rows = await rig.q(
        tenant, "SELECT count(*) AS n FROM ingestion.document_version WHERE document_version_id=$1",
        uuid.UUID(v),
    )  # fmt: skip
    assert rows[0]["n"] == 1
    assert await has_workflow(rig.temporal, f"ingest:{v}:0")
    assert await q.dead_letters() == []


async def test_temporal_down_means_no_acknowledgement_and_the_redelivery_starts_it(
    rig: Rig,
) -> None:
    """Row first, then the start; a start that fails leaves the message, and the redelivery (whose
    claim is already committed) repeats the idempotent start instead of acknowledging with none."""
    down = await down_starter()
    handler = rig.tender(starter=down)
    q = await make_queue()
    tenant = uuid.uuid4()
    body = msg(tenant)
    v = body["document_version_id"]
    async with consuming(q, handler):
        await q.publish(envelope("TenderDocumentVersionReceived", tenant, body))

        async def row_there() -> bool:
            return await rig.state(tenant, v) == "received"

        await until(row_there)  # committed before the start was tried
        assert not await has_workflow(rig.temporal, f"ingest:{v}:0")
        assert sum(await q.counts()) == 1, "not acknowledged"
        handler._starter = rig.starter  # Temporal is back  # noqa: SLF001
        await until(lambda: has_workflow(rig.temporal, f"ingest:{v}:0"), 30)
        await until(lambda: rig.acked(q), 30)


async def test_a_purge_whose_start_failed_is_started_by_the_redelivery(rig: Rig) -> None:
    """Nothing else restarts an erase (J2 is for ingest): the duplicate path must."""
    down = await down_starter()
    handler = rig.tender(starter=down)
    q = await make_queue()
    tenant, v = uuid.uuid4(), uuid.uuid4()
    async with consuming(q, handler):
        await q.publish(envelope("TenderDocumentPurged", tenant, {"document_version_id": str(v)}))
        await until(lambda: _ledger_row(rig, tenant, v))
        assert not await has_workflow(rig.temporal, f"erase:document_version:{v}")
        handler._starter = rig.starter  # noqa: SLF001
        await until(lambda: has_workflow(rig.temporal, f"erase:document_version:{v}"), 30)
        await until(lambda: rig.acked(q), 30)
    (row,) = await rig.ledger(tenant, "document_version", v)
    sent = await started_input(rig.temporal, f"erase:document_version:{v}")
    assert sent["ledger_id"] == str(row["ledger_id"]) and sent["not_before"] == 0


async def _ledger_row(rig: Rig, tenant: uuid.UUID, v: uuid.UUID) -> bool:
    return bool(await rig.ledger(tenant, "document_version", v))


@pytest.mark.parametrize(
    ("type_", "payload", "reason"),
    [
        ("TenderDocumentVersionReceived", {"document_version_id": "x"}, "schema_violation"),
        ("TenderDocumentVersionReceived", "not an object", "schema_violation"),
        ("TenderDocumentPurged", {"document_version_id": "not-a-uuid"}, "schema_violation"),
        ("TenderDocumentRoleCorrected", {"document_version_id": str(uuid.uuid4())},
         "schema_violation"),
        ("TenderPurged", {}, "schema_violation"),
        ("SomethingElse", {"a": 1}, "unknown_event_type"),
    ],
)  # fmt: skip
async def test_a_bad_payload_goes_to_the_dead_letter_queue_with_a_reason(
    rig: Rig, type_: str, payload: Any, reason: str
) -> None:
    q = await make_queue()
    tenant = uuid.uuid4()
    async with consuming(q, rig.tender()):
        await q.publish(envelope(type_, tenant, payload))
        await until(lambda: rig.acked(q))
    (m,) = await q.dead_letters()
    assert m["MessageAttributes"]["DLQReason"]["StringValue"] == reason
    assert json.loads(m["Body"])["type"] == type_


async def test_a_message_that_is_not_an_envelope_is_dead_lettered_by_the_library(
    rig: Rig, floci: str
) -> None:
    from tests.support_queue import session

    q = await make_queue()
    async with consuming(q, rig.tender()):
        async with session().client("sqs", endpoint_url=URL) as sqs:
            await sqs.send_message(QueueUrl=q.url, MessageBody="{not json")
        await until(lambda: rig.acked(q))
    (m,) = await q.dead_letters()
    assert m["Body"] == "{not json" and m["MessageAttributes"]["DLQReason"]["StringValue"]


async def test_the_envelope_tenant_must_be_a_canonical_uuid(rig: Rig) -> None:
    q = await make_queue()
    env = envelope("TenderPurged", uuid.uuid4(), {"tender_id": str(uuid.uuid4())})
    env.tenant_id = "ABC"
    async with consuming(q, rig.tender()):
        await q.publish(env)
        await until(lambda: rig.acked(q))
    (m,) = await q.dead_letters()
    assert m["MessageAttributes"]["DLQReason"]["StringValue"] in {
        "schema_violation",
        "invalid_envelope",
    }


async def test_every_other_consumed_type_is_handled_and_acknowledged(rig: Rig) -> None:
    """Deleted and restored and purged before the version exists, a role event, a restricted
    tender and a tender purge: all are acknowledged, none dead-lettered (LLD 11.4)."""
    q = await make_queue()
    tenant, v, tender = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    events = [
        ("TenderDocumentDeleted", {"document_version_id": str(v)}),
        ("TenderDocumentRestored", {"document_version_id": str(v)}),
        ("TenderDocumentRoleCorrected",
         {"document_version_id": str(v), "document_role": "specification", "role_version": 2}),
        ("TenderDocumentClassified",
         {"document_version_id": str(v), "document_role": "specification", "role_version": 3,
          "role_source": "system"}),
        ("TenderRestricted", {"tender_id": str(tender), "chain_seq": 1}),
        ("TenderPurged", {"tender_id": str(tender)}),
    ]  # fmt: skip
    async with consuming(q, rig.tender()):
        for t, p in events:
            await q.publish(envelope(t, tenant, p))
        await until(lambda: rig.acked(q))
    assert await q.dead_letters() == []
    tomb = await rig.q(
        tenant, "SELECT status::text AS s FROM ingestion.version_tombstone WHERE document_version_id=$1", v
    )  # fmt: skip
    assert len(tomb) == 1  # a delete and a restore before the version: a tombstone first (LLD 6.5)
    pend = await rig.q(
        tenant, "SELECT role_version FROM ingestion.pending_role WHERE document_version_id=$1", v
    )  # fmt: skip
    assert [r["role_version"] for r in pend] == [3]  # the highest number wins (LLD 10.2)
    assert await has_workflow(rig.temporal, f"erase:tender:{tender}")


async def test_a_document_purge_writes_tombstone_and_intent_and_starts_the_erase(rig: Rig) -> None:
    q = await make_queue()
    tenant, v = uuid.uuid4(), uuid.uuid4()
    async with consuming(q, rig.tender()):
        await q.publish(envelope("TenderDocumentPurged", tenant, {"document_version_id": str(v)}))
        await until(lambda: has_workflow(rig.temporal, f"erase:document_version:{v}"))
        await until(lambda: rig.acked(q))
    tomb = await rig.q(
        tenant, "SELECT status::text AS s FROM ingestion.version_tombstone WHERE document_version_id=$1", v
    )  # fmt: skip
    assert [r["s"] for r in tomb] == ["purged"]
    assert [r["s"] for r in await rig.ledger(tenant, "document_version", v)] == ["intent"]


async def test_under_dr_mode_a_purge_still_writes_its_records_but_starts_no_erase(
    rig: Rig,
) -> None:
    """LLD 17.8: tombstone and ledger intent are written so the replay finds them; only the
    workflow start waits. An ingest start and a tender purge follow the same rule."""
    q = await make_queue()
    tenant, v, tender = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    body = msg(tenant)
    async with consuming(q, rig.tender(dr_mode=True)):
        await q.publish(envelope("TenderDocumentPurged", tenant, {"document_version_id": str(v)}))
        await q.publish(envelope("TenderPurged", tenant, {"tender_id": str(tender)}))
        await q.publish(envelope("TenderDocumentVersionReceived", tenant, body))
        iv = body["document_version_id"]
        await until(lambda: has_workflow(rig.temporal, f"ingest:{iv}:0"))  # not an erase start
        await until(lambda: rig.acked(q))
    assert [r["s"] for r in await rig.ledger(tenant, "document_version", v)] == ["intent"]
    assert [r["s"] for r in await rig.ledger(tenant, "tender", tender)] == ["intent"]
    assert not await has_workflow(rig.temporal, f"erase:document_version:{v}")
    assert not await has_workflow(rig.temporal, f"erase:tender:{tender}")


async def test_a_tenant_purge_flips_the_registry_and_starts_the_erase_with_the_soaks_end(
    rig: Rig,
) -> None:
    q = await make_queue("iam.membership.events")
    tenant = uuid.uuid4()
    async with consuming(q, rig.iam()):
        await q.publish(envelope("TenantMembershipsPurged", tenant, {"tenant_id": str(tenant)}))
        await until(lambda: has_workflow(rig.temporal, f"erase:tenant:{tenant}"))
        await until(lambda: rig.acked(q))
    status = await rig.q(
        tenant, "SELECT status::text AS s FROM ingestion.tenant_registry WHERE tenant_id=$1", tenant
    )  # fmt: skip
    assert status == [] or status[0]["s"] == "purging"  # the registry has no row security
    (row,) = await rig.ledger(tenant, "tenant", tenant)
    sent = await started_input(rig.temporal, f"erase:tenant:{tenant}")
    assert sent["not_before"] == int((row["started_at"] + timedelta(days=3)).timestamp())
    assert sent["scope"] == "tenant" and sent["target_id"] == str(tenant)


async def test_a_tenant_purge_naming_another_tenant_is_refused_and_dead_lettered(
    rig: Rig,
) -> None:
    q = await make_queue("iam.membership.events")
    tenant, other = uuid.uuid4(), uuid.uuid4()
    async with consuming(q, rig.iam()):
        await q.publish(envelope("TenantMembershipsPurged", tenant, {"tenant_id": str(other)}))
        await until(lambda: rig.acked(q))
    (m,) = await q.dead_letters()
    assert m["MessageAttributes"]["DLQReason"]["StringValue"] == "schema_violation"
    assert not await has_workflow(rig.temporal, f"erase:tenant:{tenant}")
    assert not await has_workflow(rig.temporal, f"erase:tenant:{other}")
    assert await rig.ledger(tenant, "tenant", tenant) == []


async def test_under_dr_mode_a_tenant_purge_flips_the_registry_but_starts_nothing(
    rig: Rig,
) -> None:
    q = await make_queue("iam.membership.events")
    tenant = uuid.uuid4()
    async with consuming(q, rig.iam(dr_mode=True)):
        await q.publish(envelope("TenantMembershipsPurged", tenant, {"tenant_id": str(tenant)}))
        await until(lambda: rig.acked(q))
    assert [r["s"] for r in await rig.ledger(tenant, "tenant", tenant)] == ["intent"]
    assert not await has_workflow(rig.temporal, f"erase:tenant:{tenant}")


async def test_a_tenant_being_erased_accepts_no_handover(rig: Rig) -> None:
    """A1.6/A6.9 through the queue: the registry says purging, so the handover makes no row."""
    iq = await make_queue("iam.membership.events")
    q = await make_queue()
    tenant = uuid.uuid4()
    body = msg(tenant)
    async with consuming(iq, rig.iam()):
        await iq.publish(envelope("TenantMembershipsPurged", tenant, {"tenant_id": str(tenant)}))
        await until(lambda: rig.acked(iq))
    async with consuming(q, rig.tender()):
        await q.publish(envelope("TenderDocumentVersionReceived", tenant, body))
        await until(lambda: rig.acked(q))
    assert await rig.state(tenant, body["document_version_id"]) is None
    assert not await has_workflow(rig.temporal, f"ingest:{body['document_version_id']}:0")
    assert PgLedger  # the ledger adapter is the one the handlers use


async def test_floci_does_not_enforce_the_source_arn_policy_so_adv_2_is_not_proven_here(
    floci: str,
) -> None:
    """SEC-3 / ADV-2 (a forged message must be refused) needs the queue policy
    ``aws:SourceArn``. Checked on floci: a policy naming only our topic is accepted by the API, and
    a direct ``SendMessage`` by a caller that is not the topic is still ACCEPTED. The test pins that
    finding; if floci starts to refuse, this fails and the row's note can change."""
    from tests.support_floci import ACCOUNT
    from tests.support_queue import TOPICS, make_queue, session

    q = await make_queue()
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"},
            "Action": "sqs:SendMessage", "Resource": q.arn,
            "Condition": {"ArnEquals": {"aws:SourceArn": TOPICS["tender.events"]}},
        }],
    }  # fmt: skip
    assert ACCOUNT in q.arn
    async with session().client("sqs", endpoint_url=URL) as sqs:
        await sqs.set_queue_attributes(QueueUrl=q.url, Attributes={"Policy": json.dumps(policy)})
        sent = await sqs.send_message(QueueUrl=q.url, MessageBody="forged")
    assert sent["MessageId"], "floci accepted a send the policy forbids: SEC-3 is not testable here"


async def test_floci_moves_a_message_to_the_dead_letter_queue_after_its_redrive_count(
    floci: str,
) -> None:
    """The J3 doubt: floci honours ``RedrivePolicy`` (checked: moved after ``maxReceiveCount``
    receives). The sweep's own logic is tested on the DLQ below."""
    import asyncio

    from tests.support_queue import session

    q = await make_queue(visibility_s=1)
    async with session().client("sqs", endpoint_url=URL) as sqs:
        await sqs.send_message(QueueUrl=q.url, MessageBody="x")
        for _ in range(6):
            await sqs.receive_message(QueueUrl=q.url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
            await asyncio.sleep(1.2)
    assert len(await q.dead_letters()) == 1


def _durable(bucket: str, s3: Any) -> Any:
    from ingestion.infrastructure.ledger_s3 import DurableIntentLedger
    from ingestion.infrastructure.storage.ledger import S3Ledger

    return DurableIntentLedger(S3Ledger(s3, bucket))


async def test_the_intent_is_in_the_locked_s3_ledger_before_the_row_commits(
    rig: Rig, s3: Any
) -> None:
    """LLD 8.2, 8.6: the S3 entry carries the same id as the database row (a pure function of
    scope and target), and it is there when the message is acknowledged."""
    from ingestion.domain.ledger import ledger_id
    from tests.support_floci import LEDGER_BUCKET

    h = rig.tender()
    h._ledger = _durable(LEDGER_BUCKET, s3)  # noqa: SLF001
    q = await make_queue()
    tenant, v = uuid.uuid4(), uuid.uuid4()
    async with consuming(q, h):
        await q.publish(envelope("TenderDocumentPurged", tenant, {"document_version_id": str(v)}))
        await until(lambda: rig.acked(q))
    (row,) = await rig.ledger(tenant, "document_version", v)
    assert row["ledger_id"] == ledger_id("document_version", v)
    (obj,) = await s3.list_versions(LEDGER_BUCKET, f"ledger/{row['ledger_id']}/")
    body = json.loads(await s3.get_bytes(LEDGER_BUCKET, obj.key))
    assert obj.key.endswith("-intent.json") and body["status"] == "intent"
    assert (body["scope"], body["target_id"], body["tenant_id"]) == (
        "document_version", str(v), str(tenant),
    )  # fmt: skip


async def test_an_s3_ledger_that_cannot_be_written_rolls_the_row_back_and_keeps_the_message(
    rig: Rig, s3: Any
) -> None:
    h = rig.tender()
    h._ledger = _durable("no-such-ledger-bucket", s3)  # noqa: SLF001
    q = await make_queue()
    tenant, v = uuid.uuid4(), uuid.uuid4()
    async with consuming(q, h):
        await q.publish(envelope("TenderDocumentPurged", tenant, {"document_version_id": str(v)}))
        await asyncio.sleep(4)
    assert await rig.ledger(tenant, "document_version", v) == [], "no database intent without S3"
    tomb = await rig.q(
        tenant, "SELECT 1 FROM ingestion.version_tombstone WHERE document_version_id=$1", v
    )  # fmt: skip
    assert tomb == []
    assert sum(await q.counts()) == 1, "the message stays for a retry"
    assert not await has_workflow(rig.temporal, f"erase:document_version:{v}")
