"""The process wiring of the consumers (A1.1): start-up refusals, the queue probes of ``/ready``
and a message through the consumers that ``start_consumers`` itself builds, on floci."""

from __future__ import annotations

import uuid

import pytest
from temporalio.testing import WorkflowEnvironment

from ingestion.infrastructure.config import ConfigError
from ingestion.infrastructure.runtime import queue_probe, start_consumers
from tests.integration.test_intake import msg
from tests.support_floci import floci_settings
from tests.support_queue import envelope, make_queue, until
from tests.support_stack import BOUNCER, QDRANT, Env
from tests.support_temporal import has_workflow

pytestmark = pytest.mark.integration


def configured(env: Env, temporal: WorkflowEnvironment, **over: object):  # type: ignore[no-untyped-def]
    return floci_settings(
        temporal_address=temporal.client.service_client.config.target_host,
        activity_database_url=env.db.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/"),
        qdrant_url=QDRANT,
        **over,
    )


async def test_no_queue_set_means_no_consumer(env: Env) -> None:
    running = await start_consumers(floci_settings(), env.pools[1])
    assert running.consumers == [] and running.probes == {}
    await running.aclose()


async def test_a_configured_queue_refuses_to_start_without_what_it_needs(
    env: Env, floci: str
) -> None:
    s = floci_settings(tender_queue_url=f"{floci}/000000000000/tender-llm-ingestion-q")
    with pytest.raises(ConfigError, match="TEMPORAL_ADDRESS, ACTIVITY_DATABASE_URL, QDRANT_URL"):
        await start_consumers(s, env.pools[1])


async def test_the_consumers_built_from_settings_handle_a_message_and_probe_ready(
    env: Env, temporal: WorkflowEnvironment, floci: str
) -> None:
    q = await make_queue()
    s = configured(env, temporal, tender_queue_url=q.url)
    running = await start_consumers(s, env.pools[1])
    try:
        assert set(running.probes) == {"queue_tender-llm-ingestion-q", "temporal"}
        for probe in running.probes.values():
            await probe()  # a queue that answers and a frontend that answers
        tenant = uuid.uuid4()
        body = msg(tenant)
        await q.publish(envelope("TenderDocumentVersionReceived", tenant, body))
        v = body["document_version_id"]
        await until(lambda: has_workflow(temporal, f"ingest:{v}:0"), 40)
    finally:
        await running.aclose()


async def test_the_queue_probe_fails_for_a_queue_that_does_not_exist(floci: str) -> None:
    with pytest.raises(RuntimeError):
        await queue_probe(f"{floci}/000000000000/no-such-queue", floci_settings())()
