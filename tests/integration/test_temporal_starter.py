"""The workflow starter (LLD 9.1, ST-4) against a real Temporal dev server.

The names, ids, queues and input fields are the Ingestion Workers' own, read from
``llm-ingestion-workers`` branch ``feat/ingestion-workers-build`` (``workflows/names.py``,
``types.py``, ``queues.py``; the Ingestion Workers LLD 5.2): this service starts by name and never
imports their code, so the test pins what it sends.
"""

from __future__ import annotations

import uuid

import pytest
from temporalio.client import WorkflowExecutionStatus
from temporalio.testing import WorkflowEnvironment

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.temporal import TemporalStarter, open_starter
from tests.support_temporal import ERASE_QUEUE, INGEST_QUEUE, started_input

pytestmark = pytest.mark.integration

# IngestInput and EraseInput in the workers' types.py, (the JSON converter writes the keys sorted).
INGEST_FIELDS = ["tenant_id", "document_version_id", "attempt", "trace_id", "correlation_id"]
ERASE_FIELDS = ["scope", "target_id", "tenant_id", "ledger_id", "trace_id", "not_before"]


async def test_an_ingest_start_uses_the_workers_name_id_queue_and_input(
    starter: TemporalStarter, temporal: WorkflowEnvironment
) -> None:
    tenant, version = uuid.uuid4(), uuid.uuid4()
    assert await starter.start_ingest(tenant, version, 0, "trace-1", "corr-1") is True
    wid = f"ingest:{version}:0"
    d = await temporal.client.get_workflow_handle(wid).describe()
    assert (d.workflow_type, d.task_queue) == ("IngestVersionWorkflow", INGEST_QUEUE)
    assert d.status == WorkflowExecutionStatus.RUNNING
    sent = await started_input(temporal, wid)
    assert sorted(sent) == sorted(INGEST_FIELDS)
    assert sent == {
        "tenant_id": str(tenant), "document_version_id": str(version), "attempt": 0,
        "trace_id": "trace-1", "correlation_id": "corr-1",
    }  # fmt: skip


async def test_an_erase_start_uses_the_workers_name_id_queue_and_input(
    starter: TemporalStarter, temporal: WorkflowEnvironment
) -> None:
    tenant, target, ledger = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert await starter.start_erase(tenant, "document_version", target, ledger, "t", 0) is True
    wid = f"erase:document_version:{target}"
    d = await temporal.client.get_workflow_handle(wid).describe()
    assert (d.workflow_type, d.task_queue) == ("EraseScopeWorkflow", ERASE_QUEUE)
    sent = await started_input(temporal, wid)
    assert sorted(sent) == sorted(ERASE_FIELDS)
    assert sent["scope"] == "document_version" and sent["not_before"] == 0
    assert sent["tenant_id"] == str(tenant) and sent["ledger_id"] == str(ledger)


async def test_starting_a_running_id_again_is_success_and_starts_nothing(
    starter: TemporalStarter, temporal: WorkflowEnvironment
) -> None:
    """ST-4: "already started" is success for every starter."""
    tenant, version, target = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert await starter.start_ingest(tenant, version, 0, "", "") is True
    assert await starter.start_ingest(tenant, version, 0, "", "") is False
    assert await starter.start_erase(tenant, "tender", target, uuid.uuid4(), "", 0) is True
    assert await starter.start_erase(tenant, "tender", target, uuid.uuid4(), "", 0) is False
    d = await temporal.client.get_workflow_handle(f"ingest:{version}:0").describe()
    assert d.status == WorkflowExecutionStatus.RUNNING


async def test_a_new_attempt_is_a_new_id_and_a_terminated_run_may_start_again(
    starter: TemporalStarter, temporal: WorkflowEnvironment
) -> None:
    tenant, version, target = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert await starter.start_ingest(tenant, version, 0, "", "") is True
    assert await starter.start_ingest(tenant, version, 1, "", "") is True  # ST-4: attempt 1
    # A terminated run is a failed one: both reuse policies let the id start again (J2, J8).
    await temporal.client.get_workflow_handle(f"ingest:{version}:0").terminate()
    assert await starter.start_ingest(tenant, version, 0, "", "") is True
    assert await starter.start_erase(tenant, "tender", target, uuid.uuid4(), "", 0) is True
    await temporal.client.get_workflow_handle(f"erase:tender:{target}").terminate()
    assert await starter.start_erase(tenant, "tender", target, uuid.uuid4(), "", 0) is True


async def test_a_tenant_soak_end_travels_as_epoch_seconds(
    starter: TemporalStarter, temporal: WorkflowEnvironment
) -> None:
    tenant = uuid.uuid4()
    assert await starter.start_erase(tenant, "tenant", tenant, uuid.uuid4(), "", 1_800_000_000)
    sent = await started_input(temporal, f"erase:tenant:{tenant}")
    assert sent["not_before"] == 1_800_000_000


async def test_readiness_is_the_frontends_health(starter: TemporalStarter) -> None:
    await starter.check()


async def test_the_starter_connects_from_settings_and_refuses_half_a_certificate(
    temporal: WorkflowEnvironment,
) -> None:
    address = temporal.client.service_client.config.target_host
    s = Settings(_env_file=None, environment="test", temporal_address=address)  # type: ignore[call-arg]
    started = await open_starter(s)
    await started.check()
    with pytest.raises(ConfigError, match="come together"):
        await open_starter(
            Settings(  # type: ignore[call-arg]
                _env_file=None,
                environment="test",
                temporal_address=address,
                temporal_tls_cert_path="/nonexistent/cert.pem",
            )
        )
    with pytest.raises(ConfigError, match="TEMPORAL_ADDRESS"):
        await open_starter(Settings(_env_file=None, environment="test"))  # type: ignore[call-arg]
