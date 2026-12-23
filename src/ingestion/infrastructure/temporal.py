"""The workflow starter (LLD 9.1, ST-4): the one module that imports ``temporalio``.

It starts the Ingestion Workers' workflows **by name**, so no workflow code is imported (the
workers' repository is separate, LLD WK-7). The names, ids, queues, reuse policies and input shapes
are the workers' own, read from ``llm-ingestion-workers`` branch ``feat/ingestion-workers-build``
(the Ingestion Workers LLD 5.2): ``workflows/names.py`` (``IngestVersionWorkflow``,
``EraseScopeWorkflow``), ``types.py`` (``IngestInput``, ``EraseInput``) and ``queues.py``. The input
dataclasses below carry the same field names, so Temporal's JSON converter writes the same payload
(``tests/integration/test_temporal_starter.py`` asserts it against the recorded history).

Inputs are ids and closed codes only (INT-8). The workers encrypt what *they* write with a payload
codec (their ADR-0002); their decode passes an unencrypted payload through, so this starter writes
none. Whether the service should encrypt too is open (``docs/open-items/worker-pool.md``).

"Already started" is success (ST-4): the starts are idempotent on the workflow id.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from temporalio.client import Client, TLSConfig, WorkflowExecutionStatus
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from ingestion.infrastructure.config import ConfigError, Settings

INGEST_WORKFLOW = "IngestVersionWorkflow"
ERASE_WORKFLOW = "EraseScopeWorkflow"


@dataclass(frozen=True)
class IngestInput:
    """The workers' ``IngestInput``, field for field (``types.py``); ``tenant_id`` is mandatory."""

    tenant_id: str
    document_version_id: str
    attempt: int
    trace_id: str
    correlation_id: str


@dataclass(frozen=True)
class EraseInput:
    """The workers' ``EraseInput``, field for field; ``not_before`` is the end of a tenant soak."""

    scope: str
    target_id: str
    tenant_id: str
    ledger_id: str
    trace_id: str
    not_before: int


class TemporalStarter:
    """``WorkflowStarter`` over a connected Temporal client."""

    def __init__(self, client: Client, ingest_queue: str, erase_queue: str) -> None:
        """``ingest_queue`` is ``TEMPORAL_TASK_QUEUE_INGEST``, ``erase_queue`` the erase one."""
        self._client = client
        self._ingest_queue, self._erase_queue = ingest_queue, erase_queue

    async def start_ingest(
        self, tenant_id: UUID, version_id: UUID, attempt: int, trace_id: str, correlation_id: str
    ) -> bool:
        """Id ``ingest:{version}:{attempt}``, reuse policy ``allow duplicate failed only``.

        A failed or terminated run restarts under its id; a finished one is left alone.
        """
        return await self._start(
            INGEST_WORKFLOW,
            IngestInput(str(tenant_id), str(version_id), attempt, trace_id, correlation_id),
            f"ingest:{version_id}:{attempt}",
            self._ingest_queue,
            WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
        )

    async def start_erase(
        self,
        tenant_id: UUID,
        scope: str,
        target_id: UUID,
        ledger_id: UUID,
        trace_id: str,
        not_before: int,
    ) -> bool:
        """Id ``erase:{scope}:{target}``, reuse policy ``allow duplicate``.

        A closed erase may run again: a redelivery or a ledger replay re-runs the idempotent erase
        (LLD 8.2, 8.6).
        """
        return await self._start(
            ERASE_WORKFLOW,
            EraseInput(scope, str(target_id), str(tenant_id), str(ledger_id), trace_id, not_before),
            f"erase:{scope}:{target_id}",
            self._erase_queue,
            WorkflowIDReusePolicy.ALLOW_DUPLICATE,
        )

    async def _start(
        self,
        workflow: str,
        arg: IngestInput | EraseInput,
        workflow_id: str,
        queue: str,
        reuse: WorkflowIDReusePolicy,
    ) -> bool:
        try:
            await self._client.start_workflow(
                workflow, arg, id=workflow_id, task_queue=queue, id_reuse_policy=reuse
            )
        except WorkflowAlreadyStartedError:
            return False  # ST-4: already started is success
        return True

    async def is_open(self, workflow_id: str) -> bool:
        """Whether a run under ``workflow_id`` is running; an id that never existed is not open."""
        try:
            d = await self._client.get_workflow_handle(workflow_id).describe()
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                return False
            raise
        return d.status == WorkflowExecutionStatus.RUNNING

    async def cancel(self, workflow_id: str, ack_timeout_s: float) -> bool:
        """Request cancellation and wait up to ``ack_timeout_s`` for the run to close (ST-4)."""
        handle = self._client.get_workflow_handle(workflow_id)
        try:
            await handle.cancel()
        except RPCError as exc:  # nothing to cancel: it never existed or already closed
            if exc.status not in (RPCStatusCode.NOT_FOUND, RPCStatusCode.FAILED_PRECONDITION):
                raise
        end = asyncio.get_running_loop().time() + ack_timeout_s
        while await self.is_open(workflow_id):
            if asyncio.get_running_loop().time() >= end:
                return False
            await asyncio.sleep(min(0.25, ack_timeout_s))
        return True

    async def check(self) -> None:
        """Readiness: raises when the frontend does not answer."""
        await self._client.service_client.check_health()


async def open_starter(settings: Settings) -> TemporalStarter:
    """Connect to ``TEMPORAL_ADDRESS``; mTLS when both certificate paths are set."""
    if not settings.temporal_address:
        raise ConfigError("TEMPORAL_ADDRESS is required to start workflows")
    cert, key = settings.temporal_tls_cert_path, settings.temporal_tls_key_path
    if bool(cert) != bool(key):
        raise ConfigError("TEMPORAL_TLS_CERT_PATH and TEMPORAL_TLS_KEY_PATH come together")
    tls: TLSConfig | bool = False
    if cert and key:
        tls = TLSConfig(
            client_cert=Path(cert).read_bytes(), client_private_key=Path(key).read_bytes()
        )
    client = await Client.connect(
        settings.temporal_address, namespace=settings.temporal_namespace or "default", tls=tls
    )
    return TemporalStarter(
        client, settings.temporal_task_queue_ingest, settings.temporal_task_queue_erase
    )
