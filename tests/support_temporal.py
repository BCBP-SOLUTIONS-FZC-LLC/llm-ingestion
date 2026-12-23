"""A real Temporal dev server for the tests (Temporal's own ``WorkflowEnvironment.start_local``).

The Ingestion Workers' tests start the same server; ``TEMPORAL_DOWNLOAD_DIR`` keeps the download
(the first run fetches the dev server's binary). Nothing here stands in for Temporal: it is the Go
server production runs.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from temporalio.api.enums.v1 import EventType
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment

from ingestion.infrastructure.temporal import TemporalStarter

DOWNLOAD_DIR = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
INGEST_QUEUE, ERASE_QUEUE = "llm-ingestion", "llm-ingestion-erase"


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def temporal() -> AsyncIterator[WorkflowEnvironment]:
    """One dev server for the whole run."""
    if (
        DOWNLOAD_DIR
    ):  # the SDK does not create the folder it downloads into: a fresh runner has none
        os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    async with await WorkflowEnvironment.start_local(download_dest_dir=DOWNLOAD_DIR) as env:
        yield env


@pytest.fixture
def starter(temporal: WorkflowEnvironment) -> TemporalStarter:
    return TemporalStarter(temporal.client, INGEST_QUEUE, ERASE_QUEUE)


async def started_input(env: WorkflowEnvironment, workflow_id: str) -> dict[str, object]:
    """The input of the run's first history event, as the starter wrote it."""
    history = await env.client.get_workflow_handle(workflow_id).fetch_history()
    first = history.events[0]
    assert first.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
    (payload,) = first.workflow_execution_started_event_attributes.input.payloads
    assert payload.metadata["encoding"] == b"json/plain"
    return dict(json.loads(payload.data))


async def has_workflow(env: WorkflowEnvironment, workflow_id: str) -> bool:
    """Whether the dev server has a run under this id."""
    try:
        await env.client.get_workflow_handle(workflow_id).describe()
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            return False
        raise
    return True
