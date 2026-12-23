"""The queue consumers and the outbox relay as tasks of the API process (LLD 17.2, one role).

``start`` is called from the lifespan after the service role's pool is open. A queue whose URL is
unset is not consumed (a local API run), but a consumer that *is* configured refuses to start
without what it needs (``TEMPORAL_ADDRESS``, ``ACTIVITY_DATABASE_URL``, ``QDRANT_URL``): never a
silent half-start. The SDK's own ``AWS_ENDPOINT_URL*`` variables are refused outside a local run by
``Settings``; here the same address is handed to the consumer and the dead-letter publisher.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass, field

from eventcommon.consumer import DLQConfig, SQSConfig, SQSConsumer, SQSDLQPublisher
from eventcommon.consumer.queuestats import QueueInspector, QueueInspectorConfig
from pgcommon import Pool

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.consumers import (
    IAM_CONSUMER,
    TENDER_CONSUMER,
    IamPurgeHandler,
    TenderQueueHandler,
)
from ingestion.infrastructure.ledger_s3 import DurableIntentLedger
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.inbox import PgInbox
from ingestion.infrastructure.postgres.tx import PgTxRunner
from ingestion.infrastructure.qdrant.adapter import open_index
from ingestion.infrastructure.runtime_aws import aws_endpoint
from ingestion.infrastructure.storage.ledger import S3Ledger
from ingestion.infrastructure.storage.s3 import open_s3
from ingestion.infrastructure.temporal import open_starter

Probe = Callable[[], Awaitable[None]]
# A message dead-letters when its fourth receive begins (LLD 11.5): the threshold counts receives
# already made. The queue's own redrive count of five is the backstop.
MAX_RECEIVES = 3
RETRY_BACKOFF_S = (60.0, 900.0)  # a failed message is hidden 60 s, 120 s, ... up to 15 min


def queue_probe(url: str, settings: Settings) -> Probe:
    """Readiness of one queue: ``sqs:GetQueueAttributes`` answers (LLD 17.1)."""

    async def probe() -> None:
        cfg = QueueInspectorConfig(
            region=settings.aws_region or "", endpoint_url=aws_endpoint() or ""
        )
        async with QueueInspector(cfg) as inspector:
            await inspector.health(url)

    return probe


@dataclass
class Running:
    """What ``start`` left running: stop it with ``aclose``."""

    probes: dict[str, Probe] = field(default_factory=dict)
    consumers: list[SQSConsumer] = field(default_factory=list)
    _tasks: list[asyncio.Task[None]] = field(default_factory=list)
    _stack: AsyncExitStack = field(default_factory=AsyncExitStack)

    async def aclose(self) -> None:
        """Stop the consumers (in-flight handlers finish), then close what they used."""
        for c in self.consumers:
            await c.stop()
        for t in self._tasks:
            await t
        await self._stack.aclose()


def _consumer(url: str, handler: object, settings: Settings, dlq: SQSDLQPublisher) -> SQSConsumer:
    return SQSConsumer(
        SQSConfig(queue_url=url, region=settings.aws_region, endpoint_url=aws_endpoint()),
        handler,  # type: ignore[arg-type]
        dlq_publisher=dlq,
        max_receive_count=MAX_RECEIVES,
        visibility_timeout=60,
        retry_backoff=RETRY_BACKOFF_S[0],
        max_retry_backoff=RETRY_BACKOFF_S[1],
    )


async def start_consumers(settings: Settings, app_pool: Pool) -> Running:
    """Start one consumer per configured queue. DR_MODE does not pause them (LLD 17.8)."""
    running = Running()
    urls = {TENDER_CONSUMER: settings.tender_queue_url, IAM_CONSUMER: settings.iam_purge_queue_url}
    if not any(urls.values()):
        return running
    needs = {
        "TEMPORAL_ADDRESS": settings.temporal_address,
        "ACTIVITY_DATABASE_URL": settings.activity_database_url,
        "QDRANT_URL": settings.qdrant_url,
    }
    if missing := [k for k, v in needs.items() if not v]:
        raise ConfigError(f"the queue consumers need {', '.join(missing)}")
    assert settings.activity_database_url and settings.qdrant_url
    stack = running._stack  # noqa: SLF001
    try:
        activity = await create_pool(settings.activity_database_url, "consumer_activity", settings)
        stack.push_async_callback(activity.drain_and_close)
        index, close_qdrant = open_index(settings.qdrant_url, settings.qdrant_timeout_s)
        stack.push_async_callback(close_qdrant)
        starter = await open_starter(settings)
        dlq = SQSDLQPublisher(
            DLQConfig(
                region=settings.aws_region, endpoint_url=aws_endpoint(), consumer_name="ingestion"
            )
        )
        stack.push_async_callback(dlq.close)
        dr, soak = settings.dr_mode, settings.tenant_purge_soak_days
        ledger = None
        if settings.ledger_bucket:  # the intent goes to the locked S3 bucket first (LLD 8.6)
            s3 = await open_s3(settings)
            stack.push_async_callback(s3.aclose)
            ledger = DurableIntentLedger(
                S3Ledger(
                    s3,
                    settings.ledger_bucket,
                    mode=settings.ledger_lock_mode,
                    keep_days=settings.ledger_retention_days,
                )  # fmt: skip
            )
        inbox, app = PgInbox(app_pool), PgTxRunner(app_pool)
        handlers: dict[str, object] = {
            TENDER_CONSUMER: TenderQueueHandler(
                inbox,
                app,
                PgTxRunner(activity),
                index,
                starter,
                dlq,
                dr_mode=dr,
                soak_days=soak,
                ledger=ledger,
            ),
            IAM_CONSUMER: IamPurgeHandler(
                inbox, app, starter, dlq, dr_mode=dr, soak_days=soak, ledger=ledger
            ),
        }
        for name, url in urls.items():
            if not url:
                continue
            consumer = _consumer(url, handlers[name], settings, dlq)
            running.consumers.append(consumer)
            running._tasks.append(asyncio.create_task(consumer.start()))  # noqa: SLF001
            running.probes[f"queue_{name}"] = queue_probe(url, settings)
        running.probes["temporal"] = starter.check
    except BaseException:
        await running.aclose()
        raise
    return running
