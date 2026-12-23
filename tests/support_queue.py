"""floci's SQS and SNS as a consumer test sees them: a fresh queue per test, subscribed to the real
topic with raw delivery, a dead-letter queue behind it, and the real consumer running on it.

The producer is ``eventcommon``'s own ``SNSPublisher`` (it sets the ``TenantID`` attribute and the
envelope the way Tender's does); nothing here parses or rewrites a message. floci is an emulator:
Built only, never Proven (``docs/build-tracker.md`` section 4b).
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import aioboto3
from eventcommon import Envelope, new_envelope
from eventcommon.consumer import DLQConfig, SQSConfig, SQSConsumer, SQSDLQPublisher
from eventcommon.publisher import SNSConfig, SNSPublisher

from tests.support_floci import ACCOUNT, REGION, URL

TOPICS = {name: f"arn:aws:sns:{REGION}:{ACCOUNT}:{name}" for name in (
    "tender.events", "iam.membership.events", "llm.document.events")}  # fmt: skip
MAX_RECEIVES = 5


def session() -> aioboto3.Session:
    return aioboto3.Session(region_name=REGION)


@dataclass
class Queue:
    name: str
    url: str
    arn: str
    dlq_url: str
    topic: str

    async def counts(self, url: str | None = None) -> tuple[int, int]:
        """(visible, in flight) of the queue, or of the queue named by ``url``."""
        async with session().client("sqs", endpoint_url=URL) as sqs:
            a = await sqs.get_queue_attributes(
                QueueUrl=url or self.url,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                ],
            )
        at = a["Attributes"]
        return int(at["ApproximateNumberOfMessages"]), int(
            at["ApproximateNumberOfMessagesNotVisible"]
        )

    async def dead_letters(self) -> list[dict[str, Any]]:
        """The messages in the dead-letter queue, with their attributes (they are consumed)."""
        out: list[dict[str, Any]] = []
        async with session().client("sqs", endpoint_url=URL) as sqs:
            for _ in range(3):
                r = await sqs.receive_message(
                    QueueUrl=self.dlq_url, MaxNumberOfMessages=10, WaitTimeSeconds=1,
                    MessageAttributeNames=["All"],
                )  # fmt: skip
                out += r.get("Messages", [])
        return out

    async def publish(self, env: Envelope[Any]) -> None:
        """Publish through SNS, as a producer does; the subscription delivers it here."""
        async with SNSPublisher(SNSConfig(TOPICS[self.topic], REGION, URL)) as p:
            await p.publish(env)


async def make_queue(topic: str = "tender.events", visibility_s: int = 2) -> Queue:
    name = f"test-{uuid.uuid4().hex[:10]}-q"
    async with (
        session().client("sqs", endpoint_url=URL) as sqs,
        session().client("sns", endpoint_url=URL) as sns,
    ):
        dlq = (await sqs.create_queue(QueueName=name + "-dlq"))["QueueUrl"]
        url = (await sqs.create_queue(QueueName=name))["QueueUrl"]
        arn = f"arn:aws:sqs:{REGION}:{ACCOUNT}:{name}"
        redrive = {"deadLetterTargetArn": arn + "-dlq", "maxReceiveCount": str(MAX_RECEIVES)}
        await sqs.set_queue_attributes(
            QueueUrl=url,
            Attributes={
                "RedrivePolicy": json.dumps(redrive),
                "VisibilityTimeout": str(visibility_s),
            },
        )
        await sns.subscribe(
            TopicArn=TOPICS[topic], Protocol="sqs", Endpoint=arn,
            Attributes={"RawMessageDelivery": "true"},
        )  # fmt: skip
    return Queue(name, url, arn, dlq, topic)


def envelope(
    type_: str, tenant: uuid.UUID, data: dict[str, Any], *, event_id: uuid.UUID | None = None
) -> Envelope[Any]:
    env = new_envelope(type_, "tender", data, tenant_id=str(tenant), trace_id="trace-x")
    if event_id is not None:
        env.id = str(event_id)
    return env


@asynccontextmanager
async def consuming(
    q: Queue, handler: Callable[[Envelope[Any]], Awaitable[None]]
) -> AsyncIterator[SQSConsumer]:
    """The real ``SQSConsumer`` on ``q`` with the real DLQ forwarder, until the block ends."""
    dlq = SQSDLQPublisher(DLQConfig(region=REGION, endpoint_url=URL, consumer_name="ingestion"))
    consumer = SQSConsumer(
        SQSConfig(queue_url=q.url, region=REGION, endpoint_url=URL, wait_seconds=1),
        handler,  # type: ignore[arg-type]
        dlq_publisher=dlq,
        max_receive_count=MAX_RECEIVES - 2,
        visibility_timeout=2,
        retry_backoff=1,
        max_retry_backoff=2,
        drain_timeout=2,
    )
    task = asyncio.create_task(consumer.start())
    try:
        yield consumer
    finally:
        await consumer.stop()
        await task
        await dlq.close()


async def until(check: Callable[[], Awaitable[bool]], seconds: float = 20.0) -> None:
    """Poll ``check`` until true or fail with a plain assertion."""
    end = asyncio.get_running_loop().time() + seconds
    while not await check():
        assert asyncio.get_running_loop().time() < end, "the condition did not come true in time"
        await asyncio.sleep(0.2)
