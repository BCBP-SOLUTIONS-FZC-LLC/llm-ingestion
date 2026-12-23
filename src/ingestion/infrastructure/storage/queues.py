"""A queue's dead-letter queue, for the drain of sweep J3 (LLD 13.4): receive, redrive, delete.

A message is deleted only after the action it caused has committed; one that stays is made
visible again at once so the next pass (or an operator) sees it. Bodies and attributes are
handed on as received: a redrive sends the original body to the source queue.
"""

from __future__ import annotations

from contextlib import AsyncExitStack
from typing import Any

import aioboto3

from ingestion.application.ports import DeadLetter

_FORWARDED = {"DLQReason", "OriginalQueue", "FailedAt", "ConsumerName"}  # set by the forwarder


class SqsDeadLetters:
    """The ``DeadLetters`` port over one source queue and its dead-letter queue."""

    def __init__(self, client: Any, source_url: str, dlq_url: str, stack: AsyncExitStack) -> None:
        """Built by ``open_dead_letters``."""
        self._c, self._source, self._dlq, self._stack = client, source_url, dlq_url, stack

    async def receive(self, max_messages: int = 10) -> list[DeadLetter]:
        """Up to ``max_messages`` messages with their string attributes."""
        r = await self._c.receive_message(
            QueueUrl=self._dlq, MaxNumberOfMessages=min(max_messages, 10), WaitTimeSeconds=1,
            MessageAttributeNames=["All"], VisibilityTimeout=60,
        )  # fmt: skip
        return [
            DeadLetter(
                m["ReceiptHandle"],
                m["Body"],
                {
                    k: v.get("StringValue", "")
                    for k, v in (m.get("MessageAttributes") or {}).items()
                },
            )  # fmt: skip
            for m in r.get("Messages", [])
        ]

    async def redrive(self, m: DeadLetter) -> None:
        """Send the original body back to the source queue, then delete the dead letter."""
        attrs = {
            k: {"DataType": "String", "StringValue": v}
            for k, v in m.attributes.items()
            if k not in _FORWARDED and v
        }
        await self._c.send_message(
            QueueUrl=self._source, MessageBody=m.body, MessageAttributes=attrs
        )
        await self.delete(m)

    async def delete(self, m: DeadLetter) -> None:
        """Remove the message from the dead-letter queue."""
        await self._c.delete_message(QueueUrl=self._dlq, ReceiptHandle=m.receipt)

    async def release(self, m: DeadLetter) -> None:
        """Leave it for the next pass: visible again at once."""
        await self._c.change_message_visibility(
            QueueUrl=self._dlq, ReceiptHandle=m.receipt, VisibilityTimeout=0
        )

    async def aclose(self) -> None:
        """Close the client."""
        await self._stack.aclose()


async def open_dead_letters(
    source_url: str, region: str | None, endpoint_url: str | None
) -> SqsDeadLetters:
    """Resolve the source queue's DLQ from its redrive policy and open a client on it."""
    stack = AsyncExitStack()
    sqs = await stack.enter_async_context(
        aioboto3.Session(region_name=region).client("sqs", endpoint_url=endpoint_url)
    )
    import json

    attrs = await sqs.get_queue_attributes(QueueUrl=source_url, AttributeNames=["RedrivePolicy"])
    arn = json.loads(attrs["Attributes"]["RedrivePolicy"])["deadLetterTargetArn"]
    dlq = (await sqs.get_queue_url(QueueName=arn.rsplit(":", 1)[-1]))["QueueUrl"]
    return SqsDeadLetters(sqs, source_url, dlq, stack)
