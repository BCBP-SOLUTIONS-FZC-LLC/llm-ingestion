"""The outbox relay (A1.8, LLD 11.2, 11.6, 17.2): ``eventcommon.outbox.Runner`` over SNS.

Every payload is validated against ``schemas/events/<type>.json`` before it is published; an
invalid one is refused (it is never sent, and the outbox counts the attempt and dead-letters it, so
it shows in ``outbox_dead_letters`` for an operator). The schemas are the repository's own contract
files (``api/asyncapi.yaml`` is their source, LLD 11.6): the image carries them next to the code.

``DR_MODE`` (ID-24, LLD 17.8): the relay publishes nothing and does not even open an SNS client, so
a restored outbox cannot re-send what was already published; the rows wait.
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import jsonschema
from eventcommon import Envelope
from eventcommon.codec import Codec, GlueCodecConfig, new_glue_codec
from eventcommon.errors import BatchError, BatchFailure
from eventcommon.outbox import Runner, RunnerConfig
from eventcommon.publisher import SNSConfig, SNSPublisher
from fastapicommon.logging import get_logger
from pgcommon import Pool

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.runtime_aws import aws_endpoint
from ingestion.infrastructure.storage.glue import GlueAdapter

log = get_logger(__name__)
PUBLISHED = (
    "DocumentReceived", "DocumentIndexed", "DocumentQuarantined", "DocumentSuperseded",
    "DocumentVisibilityChanged", "DocumentPurged",
)  # fmt: skip
SCHEMAS = Path(__file__).resolve().parents[3] / "schemas" / "events"
_SNAKE = re.compile(r"(?<!^)(?=[A-Z])")


class SchemaRefused(ValueError):
    """The payload does not match the type's schema, or the type has none."""


class Schemas:
    """The published types' JSON Schemas, read once."""

    def __init__(self, folder: Path = SCHEMAS) -> None:
        """Read every ``*.json`` of ``folder`` keyed by its ``title`` (the wire type)."""
        self.by_type: dict[str, dict[str, Any]] = {}
        for f in sorted(folder.glob("*.json")):
            doc = json.loads(f.read_text())
            self.by_type[str(doc["title"])] = doc
        if not self.by_type:
            raise ConfigError(f"no event schemas under {folder}")

    def definitions(self, types: list[str]) -> dict[str, str]:
        """Schema text by type, the form the Glue codec registers and looks up."""
        return {t: json.dumps(self.by_type[t], sort_keys=True) for t in types}

    def validate(self, event_type: str, data: Any) -> None:
        """Raise ``SchemaRefused`` unless ``data`` is a valid payload of ``event_type``."""
        schema = self.by_type.get(event_type)
        if schema is None:
            raise SchemaRefused("no schema for this event type")
        try:
            jsonschema.validate(data, schema, format_checker=jsonschema.FormatChecker())
        except jsonschema.ValidationError as exc:
            raise SchemaRefused(f"payload does not match {event_type}: {exc.validator}") from None


class ValidatingPublisher:
    """A ``Publisher`` that refuses a payload before it reaches ``inner``."""

    def __init__(self, inner: Any, schemas: Schemas) -> None:
        """``inner`` is the SNS publisher (or any ``Publisher``)."""
        self._inner, self._schemas = inner, schemas

    async def publish(self, env: Envelope[Any]) -> None:
        """Validate, then publish one envelope."""
        self._schemas.validate(env.type, env.data)
        await self._inner.publish(env)

    async def publish_batch(self, envs: list[Envelope[Any]]) -> None:
        """Publish the valid ones in one call; fail the invalid ones, by id, as not retryable."""
        good: list[Envelope[Any]] = []
        bad: list[BatchFailure] = []
        for e in envs:
            try:
                self._schemas.validate(e.type, e.data)
                good.append(e)
            except SchemaRefused as exc:
                bad.append(BatchFailure(e.id, "SchemaRefused", str(exc), retryable=False))
        if good:
            try:
                await self._inner.publish_batch(good)
            except BatchError as exc:
                bad.extend(exc.failures)
        if bad:
            raise BatchError(bad, prefix="outbox")

    async def close(self) -> None:
        """Close what the inner publisher opened."""
        await self._inner.close()


async def build_codec(settings: Settings, schemas: Schemas, types: list[str]) -> Codec | None:
    """The Glue framing of LLD 11.2 when ``GLUE_REGISTRY_NAME`` is set; plain JSON otherwise.

    ``eventcommon`` ships the framing (``GlueCodec``); this repository supplies the registry
    lookup (``GlueAdapter``, the AWS SDK's home). It fails at start-up naming a type that is not
    registered or not AVAILABLE: schemas are registered by the platform's pipeline, not here.
    """
    if not settings.glue_registry_name:
        return None
    async with GlueAdapter(settings.aws_region, aws_endpoint()) as glue:
        return await new_glue_codec(
            glue, GlueCodecConfig(settings.glue_registry_name, schemas.definitions(types))
        )


class Relay:
    """The running relay: ``aclose`` stops it and closes the publisher."""

    def __init__(self, runner: Runner, publisher: ValidatingPublisher) -> None:
        """Start the runner as a task."""
        self._runner, self._publisher = runner, publisher
        self._task = asyncio.create_task(runner.start())

    async def aclose(self) -> None:
        """Stop the runner (its claimed batch finishes), then close the publisher."""
        await self._runner.stop()
        await self._task
        await self._publisher.close()


async def start_relay(settings: Settings, pool: Pool, **overrides: Any) -> Relay | None:
    """Start the relay, or do nothing: no topic set, or ``DR_MODE`` on (publishes nothing).

    ``overrides`` set ``RunnerConfig`` fields (the poll interval and backoffs, in tests).
    """
    if settings.dr_mode:
        log.warning("relay_off_in_dr_mode")
        return None
    if not settings.document_events_topic_arn:
        return None
    schemas = Schemas()
    codec = await build_codec(settings, schemas, list(PUBLISHED))
    sns = SNSPublisher(
        SNSConfig(settings.document_events_topic_arn, settings.aws_region, aws_endpoint()),
        codec=codec,
    )
    publisher = ValidatingPublisher(sns, schemas)
    outbox = Runner(RunnerConfig(pool=pool, publisher=publisher, **overrides))
    return Relay(outbox, publisher)
