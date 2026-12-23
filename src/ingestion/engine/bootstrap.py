"""Composition root of the engine (LLD 9.2): the one place ``engine`` imports ``infrastructure``.

Builds the worker role's pool and the stores' adapters from configuration. The pool is opened as
``ing_activity_login`` (LLD 3.3); the caller closes it with ``aclose``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from pgcommon import Pool
from valkey.asyncio import Valkey

from ingestion.application.parse import ParseSettings
from ingestion.domain.tokens import upper_bound_tokens
from ingestion.engine.context import EngineContext, Limits, StageConfig
from ingestion.infrastructure.cache import ValkeyCaches
from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.decrypt import open_decryptor
from ingestion.infrastructure.gateway_client import GatewayClient
from ingestion.infrastructure.iam_client import IamClient
from ingestion.infrastructure.observability.metrics import PrometheusObserver
from ingestion.infrastructure.ocr_client import GatewayOcrClient
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.engine_repo import PgEngineQueries, PgSweepQueries
from ingestion.infrastructure.postgres.erase import PgTenderErase, PgVersionErase
from ingestion.infrastructure.postgres.holds import PgHolds
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.roles import PgRoles
from ingestion.infrastructure.postgres.tx import PgTxRunner
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.profiles import FileProfileCatalogue
from ingestion.infrastructure.qdrant.adapter import open_index
from ingestion.infrastructure.rg_client import RgClient
from ingestion.infrastructure.runtime_aws import aws_endpoint
from ingestion.infrastructure.sandbox import Limits as SandboxLimits
from ingestion.infrastructure.sandbox_parser import SandboxParser
from ingestion.infrastructure.storage.ledger import S3Ledger
from ingestion.infrastructure.storage.queues import open_dead_letters
from ingestion.infrastructure.storage.s3 import open_s3
from ingestion.infrastructure.storage.working import WorkingBucket

IAM_TIMEOUT_S = 5.0  # LLD 9.2: the IAM call of `erase_should_proceed`


@dataclass
class Engine:
    """The context plus what must be closed."""

    context: EngineContext
    _pool: Pool
    _close_qdrant: Callable[[], Awaitable[None]]
    _rg: RgClient
    _iam: IamClient | None = None
    _closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list)

    async def aclose(self) -> None:
        """Close the pool, the Qdrant, R&G, IAM, S3 and Valkey clients."""
        await self._pool.drain_and_close()
        await self._close_qdrant()
        await self._rg.aclose()
        if self._iam is not None:
            await self._iam.aclose()
        for close in self._closers:
            await close()


async def build(settings: Settings) -> Engine:
    """Open the stores named by ``settings``; refuses to start without them (CFG-1).

    The observer registers the engine's Tier 3 collectors on the platform registry, so a process
    that wants them calls ``fastapicommon``'s ``init_metrics`` first (with its own identity: the
    prefix follows it). Without that the observer reports nothing and the engine works as before.
    """
    if not settings.database_url or not settings.qdrant_url or not settings.rg_base_url:
        raise ConfigError(
            "DATABASE_URL, QDRANT_URL and RG_BASE_URL are required to build the engine"
        )
    pool = await create_pool(settings.database_url, "engine", settings)
    index, close_qdrant = open_index(settings.qdrant_url, settings.qdrant_timeout_s)
    rg = RgClient(settings.rg_base_url, settings.rg_timeout_s)
    iam = IamClient(settings.iam_base_url, IAM_TIMEOUT_S) if settings.iam_base_url else None
    closers: list[Callable[[], Awaitable[None]]] = []
    objects = caches = durable = starter = dead_letters = sources = None
    source_bucket: str | None = None
    if settings.s3_bucket or settings.ledger_bucket:
        s3 = await open_s3(settings)
        closers.append(s3.aclose)
        sources, source_bucket = s3, settings.source_bucket or settings.s3_bucket
        if settings.s3_bucket:
            objects = WorkingBucket(s3, settings.s3_bucket)
        if settings.ledger_bucket:
            durable = S3Ledger(
                s3, settings.ledger_bucket, mode=settings.ledger_lock_mode,
                keep_days=settings.ledger_retention_days,
            )  # fmt: skip
    if settings.valkey_url:
        valkey = Valkey.from_url(settings.valkey_url)
        caches = ValkeyCaches(valkey)
        closers.append(caches.aclose)
    if settings.temporal_address:
        from ingestion.infrastructure.temporal import open_starter  # noqa: PLC0415 - lazy: the
        # engine is imported by the workers, which already have temporalio; a pod that sets no
        # address never loads the client.

        starter = await open_starter(settings)
    if settings.tender_queue_url:
        dead_letters = await open_dead_letters(
            settings.tender_queue_url, settings.aws_region, aws_endpoint()
        )
        closers.append(dead_letters.aclose)
    limits = Limits(
        settings.workflow_bound_s, settings.hold_liveness_bound_s,
        float(settings.cancel_ack_timeout_s), settings.sweep_j2_interval_s, settings.dr_mode,
        settings.tenant_purge_soak_days * 86_400,
    )  # fmt: skip
    decryptor = parser = ocr = embedder = profiles = stages = None
    if settings.openbao_addr:
        decryptor = open_decryptor(settings)
        closers.append(decryptor.aclose)
    parser = SandboxParser(
        SandboxLimits(
            settings.parse_max_pages, settings.parse_max_decompressed_bytes,
            float(settings.parse_max_expansion_ratio), settings.parse_max_child_seconds,
            settings.parse_child_memory_bytes, settings.parse_max_output_bytes,
        ),
        ocr_dpi=settings.parse_ocr_dpi, ocr_max_pixels=settings.parse_ocr_max_pixels,
        near_empty_chars=settings.parse_near_empty_chars,
    )  # fmt: skip
    if settings.gateway_base_url:
        ocr_client = GatewayOcrClient(
            settings.gateway_base_url, settings.ocr_path, float(settings.ocr_timeout_s)
        )
        embed_client = GatewayClient(
            settings.gateway_base_url, settings.embed_path, float(settings.embed_timeout_s)
        )
        ocr, embedder = ocr_client, embed_client
        closers += [ocr_client.aclose, embed_client.aclose]
    if settings.embedding_profiles_file:
        profiles = FileProfileCatalogue(settings.embedding_profiles_file)
    stages = StageConfig(
        ParseSettings(
            settings.parse_ocr_model_version, settings.parse_ocr_dpi,
            settings.parse_ocr_max_pixels, settings.ocr_attempts,
            settings.parse_ocr_heartbeat_s, settings.parse_max_unreadable_page_ratio,
            settings.parse_near_empty_chars,
        ),
        settings.embed_batch_size, settings.embed_attempts,
        chunk_max_tokens=settings.chunk_max_tokens,
        max_source_bytes=settings.parse_max_decompressed_bytes,
    )  # fmt: skip
    ctx = EngineContext(
        PgTxRunner(pool), PgVersions(), PgHolds(), PgIntake(), PgVersionErase(),
        index, PgOutbox(), rg, PrometheusObserver(), PgEngineQueries(), iam,
        PgChunks(), PgIntents(), PgTenderErase(), objects, caches, durable, starter,
        PgSweepQueries(), dead_letters, PgRoles(), limits,
        sources, source_bucket, decryptor, parser, ocr, embedder, profiles, upper_bound_tokens,
        stages,
    )  # fmt: skip
    return Engine(ctx, pool, close_qdrant, rg, iam, closers)
