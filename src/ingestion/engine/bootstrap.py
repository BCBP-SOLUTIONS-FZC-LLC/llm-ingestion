"""Composition root of the engine (LLD 9.2): the one place ``engine`` imports ``infrastructure``.

Builds the worker role's pool and the stores' adapters from configuration. The pool is opened as
``ing_activity_login`` (LLD 3.3); the caller closes it with ``aclose``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from pgcommon import Pool

from ingestion.engine.context import EngineContext
from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.observability.metrics import PrometheusObserver
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.erase import PgVersionErase
from ingestion.infrastructure.postgres.holds import PgHolds
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.tx import PgTxRunner
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.qdrant.adapter import open_index
from ingestion.infrastructure.rg_client import RgClient


@dataclass
class Engine:
    """The context plus what must be closed."""

    context: EngineContext
    _pool: Pool
    _close_qdrant: Callable[[], Awaitable[None]]
    _rg: RgClient

    async def aclose(self) -> None:
        """Close the pool, the Qdrant client and the R&G client."""
        await self._pool.drain_and_close()
        await self._close_qdrant()
        await self._rg.aclose()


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
    ctx = EngineContext(
        PgTxRunner(pool), PgVersions(), PgHolds(), PgIntake(), PgVersionErase(),
        index, PgOutbox(), rg, PrometheusObserver(),
    )  # fmt: skip
    return Engine(ctx, pool, close_qdrant, rg)
