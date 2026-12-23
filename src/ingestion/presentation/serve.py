"""The API process (LLD 17.1): ``uvicorn --factory ingestion.presentation.serve:build_app``.

Builds the app from the environment: the service role's pool behind PgBouncer, the store adapters
the routes use, and a ``/ready`` that probes every dependency whose address is set. Start-up
refuses to run when ``PG_BOUNCER_MODE`` is not ``true``, when a required setting is missing
outside a local environment, or when the tenant-binding probe fails.

The same process runs the queue consumers and the outbox relay of LLD 17.2 as tasks of the
lifespan (``infrastructure.runtime``), for every queue and topic whose address is set, and
``/ready`` probes each queue and Temporal. They are tested on floci, which stands in for
Platform's queue and topic (Built only).
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from uuid import UUID

from fastapi import FastAPI
from fastapicommon.health import create_health_router
from pgcommon import MetricsIdentity, pgmetrics_init_with_identity

from ingestion.application.ports import Tx
from ingestion.infrastructure import probes
from ingestion.infrastructure.config import ConfigError, Settings, assert_isolation_config
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.status import PgReindex, PgStatus
from ingestion.infrastructure.postgres.tx import PgTxRunner
from ingestion.infrastructure.relay import start_relay
from ingestion.infrastructure.runtime import start_consumers
from ingestion.presentation.main import create_app
from ingestion.presentation.readiness import Readiness


class PoolRunner:
    """The ``TxRunner`` the routes hold. The pool opens in the lifespan, after the app is built."""

    def __init__(self) -> None:
        """Not open: ``run`` refuses until the lifespan sets ``inner``."""
        self.inner: PgTxRunner | None = None

    async def run[T](self, tenant_id: UUID, fn: Callable[[Tx], Awaitable[T]]) -> T:
        """Run on the open pool, or fail loudly before it is open."""
        if self.inner is None:
            raise RuntimeError("the database pool is not open")
        return await self.inner.run(tenant_id, fn)


def _lifespan(
    settings: Settings, runner: PoolRunner, readiness: Readiness
) -> Callable[[FastAPI], AsyncIterator[None]]:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if not settings.database_url:
            raise ConfigError("DATABASE_URL is required to serve")
        if settings.enable_metrics:  # pgcommon's platform_db_* series, before the pool exists
            pgmetrics_init_with_identity(
                MetricsIdentity(
                    settings.observability_domain, settings.app_name, settings.environment
                )
            )
        async with AsyncExitStack() as stack:
            pool = await create_pool(settings.database_url, "api", settings)
            stack.push_async_callback(pool.drain_and_close)
            runner.inner = PgTxRunner(pool)
            running = await start_consumers(settings, pool)
            stack.push_async_callback(running.aclose)
            relay = await start_relay(settings, pool)
            if relay is not None:
                stack.push_async_callback(relay.aclose)
            readiness.probes = probes.for_settings(settings, pool) | running.probes
            yield

    return lifespan  # type: ignore[return-value]


def build_app(settings: Settings | None = None) -> FastAPI:
    """The API app. Raises ``ConfigError`` when ``PG_BOUNCER_MODE`` is not ``true``."""
    settings = settings or Settings()
    assert_isolation_config(settings)
    runner, readiness = PoolRunner(), Readiness()
    app = create_app(
        settings, runner, PgStatus(), PgReindex(), lifespan=_lifespan(settings, runner, readiness)
    )
    # Shadow the platform's check-less /ready: the same router, built with the check, is moved to
    # the front of the route list so it answers /health, /live and /ready first.
    app.include_router(create_health_router([readiness]))
    app.router.routes.insert(0, app.router.routes.pop())
    return app
