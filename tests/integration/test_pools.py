"""LLD 17.1: a pool that fails its start-up probe is closed, not leaked."""

from __future__ import annotations

import asyncio

import pytest

from ingestion.infrastructure import pools
from ingestion.infrastructure.config import ConfigError, Settings
from tests.support_db import create_db, drop_db

pytestmark = pytest.mark.integration


async def test_a_failed_probe_closes_the_pool_it_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    d = await create_db()
    try:

        async def failing(pool, size):  # type: ignore[no-untyped-def]
            raise ConfigError("probe failed")

        monkeypatch.setattr(pools, "probe_tenant_binding", failing)
        dsn = d.dsn("ing_app_login")  # direct: PgBouncer would keep its own idle server connection
        with pytest.raises(ConfigError, match="probe failed"):
            await pools.create_pool(dsn, "leak", Settings(_env_file=None, environment="test"))  # type: ignore[call-arg]
        await asyncio.sleep(0.5)
        c = await d.connect()
        try:
            open_ = await c.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND usename = 'ing_app_login'",
                d.name,
            )
        finally:
            await c.close()
        assert open_ == 0, "the pool was drained, not left holding connections"
    finally:
        await drop_db(d)
