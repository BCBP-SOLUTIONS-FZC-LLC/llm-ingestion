"""A0.4: pool start-up checks against a real PgBouncer in transaction mode and real Postgres."""

from __future__ import annotations

import os
import uuid

import pytest
from pgcommon import Pool

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.pools import create_pool, pool_config, probe_tenant_binding
from tests.support_db import Db

pytestmark = pytest.mark.integration
BOUNCER_PORT = os.environ.get("ING_PGBOUNCER_PORT", "25536")


def _settings(**kw: object) -> Settings:
    return Settings(_env_file=None, environment="test", **kw)  # type: ignore[call-arg]


def _bouncer_dsn(db: Db, role: str) -> str:
    return db.dsn(role).replace(":25435/", f":{BOUNCER_PORT}/")


@pytest.mark.parametrize("role", ["ing_app_login", "ing_activity_login"])
async def test_a_pool_behind_the_real_pgbouncer_starts_and_does_not_leak(db: Db, role: str) -> None:
    pool = await create_pool(_bouncer_dsn(db, role), "t", _settings())
    await pool.drain_and_close()


async def test_the_probe_catches_a_tenant_pinned_to_the_session(db: Db) -> None:
    """A DSN that pins ``app.tenant_id`` as a startup option leaves it on every connection, and
    it survives the driver's reset on release. The probe must see it and refuse the pool.

    (A plain session-wide ``SET`` inside the pool is scrubbed by asyncpg's reset on release, so
    it cannot be used to show the probe has teeth; checked by hand against the real PgBouncer.)
    """
    s = _settings()
    dsn = db.dsn("ing_app_login") + "?options=-capp.tenant_id%3D" + str(uuid.uuid4())
    pool = await Pool.create(pool_config(dsn, "pinned", s))
    try:
        with pytest.raises(ConfigError, match="probe failed"):
            await probe_tenant_binding(pool, s.pg_max_conns)
    finally:
        await pool.drain_and_close()


async def test_a_bad_pool_mode_setting_refuses_to_build_a_pool(db: Db) -> None:
    with pytest.raises(ConfigError, match="PG_BOUNCER_MODE"):
        await create_pool(
            _bouncer_dsn(db, "ing_app_login"), "t", _settings(pg_bouncer_mode="false")
        )
