"""Postgres pools (LLD 14.1, 17.1, RLS-1, RLS-3): the one place a pool is built.

Every pool is behind PgBouncer in transaction mode, so the tenant is bound per transaction with
``set_config(..., true)`` by ``pgcommon``. Start-up runs a probe: bind a tenant in one transaction
and read the setting back in later ones across the whole pool; the service refuses to start if
any of them still sees it.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from typing import Any

from fastapicommon.context import get_request_context_or_none
from fastapicommon.logging import get_logger
from fastapicommon.telemetry import new_tracer
from pgcommon import (
    Config,
    ConfigWarning,
    GUCSet,
    Pool,
    config_from_env,
    guc_set_from_context,
    run_in_tx,
    with_guc_set,
)
from pgcommon.logger import StructlogLogger

from ingestion.infrastructure.config import ConfigError, Settings, assert_isolation_config


def request_guc_provider() -> GUCSet | None:
    """Tenant identity for the current request, else the scope bound by a consumer or sweep.

    ``None`` binds nothing, so row security (``NULLIF(..., '')``) matches no row.
    """
    context = get_request_context_or_none()
    if context is None or not (context.user_id or context.tenant_id):
        return guc_set_from_context()
    return GUCSet(
        user_id=context.user_id or "",
        tenant_id=context.tenant_id or "",
        tenant_roles=context.roles,
    )


# ``config_from_env`` also assembles a DSN from DATABASE_URL / PG_HOST / PG_USER ...; ours comes
# from Settings, so a warning about those variables is noise (R&G filters the same set).
_DSN_WARNING_KEYS = frozenset(
    {"DATABASE_URL", "PG_USER/PG_DBNAME", "PG_HOST", "PG_PORT", "PG_PASSWORD", "PG_SSLMODE"}
)
_warned: set[tuple[str, str]] = set()
log = get_logger(__name__)


def _log_warnings_once(warnings: list[ConfigWarning]) -> None:
    """The library asks for every warning to be logged at startup, once (a typo'd tuning value)."""
    for w in warnings:
        if w.key in _DSN_WARNING_KEYS or (w.key, w.reason) in _warned:
            continue
        _warned.add((w.key, w.reason))
        log.warning("pgcommon_config_warning", key=w.key, reason=w.reason)


def pool_config(dsn: str, name: str, settings: Settings, *, pgbouncer: bool = True) -> Config:
    """The ``Config`` of every pool this service opens. ``pgbouncer`` is False only in tests.

    The tuning (``PG_STATEMENT_TIMEOUT``, ``PG_LOCK_TIMEOUT``, ``PG_ACQUIRE_TIMEOUT``,
    ``PG_SLOW_QUERY_THRESHOLD``, ``PG_MAX_CONN_LIFETIME`` and the rest of the library's ``PG_*``
    variables) is read and validated by ``pgcommon.config_from_env``, which replaces a bad value
    with a safe default and a warning, as R&G's pools do (DEP-4). What stays ours, because it is a
    security or topology decision: the DSN, the pool name and size (``PG_MAX_CONNS`` must equal
    PgBouncer's pool size), PgBouncer mode (asserted as exactly ``true``) and the tenant provider.
    R&G also defaults ``lock_timeout`` to 5 s; we do not copy that, because the document lock of
    LLD 13.1 can wait longer than that under contention.
    """
    base, warnings = config_from_env()
    _log_warnings_once(warnings)
    return replace(
        base,
        dsn=dsn,
        pool_name=name,
        max_conns=settings.pg_max_conns,
        pgbouncer_mode=pgbouncer,
        guc_provider=request_guc_provider,
        # pgcommon's own logs and `db.query` spans go through fastapicommon like ours (LLD 15.4).
        logger=StructlogLogger(get_logger("pgcommon")),
        tracer=new_tracer("pgcommon"),
    )


async def probe_tenant_binding(pool: Pool, size: int) -> None:
    """RLS-3: a tenant bound in one transaction must not be visible in any later one.

    Binds a tenant through the library, then reads the setting back in ``size`` concurrent
    transactions so the reads spread over the pool. It also catches a setting left on a pooled
    server connection by anything else.
    """
    marker = uuid.uuid4()

    async def _bind(tx: Any) -> None:
        await tx.execute("SELECT 1")

    async def _read(tx: Any) -> str | None:
        await tx.execute("SELECT pg_sleep(0.05)")  # holds this connection so the reads spread out
        return await tx.fetchval("SELECT NULLIF(current_setting('app.tenant_id', true), '')")  # type: ignore[no-any-return]

    with with_guc_set(GUCSet(tenant_id=str(marker))):
        await run_in_tx(pool, _bind)
    seen = await asyncio.gather(*(run_in_tx(pool, _read) for _ in range(size)))
    if any(v is not None for v in seen):
        raise ConfigError(
            "tenant-binding probe failed: the tenant setting survived its transaction; "
            "the pool is not in transaction mode"
        )


async def create_pool(dsn: str, name: str, settings: Settings) -> Pool:
    """Build a pool, assert the mode setting, run the probe; refuse to return a leaking pool."""
    assert_isolation_config(settings)
    pool = await Pool.create(pool_config(dsn, name, settings))
    try:
        await probe_tenant_binding(pool, settings.pg_max_conns)
    except BaseException:
        await pool.drain_and_close()
        raise
    return pool
