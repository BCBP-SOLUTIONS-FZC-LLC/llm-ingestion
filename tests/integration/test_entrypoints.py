"""The two ``python -m`` entrypoints that talk to a database, run as ``__main__`` on the real stack.

``migrate`` is the pre-deploy Job (LLD 17.1) and ``rls_check`` the row-security probe (LLD 4.4,
18.5). Both read ``MIGRATION_DATABASE_URL`` through pgcommon. They run in a worker thread because
each calls ``asyncio.run``.
"""

from __future__ import annotations

import asyncio
import runpy

import pytest

from ingestion.infrastructure import rls_check
from tests.support_db import create_db, drop_db

pytestmark = pytest.mark.integration


def _run(module: str) -> int:
    try:
        runpy.run_module(module, run_name="__main__")
    except SystemExit as stop:
        return int(stop.code or 0)
    return 0


async def test_migrate_as_a_job_is_idempotent_and_the_rls_probe_passes_on_a_clean_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    d = await create_db()
    try:
        monkeypatch.setenv("MIGRATION_DATABASE_URL", d.dsn())
        assert await asyncio.to_thread(_run, "ingestion.infrastructure.migrate") == 0
        assert await asyncio.to_thread(_run, "ingestion.infrastructure.rls_check") == 0
    finally:
        await drop_db(d)


async def test_the_rls_probe_exits_non_zero_for_a_tenant_table_without_row_security(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    d = await create_db()
    try:
        c = await d.connect()
        try:
            await c.execute("CREATE TABLE ingestion.leaky (tenant_id uuid NOT NULL, note text)")
        finally:
            await c.close()
        monkeypatch.setenv("MIGRATION_DATABASE_URL", d.dsn())
        assert await rls_check._main() == 1  # noqa: SLF001
    finally:
        await drop_db(d)
