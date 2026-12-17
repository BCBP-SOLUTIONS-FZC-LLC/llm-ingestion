"""LLD 9.2: the engine's composition root builds its stores from settings on the real stack.

The workers (parked) call ``build`` once and close it with ``aclose``; this is that path, as the
worker role, against real Postgres behind PgBouncer, real Qdrant and R&G's real service.
"""

from __future__ import annotations

import uuid

import pytest

from ingestion.engine import Gone, version_state
from ingestion.engine.bootstrap import build
from ingestion.infrastructure.config import ConfigError, Settings
from tests.support_db import create_db, drop_db
from tests.support_stack import BOUNCER, QDRANT, RG_URL

pytestmark = pytest.mark.integration


async def test_the_engine_opens_real_stores_reads_a_version_and_closes() -> None:
    d = await create_db()
    try:
        dsn = d.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/")
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None,
            environment="test",
            database_url=dsn,
            qdrant_url=QDRANT,
            rg_base_url=RG_URL,
        )
        engine = await build(settings)
        try:
            with pytest.raises(Gone):  # a real read as the worker role: no such version
                await version_state(engine.context, uuid.uuid4(), uuid.uuid4())
        finally:
            await engine.aclose()
    finally:
        await drop_db(d)


async def test_the_engine_refuses_to_build_without_its_addresses() -> None:
    with pytest.raises(ConfigError, match="DATABASE_URL, QDRANT_URL and RG_BASE_URL"):
        await build(Settings(_env_file=None, environment="test"))  # type: ignore[call-arg]
