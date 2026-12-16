"""Real-Postgres fixtures: a fresh database per module on the local stack (`make stack-up`)."""

from __future__ import annotations

import importlib.util
import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import pytest_asyncio

from ingestion.infrastructure.migrate import migrate

ROOT = Path(__file__).resolve().parents[1]
ADMIN_DSN = os.environ.get(
    "MIGRATION_DATABASE_URL", "postgresql://ing_admin:devpassword@localhost:25435/llm_corpus"
)


def _rg_apply():  # type: ignore[no-untyped-def]
    spec = importlib.util.spec_from_file_location("rg_migrate", ROOT / "scripts" / "rg_migrate.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.apply


def _with_db(dsn: str, name: str, user: str | None = None) -> str:
    head, _, _ = dsn.rpartition("/")
    if user:
        scheme, _, rest = head.partition("://")
        _, _, hostpart = rest.rpartition("@")
        head = f"{scheme}://{user}:devpassword@{hostpart}"
    return f"{head}/{name}"


@dataclass
class Db:
    """One fresh, fully migrated ``llm_corpus``-shaped database."""

    name: str

    def dsn(self, role: str | None = None) -> str:
        """DSN of this database as ``role`` (a login role) or as the admin."""
        return _with_db(ADMIN_DSN, self.name, role)

    async def connect(self, role: str | None = None) -> asyncpg.Connection:
        """A direct connection as ``role`` (None: admin)."""
        return await asyncpg.connect(self.dsn(role))


async def create_db(apply_ours: bool = True) -> Db:
    """Create a database, apply R&G's migrations first, then ours (LLD 4.7)."""
    rg_dir = os.environ.get("RG_DIR")
    if not rg_dir:
        raise RuntimeError("RG_DIR must point at a checkout of R&G (its migrations run first)")
    name = "ing_t_" + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    db = Db(name)
    await _rg_apply()(db.dsn(), Path(rg_dir))
    if apply_ours:
        await migrate(db.dsn())
    return db


async def drop_db(db: Db) -> None:
    """Drop the database."""
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{db.name}" WITH (FORCE)')
    finally:
        await admin.close()


@pytest_asyncio.fixture(loop_scope="session", scope="module")
async def db() -> AsyncIterator[Db]:
    """A migrated database for one test module."""
    d = await create_db()
    try:
        yield d
    finally:
        await drop_db(d)
