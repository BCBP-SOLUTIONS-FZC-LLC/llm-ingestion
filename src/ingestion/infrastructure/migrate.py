"""Migration wiring (LLD 4.7): a pre-deploy Job, never on boot; DDL connects direct to Postgres.

The Job reads ``MIGRATION_DATABASE_URL`` through ``pgcommon.migration_dsn_from_env_strict`` (never
the application DSN, which addresses PgBouncer); its logs go through ``fastapicommon`` (DEP-8).

Our tables, the outbox, the inbox and both ledgers live in schema ``ingestion`` of ``llm_corpus``:
the DSN carries ``search_path=ingestion`` so eventcommon's fixed table names and pgcommon's ledger
land there and never meet R&G's ``public`` ones (verified against a database holding R&G's).
Order: eventcommon schemas first (a migration may grant on them), then the numbered set.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from eventcommon.inbox import apply_schema as apply_inbox_schema
from eventcommon.outbox import apply_schema as apply_outbox_schema
from fastapicommon.logging import get_logger
from pgcommon import Config, Pool, migration_dsn_from_env_strict, run_in_tx
from pgcommon.logger import StructlogLogger
from pgcommon.migrate import Runner

SCHEMA = "ingestion"
MIGRATIONS = Path(__file__).resolve().parents[3] / "migrations" / "corpus"


def with_search_path(dsn: str) -> str:
    """Pin ``search_path`` to the ingestion schema on a URL DSN."""
    sep = "&" if "?" in dsn else "?"
    return f"{dsn}{sep}options=-csearch_path%3D{SCHEMA}"


async def _create_schema(tx: Any) -> None:
    await tx.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")


async def migrate(admin_dsn: str, migrations: Path = MIGRATIONS) -> None:
    """Create the schema if missing, apply the library schemas, then the numbered migrations."""
    dsn = with_search_path(admin_dsn)
    pool = await Pool.create(Config(dsn=dsn, max_conns=1, min_conns=1))
    try:
        await run_in_tx(pool, _create_schema)
        await apply_outbox_schema(pool)
        await apply_inbox_schema(pool)
    finally:
        await pool.drain_and_close()
    await Runner(dsn, migrations, logger=StructlogLogger(get_logger("pgcommon.migrate"))).up()


if __name__ == "__main__":
    asyncio.run(migrate(migration_dsn_from_env_strict()))
