"""Apply R&G's corpus migrations to the local stack, as R&G does (dev bootstrap only).

R&G owns the shared roles and its own tables in ``llm_corpus``. Its migrations must run first
(LLD 4.7). Usage: ``RG_DIR=<checkout of R&G> python scripts/rg_migrate.py``. Order as in R&G's
``migrate_all``: eventcommon's outbox schema first (migration 0003 grants on it), then the set.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

from eventcommon.outbox import apply_schema
from pgcommon import Config, Pool
from pgcommon.migrate import Runner


async def apply(dsn: str, rg_dir: Path) -> None:
    """Apply the outbox schema and R&G's numbered corpus migrations on ``dsn``."""
    mig = rg_dir / "migrations" / "corpus"
    pool = await Pool.create(Config(dsn=dsn, max_conns=1, min_conns=1))
    try:
        await apply_schema(pool)
    finally:
        await pool.drain_and_close()
    await Runner(dsn, mig).up()


if __name__ == "__main__":
    asyncio.run(apply(os.environ["MIGRATION_DATABASE_URL"], Path(os.environ["RG_DIR"])))
