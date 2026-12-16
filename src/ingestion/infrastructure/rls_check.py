"""Row-security probe (LLD 4.4, 18.5): every tenant table forces RLS and has a policy.

Exempt by design (RLS-4): ids-only and library tables. Partitions are checked too: a query through
the parent applies only the parent's policy, but a query that names a partition applies the
partition's own, so a partition without row security is a way round the parent's.
Run with ``python -m ingestion.infrastructure.rls_check`` against a migrated database.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapicommon.logging import get_logger
from pgcommon import Config, Pool, migration_dsn_from_env_strict, run_in_tx

log = get_logger(__name__)

EXEMPT = frozenset(
    {
        "tenant_registry",
        "processed_events",
        "outbox_events",
        "outbox_dead_letters",
        "outbox_migrations",
        "inbox_migrations",
        "pgcommon_migrations",
    }
)

_SQL = """
SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity,
       EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS has_policy
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'ingestion' AND c.relkind IN ('r', 'p')
ORDER BY c.relname
"""


def problems_from(rows: list[Any]) -> list[str]:
    """Pure rule over the catalogue rows: what is wrong with them."""
    found: list[str] = []
    for r in rows:
        if r["relname"] in EXEMPT:
            continue
        if not r["relrowsecurity"]:
            found.append(f"{r['relname']}: row security not enabled")
        if not r["relforcerowsecurity"]:
            found.append(f"{r['relname']}: row security not forced")
        if not r["has_policy"]:
            found.append(f"{r['relname']}: no policy")
    return found


async def problems(pool: Pool) -> list[str]:
    """Read the catalogue through ``pool`` and return the problems (empty: clean)."""

    async def _read(tx: Any) -> list[Any]:
        return list(await tx.fetch(_SQL))

    return problems_from(await run_in_tx(pool, _read, read_only=True))


async def _main() -> int:
    pool = await Pool.create(Config(dsn=migration_dsn_from_env_strict(), max_conns=1, min_conns=1))
    try:
        found = await problems(pool)
    finally:
        await pool.drain_and_close()
    for line in found:
        log.error("rls_check_problem", problem=line)
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main()))
