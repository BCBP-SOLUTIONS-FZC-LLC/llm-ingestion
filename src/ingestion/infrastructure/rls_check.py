"""Row-security probe (LLD 4.4, 18.5, RLS-8): every tenant table forces RLS, uniform policy.

Exempt by design (RLS-4): ids-only and library tables. Partitions are checked too: a query through
the parent applies only the parent's policy, but a query that names a partition applies the
partition's own, so a partition without row security is a way round the parent's, and a partition
that a runtime role can reach directly is a way round it too.
The probe is not part of ``make rls-check`` (that target is a grep and needs no database). It runs
in ``tests/isolation`` and by hand: ``python -m ingestion.infrastructure.rls_check`` against a
migrated database.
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

# The uniform policy of LLD 4.4 as ``pg_get_expr`` prints it, for both USING and WITH CHECK.
POLICY_EXPR = "(tenant_id = (NULLIF(current_setting('app.tenant_id'::text, true), ''::text))::uuid)"
RUNTIME_ROLES = ("ing_app", "ing_activity", "rag_app", "rag_activity", "public")
PRIVILEGES = "SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN"

_SQL = """
SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity, c.relispartition,
       EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS has_policy,
       COALESCE((SELECT bool_and(pg_get_expr(p.polqual, p.polrelid) = $1
                                 AND pg_get_expr(p.polwithcheck, p.polrelid) = $1)
                 FROM pg_policy p WHERE p.polrelid = c.oid), false) AS policy_ok,
       ARRAY(SELECT r FROM unnest($2::text[]) AS r
             WHERE c.relispartition AND has_table_privilege(r, c.oid, $3)) AS runtime_grants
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
        elif not r.get("policy_ok", True):
            found.append(f"{r['relname']}: policy is not the uniform tenant policy")
        for role in r.get("runtime_grants", []):
            found.append(f"{r['relname']}: partition reachable by {role}")
    return found


async def problems(pool: Pool) -> list[str]:
    """Read the catalogue through ``pool`` and return the problems (empty: clean)."""

    async def _read(tx: Any) -> list[Any]:
        return list(await tx.fetch(_SQL, POLICY_EXPR, list(RUNTIME_ROLES), PRIVILEGES))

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
