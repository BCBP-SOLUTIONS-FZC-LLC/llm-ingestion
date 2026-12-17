"""The working copy of the erasure ledger and the tenant registry's purge flip (LLD 8.2 to 8.6)."""

from __future__ import annotations

from uuid import UUID, uuid4

from ingestion.application.ports import Tx


async def write_intent(tx: Tx, tenant_id: UUID, scope: str, target_id: UUID) -> tuple[bool, str]:
    """Insert the intent once per ``(scope, target_id)``; returns (created, current status)."""
    tag = await tx.execute(
        "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id) "
        "VALUES ($1, $2, $3::ingestion.erasure_scope, $4) "
        "ON CONFLICT (scope, target_id) DO NOTHING",
        uuid4(), tenant_id, scope, target_id,
    )  # fmt: skip
    status = await tx.fetchval(
        "SELECT status::text FROM ingestion.erasure_ledger "
        "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
        scope, target_id,
    )  # fmt: skip
    return tag == "INSERT 0 1", str(status)


async def mark_tenant_purging(tx: Tx, tenant_id: UUID) -> None:
    """Flip the registry so every consumer refuses the tenant from now on (LLD 8.4).

    ``purged`` stays ``purged``; a tenant never goes back (ID-19).
    """
    await tx.execute(
        "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging') "
        "ON CONFLICT (tenant_id) DO UPDATE SET status = 'purging', changed_at = now() "
        "WHERE ingestion.tenant_registry.status = 'active'",
        tenant_id,
    )


async def complete(tx: Tx, scope: str, target_id: UUID, counts: str) -> bool:
    """Close the row once; a repeat returns False so it writes no second event (LLD 8.2)."""
    row = await tx.fetchrow(
        "UPDATE ingestion.erasure_ledger SET status = 'completed', completed_at = now(), "
        "counts = $3::jsonb WHERE scope = $1::ingestion.erasure_scope AND target_id = $2 "
        "AND status <> 'completed' RETURNING ledger_id",
        scope, target_id, counts,
    )  # fmt: skip
    return row is not None


class PgLedger:
    """The ``Ledger`` port over this module."""

    write_intent = staticmethod(write_intent)
    mark_tenant_purging = staticmethod(mark_tenant_purging)
    complete = staticmethod(complete)
