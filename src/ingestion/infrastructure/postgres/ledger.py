"""The working copy of the erasure ledger and the tenant registry's purge flip (LLD 8.2 to 8.6)."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import LedgerEntry, Tx
from ingestion.domain.ledger import ledger_id


async def write_intent(tx: Tx, tenant_id: UUID, scope: str, target_id: UUID) -> tuple[bool, str]:
    """Insert the intent once per ``(scope, target_id)``; returns (created, current status)."""
    tag = await tx.execute(
        "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id) "
        "VALUES ($1, $2, $3::ingestion.erasure_scope, $4) "
        "ON CONFLICT (scope, target_id) DO NOTHING",
        ledger_id(scope, target_id), tenant_id, scope, target_id,
    )  # fmt: skip
    status = await tx.fetchval(
        "SELECT status::text FROM ingestion.erasure_ledger "
        "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
        scope, target_id,
    )  # fmt: skip
    return tag == "INSERT 0 1", str(status)


async def entry(tx: Tx, scope: str, target_id: UUID) -> LedgerEntry | None:
    """The row of ``(scope, target_id)`` for the bound tenant, or None."""
    row = await tx.fetchrow(
        "SELECT ledger_id, status::text, started_at, placement::text, counts::text "
        "FROM ingestion.erasure_ledger "
        "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
        scope, target_id,
    )  # fmt: skip
    return (
        None
        if row is None
        else LedgerEntry(UUID(str(row[0])), str(row[1]), row[2], str(row[3]), str(row[4]))
    )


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

    entry = staticmethod(entry)
    write_intent = staticmethod(write_intent)
    mark_tenant_purging = staticmethod(mark_tenant_purging)
    complete = staticmethod(complete)
