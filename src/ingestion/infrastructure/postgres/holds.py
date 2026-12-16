"""Holds and admission on ``document_version`` (LLD 13.4, 17.3)."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import Tx


async def lock_tenant_admission(tx: Tx, tenant_id: UUID) -> None:
    """One admission decision at a time per tenant, held to the end of the transaction."""
    await tx.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended('admit:' || $1::text, 0))", str(tenant_id)
    )


async def running(tx: Tx, excluding: UUID) -> int:
    """Other versions of the bound tenant that are `parsing` or admitted and still `received`."""
    return int(
        await tx.fetchval(
            "SELECT count(*) FROM ingestion.document_version "
            "WHERE document_version_id <> $1 "
            "AND (state = 'parsing' OR (state = 'received' AND admitted_at IS NOT NULL))",
            excluding,
        )
    )


async def record_hold(tx: Tx, version_id: UUID, reason: str) -> bool:
    """Set the hold when none is set (the first reason and its start time are kept)."""
    tag = await tx.execute(
        "UPDATE ingestion.document_version SET hold_reason = $2, held_since = now() "
        "WHERE document_version_id = $1 AND hold_reason IS NULL "
        "AND state IN ('received', 'parsing')",
        version_id, reason,
    )  # fmt: skip
    return tag == "UPDATE 1"


async def release_hold(tx: Tx, version_id: UUID) -> bool:
    """Clear the hold and add the time held to ``hold_seconds`` (the bounds do not overlap)."""
    tag = await tx.execute(
        "UPDATE ingestion.document_version SET "
        "hold_seconds = hold_seconds + GREATEST(0, EXTRACT(EPOCH FROM now() - held_since))::int, "
        "hold_reason = NULL, held_since = NULL "
        "WHERE document_version_id = $1 AND hold_reason IS NOT NULL",
        version_id,
    )
    return tag == "UPDATE 1"


async def admit(tx: Tx, version_id: UUID) -> bool:
    """Mark a `received` version admitted; False when it is not `received`."""
    tag = await tx.execute(
        "UPDATE ingestion.document_version SET admitted_at = COALESCE(admitted_at, now()) "
        "WHERE document_version_id = $1 AND state = 'received'",
        version_id,
    )
    return tag == "UPDATE 1"


async def hold_reason(tx: Tx, version_id: UUID) -> str | None:
    """The recorded hold reason of a version, if any."""
    value = await tx.fetchval(
        "SELECT hold_reason FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    return None if value is None else str(value)


async def state(tx: Tx, version_id: UUID) -> str | None:
    """The version's state, or None when no row is visible."""
    value = await tx.fetchval(
        "SELECT state::text FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    return None if value is None else str(value)


class PgHolds:
    """The ``Holds`` port over this module."""

    lock_tenant_admission = staticmethod(lock_tenant_admission)
    running = staticmethod(running)
    record_hold = staticmethod(record_hold)
    release_hold = staticmethod(release_hold)
    admit = staticmethod(admit)
    hold_reason = staticmethod(hold_reason)
    state = staticmethod(state)
