"""Consumers of Tender's delete, restore and purge events for one version (LLD 6.5, 8.2, 11.4).

Each runs in one transaction: claim the event, refuse a tenant that is being erased, write the
tombstone first (even before the version exists). Hide and restore then run the visibility step.
A purge only records the tombstone here; the erase workflow is started by the caller after the
commit with a fixed id, and a redelivery is a no-op (LLD 8.2).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from ingestion.application.dr_mode import erase_start_allowed
from ingestion.application.ports import IntakeRepo, Ledger, Once, Tombstones, Tx, Versions
from ingestion.domain.tombstone import TombstoneStatus

CONSUMER = "tender-llm-ingestion-q"
Settle = Callable[[UUID, UUID | None, UUID], Awaitable[object]]
"""Runs the visibility step for (tenant, tender or none, document)."""


@dataclass(frozen=True)
class TombstoneResult:
    """What happened to one event."""

    outcome: str  # applied, dropped, duplicate_event or ignore_tenant_ending
    start_erase: bool = False
    visibility_ran: bool = False
    erase_deferred: bool = False  # DR_MODE: the intent is written, the start waits (ID-24)


async def handle_tombstone_event(
    once: Once[tuple[TombstoneResult, tuple[UUID | None, UUID] | None]],
    intake: IntakeRepo,
    tombstones: Tombstones,
    versions: Versions,
    settle: Settle,
    tenant_id: UUID,
    event_id: UUID,
    version_id: UUID,
    status: TombstoneStatus,
    event_time: datetime,
    ledger: Ledger | None = None,
    dr_mode: bool = False,
) -> TombstoneResult:
    """Handle ``TenderDocumentDeleted``, ``TenderDocumentRestored`` or ``TenderDocumentPurged``."""

    async def work(tx: Tx) -> tuple[TombstoneResult, tuple[UUID | None, UUID] | None]:
        if await intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
            return TombstoneResult("ignore_tenant_ending"), None  # LLD 7.1.3 check 1
        applied = await tombstones.apply(tx, tenant_id, version_id, status, event_time, event_id)
        row = await versions.get(tx, version_id)
        purge = status is TombstoneStatus.PURGED
        if purge and ledger is not None:  # the ledger intent is written with the tombstone (8.2)
            await ledger.write_intent(tx, tenant_id, "document_version", version_id)
        result = TombstoneResult(
            "applied" if applied else "dropped",
            start_erase=purge and erase_start_allowed(dr_mode),
            erase_deferred=purge and not erase_start_allowed(dr_mode),
        )
        if purge or not applied or row is None:
            return result, None
        return result, (row.tender_id, row.document_id)

    ran = await once(work)
    if ran is None:
        return TombstoneResult("duplicate_event")
    result, doc = ran
    if doc is None:
        return result
    await settle(tenant_id, doc[0], doc[1])
    return TombstoneResult(
        result.outcome,
        result.start_erase,
        visibility_ran=True,
        erase_deferred=result.erase_deferred,
    )


async def handle_tender_purged(
    once: Once[TombstoneResult],
    intake: IntakeRepo,
    ledger: Ledger,
    tenant_id: UUID,
    tender_id: UUID,
    dr_mode: bool = False,
) -> TombstoneResult:
    """``TenderPurged`` (LLD 8.3): ledger intent, then the caller starts ``erase:tender:{id}``.

    A tender already erased, or one whose tenant is being erased, is acknowledged as done.
    """

    async def work(tx: Tx) -> TombstoneResult:
        if await intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
            return TombstoneResult("ignore_tenant_ending")
        _, status = await ledger.write_intent(tx, tenant_id, "tender", tender_id)
        if status == "completed":
            return TombstoneResult("already_erased")
        go = erase_start_allowed(dr_mode)
        return TombstoneResult("applied", start_erase=go, erase_deferred=not go)

    result = await once(work)
    return TombstoneResult("duplicate_event") if result is None else result


async def handle_tenant_purged(
    once: Once[TombstoneResult],
    intake: IntakeRepo,
    ledger: Ledger,
    tenant_id: UUID,
    dr_mode: bool = False,
) -> TombstoneResult:
    """``TenantMembershipsPurged`` (LLD 8.4): flip the registry, write the intent, start the erase.

    The registry flips first so every consumer refuses the tenant from this commit on.
    """

    async def work(tx: Tx) -> TombstoneResult:
        await ledger.mark_tenant_purging(tx, tenant_id)
        _, status = await ledger.write_intent(tx, tenant_id, "tenant", tenant_id)
        if status == "completed":
            return TombstoneResult("already_erased")
        go = erase_start_allowed(dr_mode)
        return TombstoneResult("applied", start_erase=go, erase_deferred=not go)

    result = await once(work)
    return TombstoneResult("duplicate_event") if result is None else result
