"""Role correction (LLD 10.2): ``TenderDocumentClassified`` and ``TenderDocumentRoleCorrected``.

``role_version`` is monotonic per version; a lower or equal number is ignored. Two steps with two
roles: the consumer (``ing_app``) claims the event and keeps the highest role in ``pending_role``;
the worker (``ing_activity``) applies it to an indexed version in place on rows and points
(Qdrant first, no re-embed) and leaves it pending for any other state.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from ingestion.application.ports import (
    Chunks,
    EventOutbox,
    IntakeRepo,
    Intents,
    Once,
    Roles,
    Tx,
    TxRunner,
    VectorIndex,
    Versions,
)
from ingestion.domain.lifecycle import State

CONSUMER = "tender-llm-ingestion-q"


class RoleApplyFailed(Exception):
    """The in-place update could not be applied; a ``failed`` request is recorded (LLD 10.2)."""


@dataclass(frozen=True)
class RoleResult:
    """What happened: ``applied``, ``stored_pending``, ``ignored_older``, ``ignored`` or a gate."""

    outcome: str
    events: tuple[str, ...] = ()


async def store_role_event(
    once: Once[RoleResult],
    intake: IntakeRepo,
    roles: Roles,
    versions: Versions,
    tenant_id: UUID,
    version_id: UUID,
    role: str,
    role_version: int,
) -> RoleResult:
    """Consumer step: gate on the tenant, keep the highest number. Applying is separate.

    ``once`` claims the event first (a redelivery answers ``duplicate_event``).
    """

    async def work(tx: Tx) -> RoleResult:
        if await intake.peek_tenant(tx, tenant_id) in ("purging", "purged"):
            return RoleResult("ignore_tenant_ending")
        row = await versions.get(tx, version_id)
        if row is not None and row.state is State.PURGED:
            return RoleResult("ignored")
        if row is not None and role_version <= row.role_version:
            return RoleResult("ignored_older")
        stored = await roles.store_pending(tx, tenant_id, version_id, role, role_version)
        return RoleResult("stored_pending" if stored else "ignored_older")

    result = await once(work)
    return RoleResult("duplicate_event") if result is None else result


async def apply_role(
    runner: TxRunner,
    roles: Roles,
    versions: Versions,
    chunks: Chunks,
    index: VectorIndex,
    outbox: EventOutbox,
    intents: Intents,
    tenant_id: UUID,
    version_id: UUID,
    trace_id: str = "",
) -> RoleResult:
    """Worker step: apply the pending role to an indexed version, in place, by compare-and-set."""
    applying = False

    async def work(tx: Tx) -> RoleResult:
        nonlocal applying
        row = await versions.get(tx, version_id, lock="FOR UPDATE")
        pending = await roles.take_pending(tx, version_id)
        if row is None or pending is None:
            return RoleResult("nothing_pending")
        if row.state is State.PURGED:
            await roles.delete_pending(tx, version_id)
            return RoleResult("ignored")
        role, role_version = pending
        if row.state is not State.INDEXED:
            return RoleResult("waiting")  # the store's commit or the next retry applies it
        if role_version <= row.role_version:
            await roles.delete_pending(tx, version_id)
            return RoleResult("ignored_older")
        ref = row.ref()
        applying = True
        await index.set_role(ref, version_id, role)  # Qdrant first, then rows (INT-3)
        await roles.set_version_role(tx, version_id, role, role_version)
        await roles.set_chunk_role(tx, version_id, role)
        await roles.delete_pending(tx, version_id)
        await roles.record_request(tx, tenant_id, version_id, role_version, "done")
        await intents.insert_intent(tx, tenant_id, ref.collection_id, "role_corrected")
        events: list[str] = []
        if row.visible:  # a hidden or deleted version has no searchable change to announce
            ids = {
                "tenant_id": str(tenant_id),
                **({"tender_id": str(ref.document_tender_id)} if ref.document_tender_id else {}),
                "document_id": str(row.document_id),
                "document_version_id": str(version_id),
                "collection_id": str(ref.collection_id),
            }
            await outbox.publish(
                tx, "DocumentVisibilityChanged", tenant_id, version_id,
                {**ids, "index_generation": ref.index_generation,
                 "document_version": row.version_number, "is_current": True,
                 "reason": "role_corrected", "role_version": role_version,
                 "changed_at": datetime.now(UTC).isoformat()},
                trace_id,
            )  # fmt: skip
            n = await chunks.count_rows(tx, version_id, ref.index_generation, ref.collection_id)
            await outbox.publish(
                tx, "DocumentIndexed", tenant_id, version_id,
                {**ids, "role_version": role_version, "chunk_count": n}, trace_id,
            )  # fmt: skip
            events = ["DocumentVisibilityChanged", "DocumentIndexed"]
        return RoleResult("applied", tuple(events))

    try:
        return await runner.run(tenant_id, work)
    except Exception as exc:
        if not applying:
            raise

        async def failed(tx: Tx) -> None:
            pending = await roles.take_pending(tx, version_id)
            await roles.record_request(
                tx, tenant_id, version_id, pending[1] if pending else 0, "failed"
            )

        await runner.run(tenant_id, failed)  # a correction never fails silently (HLD line 1120)
        raise RoleApplyFailed(str(exc)) from exc
