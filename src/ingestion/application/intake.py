"""The intake consumer for ``TenderDocumentVersionReceived`` (LLD 7.1.1 to 7.1.3).

One transaction: claim the event, read the facts, decide, write the row and its events. The
workflow start and the acknowledgement come after the commit and belong to the caller.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ingestion.application.ports import EventOutbox, IntakeRepo, Once, Tx
from ingestion.domain.intake import (
    Action,
    Facts,
    SchemaViolation,
    VersionReceived,
    decide,
    parse_version_received,
)
from ingestion.domain.reasons import QuarantineReason, classify

CONSUMER = "tender-llm-ingestion-q"


@dataclass(frozen=True)
class IntakeResult:
    """What the consumer did; the caller starts the workflow when ``start_workflow``."""

    outcome: str  # an ``Action`` value, ``duplicate_event`` or ``schema_violation``
    start_workflow: bool = False
    alert: bool = False
    dead_letter_reason: str | None = None
    events: tuple[str, ...] = ()


def _ids(m: VersionReceived) -> dict[str, Any]:
    return {
        "tenant_id": str(m.tenant_id),
        **({"tender_id": str(m.tender_id)} if m.tender_id else {}),
        "document_id": str(m.document_id),
        "document_version_id": str(m.document_version_id),
    }


async def handle_version_received(
    once: Once[IntakeResult],
    repo: IntakeRepo,
    outbox: EventOutbox,
    tenant_id: UUID,
    payload: Any,
    trace_id: str = "",
) -> IntakeResult:
    """Handle one message. ``tenant_id`` is the envelope's and the only tenant trusted."""
    try:
        m = parse_version_received(payload, tenant_id)
    except SchemaViolation as exc:
        return IntakeResult("schema_violation", alert=True, dead_letter_reason=str(exc))

    async def quarantine_new(tx: Tx, cause: str) -> IntakeResult:
        c = classify(QuarantineReason.INPUT_CONTRACT_VIOLATION, "intake", cause)
        await repo.insert_version(tx, m, "quarantined")
        n = await repo.insert_quarantine(
            tx, tenant_id, m.document_version_id, c.reason, "contract", c.stage, c.cause
        )
        await outbox.publish(
            tx,
            "DocumentQuarantined",
            tenant_id,
            m.document_version_id,
            {**_ids(m), "reason": c.reason.value, "stage": c.stage, "failure_count": n},
            trace_id,
        )
        return IntakeResult(Action.QUARANTINE_ROLE_ABSENT.value, events=("DocumentQuarantined",))

    async def work(tx: Tx) -> IntakeResult:
        facts = Facts(
            tenant_status=await repo.tenant_status(tx, tenant_id),
            tombstone=await repo.tombstone_status(tx, m.document_version_id),
            existing=await repo.existing(tx, m.document_version_id),
            live_key_conflict=await repo.live_key_conflict(tx, m),
            higher_indexed=await repo.higher_indexed(tx, m),
        )
        action = decide(m, facts)
        match action:
            case Action.IGNORE_TENANT_ENDING | Action.IGNORE_PURGED | Action.DO_NOTHING:
                return IntakeResult(action.value)
            case Action.CONTRACT_VIOLATION:
                return IntakeResult(action.value, alert=True)
            case Action.RESTART_RECEIVED:
                return IntakeResult(action.value, start_workflow=True)
            case Action.QUARANTINE_ROLE_ABSENT:
                r = await quarantine_new(tx, "role_absent")
                return IntakeResult(action.value, events=r.events)
            case Action.QUARANTINE_KEY_CONFLICT:
                r = await quarantine_new(tx, "version_key_conflict")
                return IntakeResult(action.value, events=r.events)
            case Action.SUPERSEDE:
                assert facts.higher_indexed is not None
                await repo.insert_version(tx, m, "superseded")
                await outbox.publish(
                    tx,
                    "DocumentSuperseded",
                    tenant_id,
                    m.document_version_id,
                    {**_ids(m), "successor_version_id": str(facts.higher_indexed)},
                    trace_id,
                )
                return IntakeResult(action.value, events=("DocumentSuperseded",))
            case Action.RECEIVE:
                await repo.insert_version(tx, m, "received")
                return IntakeResult(action.value, start_workflow=True)
        raise AssertionError(action)  # pragma: no cover

    result = await once(work)
    return IntakeResult("duplicate_event") if result is None else result
