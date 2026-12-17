"""The visibility step (LLD 6.4): the one place ``is_current`` is flipped.

One explicit transaction holds the document lock across the Qdrant calls. Order everywhere:
Qdrant first, then Postgres, so a crash leaves a flag on the point and not on the row, which the
same step repairs. Hide before show (R&G prefers it).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from ingestion.application.ports import (
    Chunks,
    EventOutbox,
    Intents,
    Tx,
    TxRunner,
    VectorIndex,
    Versions,
)
from ingestion.domain.lifecycle import State
from ingestion.domain.versions import VersionRow, plan, winner


@dataclass(frozen=True)
class VisibilityResult:
    """What one run changed: the winner and each version whose visibility flipped."""

    winner_id: UUID | None
    changed: tuple[tuple[UUID, bool], ...]  # (version id, now visible)


async def run(
    runner: TxRunner,
    versions: Versions,
    chunks: Chunks,
    index: VectorIndex,
    tenant_id: UUID,
    tender_id: UUID | None,
    document_id: UUID,
    *,
    outbox: EventOutbox | None = None,
    intents: Intents | None = None,
    trace_id: str = "",
) -> VisibilityResult:
    """Compute the winner, hide the others, show it, fix the states (LLD 6.4 steps 1 to 4).

    With ``outbox`` it also writes, in the same transaction, one ``DocumentVisibilityChanged`` per
    version whose visibility changed and ``DocumentSuperseded`` per S-07 (step 5); with
    ``intents`` it records one ``c_i6_intent`` per collection touched, until the switch from C-I6.
    """

    async def _event(tx: Tx, r: VersionRow, visible: bool, reason: str) -> None:
        if outbox is None:
            return
        ref = r.ref()
        await outbox.publish(
            tx,
            "DocumentVisibilityChanged",
            tenant_id,
            r.document_version_id,
            {
                "tenant_id": str(tenant_id),
                **({"tender_id": str(tender_id)} if tender_id else {}),
                "document_id": str(document_id),
                "document_version_id": str(r.document_version_id),
                "collection_id": str(ref.collection_id),
                "index_generation": ref.index_generation,
                "document_version": r.version_number,
                "is_current": visible,
                "reason": reason,
                "role_version": r.role_version,
                "changed_at": datetime.now(UTC).isoformat(),
            },
            trace_id,
        )

    async def _flip(tx: Tx, r: VersionRow, visible: bool) -> None:
        ref = r.ref()
        await index.set_current(ref, r.document_version_id, visible)
        await chunks.set_current(
            tx, r.document_version_id, ref.index_generation, ref.collection_id, visible
        )

    async def work(tx: Tx) -> VisibilityResult:
        await versions.lock_document(tx, tenant_id, tender_id, document_id)
        rows = await versions.siblings(tx, tender_id, document_id)
        p = plan(rows)
        changed: list[tuple[UUID, bool]] = []
        w = winner(rows)
        touched: set[UUID] = set()
        for r in p.hide:
            await _flip(tx, r, False)
            changed.append((r.document_version_id, False))
            superseded = w is not None and w.version_number > r.version_number
            await _event(tx, r, False, "superseded" if superseded else "hidden")
            touched.add(r.ref().collection_id)
        if p.show is not None:
            await _flip(tx, p.show, True)
            changed.append((p.show.document_version_id, True))
            await _event(
                tx, p.show, True, "revived" if p.show.state is State.SUPERSEDED else "shown"
            )
            touched.add(p.show.ref().collection_id)
        for r in p.to_indexed:
            await versions.move(tx, r.document_version_id, State.SUPERSEDED, State.INDEXED)
        for r in p.to_superseded:
            await versions.move(tx, r.document_version_id, State.INDEXED, State.SUPERSEDED)
            if outbox is not None and w is not None:
                await outbox.publish(
                    tx,
                    "DocumentSuperseded",
                    tenant_id,
                    r.document_version_id,
                    {
                        "tenant_id": str(tenant_id),
                        **({"tender_id": str(tender_id)} if tender_id else {}),
                        "document_id": str(document_id),
                        "document_version_id": str(r.document_version_id),
                        "successor_version_id": str(w.document_version_id),
                    },
                    trace_id,
                )
        if intents is not None:
            for cid in sorted(touched, key=str):
                await intents.insert_intent(tx, tenant_id, cid, "visibility_changed")
        return VisibilityResult(None if w is None else w.document_version_id, tuple(changed))

    return await runner.run(tenant_id, work)
