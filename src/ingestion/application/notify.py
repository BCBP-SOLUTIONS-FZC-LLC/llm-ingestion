"""Step 11 of the store (LLD 7.7): ``DocumentIndexed``, once, for a visible version."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import Chunks, EventOutbox, Tx, TxRunner, Versions
from ingestion.domain.lifecycle import State
from ingestion.domain.versions import winner

EVENT = "DocumentIndexed"


async def notify_indexed(
    runner: TxRunner,
    versions: Versions,
    chunks: Chunks,
    outbox: EventOutbox,
    tenant_id: UUID,
    document_version_id: UUID,
    *,
    collection_active: bool,
    trace_id: str = "",
) -> bool:
    """Write the event only if this version is the visible winner and its collection is active.

    One transaction under the document lock: the compare-and-set on ``indexed_notified_at`` and
    the outbox row commit together, so only the transaction that changed the row writes the event
    and a repeat writes none. A version that cannot be visible writes nothing and stays
    un-notified; J5 picks it up if a later visibility step shows it (LLD 7.7 step 9).
    """
    if not collection_active:
        return False

    async def work(tx: Tx) -> bool:
        row = await versions.get(tx, document_version_id)
        if row is None or row.state is not State.INDEXED:
            return False
        await versions.lock_document(tx, tenant_id, row.tender_id, row.document_id)
        sibs = await versions.siblings(tx, row.tender_id, row.document_id)
        won = winner(sibs)
        mine = next((r for r in sibs if r.document_version_id == document_version_id), None)
        if won is None or mine is None or won.document_version_id != document_version_id:
            return False
        if not mine.visible or not await versions.mark_notified(tx, document_version_id):
            return False
        ref = mine.ref()
        n = await chunks.count_rows(
            tx, document_version_id, ref.index_generation, ref.collection_id
        )
        await outbox.publish(
            tx,
            EVENT,
            tenant_id,
            document_version_id,
            {
                "tenant_id": str(tenant_id),
                **({"tender_id": str(ref.document_tender_id)} if ref.document_tender_id else {}),
                "document_id": str(mine.document_id),
                "document_version_id": str(document_version_id),
                "collection_id": str(ref.collection_id),
                "role_version": mine.role_version,
                "chunk_count": n,
            },
            trace_id,
        )
        return True

    return await runner.run(tenant_id, work)
