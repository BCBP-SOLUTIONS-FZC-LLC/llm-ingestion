"""Erase one document version (LLD 8.2 steps 2 to 6), minus the S3 objects (not built).

Fence, visibility step, Qdrant per collection and generation, chunk rows, verify, verify again,
then one transaction: close the ledger row and write one ``DocumentPurged`` per collection. The
ledger CAS makes the event once-only: a rerun finds nothing and writes none (INT-7). Runs as the
erase worker's role (``ing_activity``). Cancelling the ingest workflow (step 1) is the workers'.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID

from ingestion.application.erase_tender import PlacementUnavailable, VerifyFailed
from ingestion.application.ports import (
    CollectionResolver,
    EventOutbox,
    Ledger,
    Tx,
    TxRunner,
    VectorIndex,
    VersionErase,
    Versions,
)
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef, PlacementFound
from ingestion.domain.lifecycle import State

Settle = Callable[[UUID, UUID | None, UUID], Awaitable[object]]


@dataclass(frozen=True)
class EraseVersionResult:
    """What the run did: points and rows removed, and the events it wrote."""

    outcome: str  # erased, never_received or already_complete
    points: int = 0
    chunk_rows: int = 0
    events: int = 0


async def erase_version(
    runner: TxRunner,
    versions: Versions,
    erase: VersionErase,
    ledger: Ledger,
    index: VectorIndex,
    rg: CollectionResolver,
    outbox: EventOutbox,
    settle: Settle,
    tenant_id: UUID,
    version_id: UUID,
    trace_id: str = "",
) -> EraseVersionResult:
    """Run the erase for one version; safe to repeat."""

    async def fence(tx: Tx) -> tuple[UUID | None, UUID, int] | None:
        await ledger.write_intent(tx, tenant_id, "document_version", version_id)
        row = await versions.get(tx, version_id, lock="FOR UPDATE")
        if row is None:
            return None
        if row.state is not State.PURGED:  # the fence: a late store transaction now aborts (4)
            await versions.move(tx, version_id, row.state, State.PURGED)
        return row.tender_id, row.document_id, row.version_number

    fenced = await runner.run(tenant_id, fence)
    if fenced is None:  # never received: the tombstone and ledger are the record, no event
        done = await runner.run(
            tenant_id, lambda tx: ledger.complete(tx, "document_version", version_id, "{}")
        )
        return EraseVersionResult("never_received" if done else "already_complete")
    tender_id, document_id, number = fenced
    await settle(tenant_id, tender_id, document_id)  # step 3: a lower version may revive (S-09)

    cols, gens = await runner.run(tenant_id, lambda tx: erase.scope(tx, version_id))
    refs: list[CollectionRef] = []
    scope_tender = tender_id or TENANT_WIDE_ID  # a tenant-level version is in the tenant collection
    for cid in sorted(cols, key=str):
        found = await rg.placement(tenant_id, cid)
        if not isinstance(found, PlacementFound):
            raise PlacementUnavailable(f"collection {cid}: {type(found).__name__}")
        p = found.placement
        for g in sorted({*gens.get(cid, set()), p.active_index_generation}):
            refs.append(
                CollectionRef(tenant_id, scope_tender, cid, p.physical_collection, p.shard_key, g)
            )
    points = 0
    for ref in refs:
        points += await index.count_version(ref, version_id)
        await index.delete_version(ref, version_id)
    chunk_rows = await runner.run(tenant_id, lambda tx: erase.delete_chunks(tx, version_id))

    async def verify() -> None:  # step 5, run twice: a late attempt can write after the first
        for ref in refs:
            if (n := await index.count_version(ref, version_id)) != 0:
                raise VerifyFailed(f"collection {ref.collection_id}: {n} points left")
        if (left := await runner.run(tenant_id, lambda tx: erase.rows_left(tx, version_id))) != 0:
            raise VerifyFailed(f"{left} chunk rows left")

    await verify()
    await verify()

    async def finish(tx: Tx) -> int:
        counts = json.dumps({"points": points, "chunk_rows": chunk_rows})
        if not await ledger.complete(tx, "document_version", version_id, counts):
            return -1
        for cid in sorted(cols, key=str):  # one event per collection, source collection included
            data = {"tenant_id": str(tenant_id), "document_id": str(document_id),
                    "document_version_id": str(version_id), "document_version": number,
                    "collection_id": str(cid)}  # fmt: skip
            if tender_id is not None:
                data["tender_id"] = str(tender_id)
            await outbox.publish(tx, "DocumentPurged", tenant_id, version_id, data, trace_id)
        return len(cols)

    n = await runner.run(tenant_id, finish)
    if n < 0:
        return EraseVersionResult("already_complete", points, chunk_rows, 0)
    return EraseVersionResult("erased", points, chunk_rows, n)
