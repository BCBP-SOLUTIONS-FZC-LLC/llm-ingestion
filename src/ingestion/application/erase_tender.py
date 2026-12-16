"""Erase a whole tender from Qdrant and Postgres (LLD 8.3 steps 3 and 4).

Cancelling workflows (1), the ledger (2, 6), C-I6 (5) and S3 are other rows. This is the part
that reads the placement through C-I2, builds one scope per collection and generation, deletes,
and verifies zero, in both stores. It runs as the erase worker's role (``ing_activity``).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from uuid import UUID

from ingestion.application.ports import CollectionResolver, TenderErase, Tx, TxRunner, VectorIndex
from ingestion.domain.collections import CollectionRef, PlacementFound, PlacementGone


class EraseError(Exception):
    """Base of the ways an erase step stops; the workflow retries the step (LLD 8.2)."""


class PlacementUnavailable(EraseError):
    """C-I2 did not answer a placement and none was saved: retry later."""


class VerifyFailed(EraseError):
    """A count was not zero after the delete: the erase is not complete."""


@dataclass(frozen=True)
class EraseResult:
    """What one run removed, per collection and generation, and from Postgres (ids and counts)."""

    points_before: dict[tuple[UUID, int], int] = field(default_factory=dict)
    chunk_rows: int = 0
    tombstones: int = 0
    versions: int = 0
    placement_from_saved: tuple[UUID, ...] = ()


async def erase_tender(
    runner: TxRunner,
    erase: TenderErase,
    index: VectorIndex,
    rg: CollectionResolver,
    tenant_id: UUID,
    tender_id: UUID,
    *,
    saved: Mapping[UUID, CollectionRef] | None = None,
    extra_collections: tuple[UUID, ...] = (),
) -> EraseResult:
    """Qdrant first, per collection and generation, verified; then Postgres, children first."""
    saved = saved or {}
    known, gens = await runner.run(tenant_id, lambda tx: erase.known(tx, tender_id))
    targets = sorted({*known, *saved, *extra_collections}, key=str)
    before: dict[tuple[UUID, int], int] = {}
    from_saved: list[UUID] = []
    for cid in targets:
        found = await rg.placement(tenant_id, cid)
        if isinstance(found, PlacementFound):
            p = found.placement
            base = (p.physical_collection, p.shard_key)
            generations = {*gens.get(cid, set()), p.active_index_generation}
        elif isinstance(found, PlacementGone) and cid in saved:
            s = saved[cid]  # R&G no longer has it (404): the placement saved in the ledger
            base = (s.physical_collection, s.shard_key)
            generations = {*gens.get(cid, set()), s.index_generation}
            from_saved.append(cid)
        else:
            raise PlacementUnavailable(f"collection {cid}: {type(found).__name__}")
        for g in sorted(generations):
            ref = CollectionRef(tenant_id, tender_id, cid, base[0], base[1], g)
            before[(cid, g)] = await index.count_generation(ref)
            await index.delete_generation(ref)
            if (left := await index.count_generation(ref)) != 0:
                raise VerifyFailed(f"collection {cid} generation {g}: {left} points left")

    async def rows(tx: Tx) -> EraseResult:
        chunks, tombs, vers, left = await erase.delete_rows(tx, tender_id)
        if left:
            raise VerifyFailed(f"{left} rows left for the tender")
        return EraseResult(before, chunks, tombs, vers, tuple(from_saved))

    return await runner.run(tenant_id, rows)
