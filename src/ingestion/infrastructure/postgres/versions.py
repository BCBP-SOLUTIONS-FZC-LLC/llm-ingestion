"""``document_version`` repository: compare-and-set moves and write-once placement (LLD 4.3.1, 6.2).

Every method takes a transaction with the tenant bound and acts only on that tenant's rows
(row security). The state machine decides what is legal; the database trigger is the backstop.
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from ingestion.application.ports import Tx
from ingestion.domain.lifecycle import State, transition_id
from ingestion.domain.versions import Placement, PlacementValues, VersionRow


async def move(tx: Tx, version_id: UUID, frm: State, to: State) -> bool:
    """Compare-and-set ``frm`` to ``to`` (TRG-2). True if this call changed the row.

    Raises ``IllegalTransition`` before touching the database when the move is not legal. False
    means another writer got there first or this is a repeat (ST-5): the caller writes no event.
    """
    transition_id(frm, to)
    row = await tx.fetchrow(
        "UPDATE ingestion.document_version SET state = $3::ingestion.version_state "
        "WHERE document_version_id = $1 AND state = $2::ingestion.version_state "
        "RETURNING document_version_id",
        version_id,
        frm.value,
        to.value,
    )
    return row is not None


async def current_state(tx: Tx, version_id: UUID) -> State | None:
    """The version's state, or None when no row is visible to this tenant."""
    value = await tx.fetchval(
        "SELECT state::text FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    return None if value is None else State(value)


async def store_placement(tx: Tx, version_id: UUID, p: PlacementValues) -> Placement:
    """P-1: write the placement once (``UPDATE ... WHERE collection_id IS NULL``)."""
    row = await tx.fetchrow(
        "UPDATE ingestion.document_version SET collection_id = $2, physical_collection = $3, "
        "shard_key = $4, knowledge_level = $5::ingestion.knowledge_level, index_generation = $6, "
        "embedding_profile = $7 WHERE document_version_id = $1 AND collection_id IS NULL "
        "RETURNING document_version_id",
        version_id,
        p.collection_id,
        p.physical_collection,
        p.shard_key,
        p.knowledge_level,
        p.index_generation,
        p.embedding_profile,
    )
    if row is not None:
        return Placement.STORED
    same = await tx.fetchval(
        "SELECT collection_id = $2 AND physical_collection = $3 AND shard_key = $4 "
        "AND knowledge_level = $5::ingestion.knowledge_level "
        "FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
        p.collection_id,
        p.physical_collection,
        p.shard_key,
        p.knowledge_level,
    )
    return Placement.UNCHANGED if same else Placement.CONFLICT


_SELECT = """
SELECT dv.document_version_id, dv.tenant_id, dv.tender_id, dv.document_id, dv.version_number,
       dv.state::text AS state, dv.collection_id, dv.physical_collection, dv.shard_key,
       dv.index_generation, dv.role_version, t.status::text AS tombstone,
       EXISTS (SELECT 1 FROM ingestion.chunk c WHERE c.document_version_id = dv.document_version_id
               AND c.is_current) AS visible,
       EXISTS (SELECT 1 FROM ingestion.chunk c
               WHERE c.document_version_id = dv.document_version_id) AS has_chunks
FROM ingestion.document_version dv
LEFT JOIN ingestion.version_tombstone t ON t.document_version_id = dv.document_version_id
"""


def _row(r: Any) -> VersionRow:
    return VersionRow(
        r["document_version_id"], r["tenant_id"], r["tender_id"], r["document_id"],
        r["version_number"], State(r["state"]), r["collection_id"], r["physical_collection"],
        r["shard_key"], r["index_generation"], r["role_version"], r["tombstone"], r["visible"],
        r["has_chunks"],
    )  # fmt: skip


async def get(tx: Tx, version_id: UUID, *, lock: str = "") -> VersionRow | None:
    """One version and its tombstone; ``lock`` is ``FOR SHARE`` or ``FOR UPDATE`` (the fence)."""
    r = await tx.fetchrow(
        _SELECT + "WHERE dv.document_version_id = $1 " + (f"{lock} OF dv" if lock else ""),
        version_id,
    )
    return None if r is None else _row(r)


async def siblings(tx: Tx, tender_id: UUID | None, document_id: UUID) -> list[VersionRow]:
    """Every version of one logical document, with tombstones (the visibility step, LLD 6.4)."""
    rows = await tx.fetch(
        _SELECT + "WHERE dv.document_id = $1 AND dv.tender_id IS NOT DISTINCT FROM $2 "
        "ORDER BY dv.version_number",
        document_id,
        tender_id,
    )
    return [_row(r) for r in rows]


async def tender_restricted(tx: Tx, version_id: UUID) -> bool | None:
    """The handover's ``tender_restricted`` flag, or None when no row is visible."""
    value = await tx.fetchval(
        "SELECT tender_restricted FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    return None if value is None else bool(value)


async def object_key(tx: Tx, version_id: UUID) -> str | None:
    """The handover's ``object_key``, or None when no row is visible."""
    value = await tx.fetchval(
        "SELECT object_key FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    return None if value is None else str(value)


async def unnotified(tx: Tx) -> list[UUID]:
    """Ids of `indexed` versions of the bound tenant whose notification is not yet written."""
    rows = await tx.fetch(
        "SELECT document_version_id FROM ingestion.document_version "
        "WHERE state = 'indexed' AND indexed_notified_at IS NULL ORDER BY created_at"
    )
    return [UUID(str(r["document_version_id"])) for r in rows]


async def lock_document(tx: Tx, tenant_id: UUID, tender_id: UUID | None, document_id: UUID) -> None:
    """``pg_advisory_xact_lock`` on the document key: a transaction lock, never a session lock."""
    await tx.execute(
        "SELECT pg_advisory_xact_lock(ingestion.doc_lock_key($1, $2, $3))",
        tenant_id, tender_id, document_id,
    )  # fmt: skip


async def stamp(
    tx: Tx,
    version_id: UUID,
    *,
    index_generation: int,
    embedding_profile: str | None,
    language_config_version: str | None,
) -> None:
    """Record the generation and versions the data was written with (LLD 7.7 step 8)."""
    await tx.execute(
        "UPDATE ingestion.document_version SET index_generation = $2, embedding_profile = $3, "
        "language_config_version = $4 WHERE document_version_id = $1",
        version_id, index_generation, embedding_profile, language_config_version,
    )  # fmt: skip


async def mark_notified(tx: Tx, version_id: UUID) -> bool:
    """Compare-and-set ``indexed_notified_at`` from null to now (LLD 7.7 step 11)."""
    tag = await tx.execute(
        "UPDATE ingestion.document_version SET indexed_notified_at = now() "
        "WHERE document_version_id = $1 AND indexed_notified_at IS NULL AND state = 'indexed'",
        version_id,
    )
    return tag == "UPDATE 1"


class PgVersions:
    """The ``Versions`` port over this module's functions."""

    get = staticmethod(get)
    siblings = staticmethod(siblings)
    lock_document = staticmethod(lock_document)
    move = staticmethod(move)
    stamp = staticmethod(stamp)
    mark_notified = staticmethod(mark_notified)
    unnotified = staticmethod(unnotified)
    tender_restricted = staticmethod(tender_restricted)
    object_key = staticmethod(object_key)
    store_placement = staticmethod(store_placement)
