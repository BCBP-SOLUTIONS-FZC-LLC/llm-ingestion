"""Rows an erase reads and deletes for one tender (LLD 8.3, 8.5), as the erase worker."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import Tx


async def known(tx: Tx, tender_id: UUID) -> tuple[list[UUID], dict[UUID, set[int]]]:
    """Collection ids and generations our rows name for the tender."""
    cols = {
        r["collection_id"]
        for r in await tx.fetch(
            "SELECT DISTINCT collection_id FROM ingestion.document_version "
            "WHERE tender_id = $1 AND collection_id IS NOT NULL",
            tender_id,
        )
    }
    gens: dict[UUID, set[int]] = {}
    for r in await tx.fetch(
        "SELECT DISTINCT collection_id, index_generation FROM ingestion.chunk WHERE tender_id = $1",
        tender_id,
    ):
        gens.setdefault(r["collection_id"], set()).add(int(r["index_generation"]))
        cols.add(r["collection_id"])
    return sorted(cols, key=str), gens


def _n(tag: str) -> int:
    return int(tag.split()[-1])


async def delete_rows(tx: Tx, tender_id: UUID) -> tuple[int, int, int, int]:
    """Delete a tender's chunks, the rows that point at its versions, its tombstones, its versions.

    LLD 8.5: for a tender erase the ``quarantine``, ``reindex_request``, ``pending_role`` and
    ``c_i6_intent`` rows go too. The first three hold a foreign key to the version (or are keyed by
    it), so they go before it; the intents are keyed by collection. The intent that the erase
    itself records for R&G (LLD 8.3 step 5) is written after this, so it is not deleted here.

    Returns (chunks, tombstones, versions, rows left). A tombstone whose version never arrived
    carries no tender id and is not reached here (LLD 8.5 notes the gap).
    """
    collections = [
        r["collection_id"]
        for r in await tx.fetch(
            "SELECT DISTINCT collection_id FROM ingestion.document_version "
            "WHERE tender_id = $1 AND collection_id IS NOT NULL",
            tender_id,
        )
    ]
    chunks = _n(await tx.execute("DELETE FROM ingestion.chunk WHERE tender_id = $1", tender_id))
    for statement in _VERSION_SIDE_ROWS:
        await tx.execute(statement, tender_id)
    await tx.execute("DELETE FROM ingestion.c_i6_intent WHERE collection_id = ANY($1)", collections)
    tombs = _n(
        await tx.execute(
            "DELETE FROM ingestion.version_tombstone t USING ingestion.document_version v "
            "WHERE t.document_version_id = v.document_version_id AND v.tender_id = $1",
            tender_id,
        )
    )
    vers = _n(
        await tx.execute("DELETE FROM ingestion.document_version WHERE tender_id = $1", tender_id)
    )
    left = int(
        await tx.fetchval(
            "SELECT (SELECT count(*) FROM ingestion.chunk WHERE tender_id = $1) "
            "+ (SELECT count(*) FROM ingestion.document_version WHERE tender_id = $1) "
            "+ (SELECT count(*) FROM ingestion.c_i6_intent WHERE collection_id = ANY($2))",
            tender_id,
            collections,
        )
    )
    return chunks, tombs, vers, left


_VERSION_SIDE_ROWS = tuple(
    f"DELETE FROM ingestion.{table} x USING ingestion.document_version v "  # noqa: S608
    "WHERE x.tenant_id = v.tenant_id AND x.document_version_id = v.document_version_id "
    "AND v.tender_id = $1"
    for table in ("quarantine", "reindex_request", "pending_role")
)


class PgTenderErase:
    """The ``TenderErase`` port over this module's functions."""

    known = staticmethod(known)
    delete_rows = staticmethod(delete_rows)


async def version_scope(tx: Tx, version_id: UUID) -> tuple[set[UUID], dict[UUID, set[int]]]:
    """Own and promoted-from collection ids, and the generations the chunk rows name."""
    cols: set[UUID] = set()
    gens: dict[UUID, set[int]] = {}
    row = await tx.fetchrow(
        "SELECT collection_id, promoted_from_collection_id, index_generation "
        "FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )
    if row is not None:
        for c in (row["collection_id"], row["promoted_from_collection_id"]):
            if c is not None:
                cols.add(c)
        if row["collection_id"] is not None and row["index_generation"] is not None:
            gens.setdefault(row["collection_id"], set()).add(int(row["index_generation"]))
    for r in await tx.fetch(
        "SELECT DISTINCT collection_id, index_generation FROM ingestion.chunk "
        "WHERE document_version_id = $1",
        version_id,
    ):
        cols.add(r["collection_id"])
        gens.setdefault(r["collection_id"], set()).add(int(r["index_generation"]))
    return cols, gens


async def delete_chunks(tx: Tx, version_id: UUID) -> int:
    """Delete the version's chunk rows."""
    return _n(
        await tx.execute("DELETE FROM ingestion.chunk WHERE document_version_id = $1", version_id)
    )


async def rows_left(tx: Tx, version_id: UUID) -> int:
    """Chunk rows still present for the version."""
    return int(
        await tx.fetchval(
            "SELECT count(*) FROM ingestion.chunk WHERE document_version_id = $1", version_id
        )
    )


class PgVersionErase:
    """The ``VersionErase`` port over this module's functions."""

    scope = staticmethod(version_scope)
    delete_chunks = staticmethod(delete_chunks)
    rows_left = staticmethod(rows_left)
