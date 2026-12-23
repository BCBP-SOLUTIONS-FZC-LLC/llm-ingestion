"""What a workflow start reads: the attempt number of an ingest id (ST-4)."""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import Tx


async def ingest_attempt(tx: Tx, version_id: UUID) -> int:
    """The version's count of ``manual_retry`` requests: the ``n`` of ``ingest:{id}:{n}``.

    The same count ``list_open_work`` uses, so the id a sweep starts is the id an erase cancels.
    """
    return int(
        await tx.fetchval(
            "SELECT count(*) FROM ingestion.reindex_request "
            "WHERE document_version_id = $1 AND reason = 'manual_retry'",
            version_id,
        )
    )
