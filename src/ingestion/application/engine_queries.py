"""Reads and writes only the engine's own functions need (LLD 9.2).

Implemented in ``infrastructure``. Kept apart from ``ports`` so one engine function can add a
query without touching the ports the stages share. Every method runs in a transaction with the
tenant bound (RLS-1).
"""

from __future__ import annotations

from typing import Protocol
from uuid import UUID

from ingestion.application.ports import Tx


class EngineQueries(Protocol):
    """Queries behind ``prepare_reindex``, ``supersede_after_cancel`` and the erase helpers."""

    async def start_reindex(self, tx: Tx, version_id: UUID, request_id: UUID) -> int | None:
        """Set an open request ``running``; its attempt number (the version's request count, ST-4).

        None when the request is unknown for the version or already closed.
        """
        ...

    async def close_reindex(self, tx: Tx, request_id: UUID, status: str) -> None:
        """Set an open request to ``done`` or ``failed``."""
        ...

    async def chunk_points(self, tx: Tx, version_id: UUID) -> list[tuple[UUID, int, int]]:
        """``(collection_id, generation, ordinal)`` of every chunk row of the version.

        The point ids are recomputed from these (WK-10: ingest pods delete by id only).
        """
        ...

    async def open_ingest(self, tx: Tx, scope: str, target_id: UUID) -> list[tuple[UUID, int]]:
        """``(version id, attempt)`` of every `received` or `parsing` version in the scope.

        ``scope`` is ``document_version``, ``tender`` or ``tenant`` (the tenant is the bound one).
        The attempt is the number in the workflow id (ST-4).
        """
        ...

    async def open_erases(self, tx: Tx) -> list[tuple[str, UUID]]:
        """``(scope, target id)`` of the tenant's document and tender erases not yet completed."""
        ...

    async def save_placement(
        self,
        tx: Tx,
        tenant_id: UUID,
        scope: str,
        target_id: UUID,
        collection_ids: list[UUID],
        placement_json: str,
    ) -> None:
        """Write the erase's placement into its ledger row (created when missing)."""
        ...

    async def saved_placement(self, tx: Tx, scope: str, target_id: UUID) -> str | None:
        """The placement JSON saved by ``save_placement``, or None when the ledger has none."""
        ...

    async def merge_counts(self, tx: Tx, scope: str, target_id: UUID, counts_json: str) -> None:
        """Add keys to the ledger row's ``counts``."""
        ...

    async def close_ledger(
        self, tx: Tx, tenant_id: UUID, scope: str, target_id: UUID
    ) -> tuple[bool, str]:
        """Complete the ledger row once; ``(closed now, its counts JSON)``. A repeat is False."""
        ...

    async def tender_collections(
        self, tx: Tx, tender_id: UUID
    ) -> tuple[list[UUID], dict[UUID, set[int]]]:
        """Collection ids and generations the tender's rows name."""
        ...

    async def erase_rows_left(self, tx: Tx, scope: str, target_id: UUID) -> int:
        """Rows still present: a version's chunk rows, or a tender's chunk and version rows."""
        ...

    async def null_source_keys(self, tx: Tx, version_id: UUID) -> None:
        """Null ``object_key`` and ``wrapped_data_key`` on the retained row of a purged version."""
        ...


class TenantStatus(Protocol):
    """IAM's I-17 (LLD ID-38): whether a tenant still exists."""

    async def tenant_status_code(self, tenant_id: UUID) -> int | None:
        """The HTTP status, or None when nothing answered."""
        ...
