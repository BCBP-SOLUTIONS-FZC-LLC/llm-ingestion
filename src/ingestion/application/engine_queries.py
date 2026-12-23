"""Reads and writes only the engine's own functions need (LLD 9.2).

Implemented in ``infrastructure``. Kept apart from ``ports`` so one engine function can add a
query without touching the ports the stages share. Every method runs in a transaction with the
tenant bound (RLS-1).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol
from uuid import UUID

from ingestion.application.ports import LedgerEntry, Tx


@dataclass(frozen=True)
class StuckVersion:
    """A `received` or `parsing` version with its clocks (sweep J1)."""

    version_id: UUID
    state: str
    hold_reason: str | None
    active_s: int  # since receipt, minus recorded hold time and the hold in progress
    held_for_s: int  # the hold in progress, 0 when none
    attempt: int  # the number in its workflow id (ST-4)


@dataclass(frozen=True)
class VersionData:
    """One version's placement and state, and its chunk rows' ordinal, generation and emptiness."""

    version_id: UUID
    state: str
    tender_id: UUID | None
    collection_id: UUID | None
    physical_collection: str | None
    shard_key: str | None
    index_generation: int | None
    chunks: tuple[tuple[int, int, bool], ...]  # (ordinal, generation, tsv is empty)


@dataclass(frozen=True)
class StageInputs:
    """What the parse, chunk and embed_store functions read from the version row (LLD 4.3.1)."""

    state: str
    object_key: str | None  # nulled at purge
    object_version_id: str
    wrapped_data_key: str | None  # nulled at purge
    size_bytes: int
    sha256: str
    media_type: str
    extension: str | None
    document_id: UUID
    version_number: int
    tender_id: UUID | None
    document_role: str | None
    role_version: int
    knowledge_level: str | None
    collection_id: UUID | None
    index_generation: int | None
    embedding_profile: str | None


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

    async def restore_intent(
        self, tx: Tx, tenant_id: UUID, scope: str, target_id: UUID, started_at: datetime
    ) -> None:
        """Recreate the ledger row from its S3 entry's ``started_at``; an existing row is kept."""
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
        """Rows still present for the scope.

        A version's chunk rows, a tender's chunk and version rows, or every row of the bound
        tenant that the erase empties.
        """
        ...

    async def ledger_entry(self, tx: Tx, scope: str, target_id: UUID) -> LedgerEntry | None:
        """The ledger row with its saved placement and counts (the S3 entry is written from it)."""
        ...

    async def stage_inputs(self, tx: Tx, version_id: UUID) -> StageInputs | None:
        """The row's source columns, role and placement, or None when there is no such version."""
        ...

    async def record_parse(
        self, tx: Tx, version_id: UUID, pages_parsed: int, ocr_pages: int, pages_needs_review: int,
        majority_language: str | None,
    ) -> None:  # fmt: skip
        """Record the parse's counts and the document's majority language on a `parsing` row."""
        ...

    async def null_source_keys(self, tx: Tx, version_id: UUID) -> None:
        """Null ``object_key`` and ``wrapped_data_key`` on the retained row of a purged version."""
        ...


class SweepQueries(Protocol):
    """What the sweeps and the tenant erase read and write (LLD 8.4, 13.4)."""

    async def tenants(self, tx: Tx) -> list[UUID]:
        """Every tenant not yet purged, from ``tenant_registry`` (no row security)."""
        ...

    async def stuck_versions(self, tx: Tx, workflow_bound_s: int) -> list[StuckVersion]:
        """`received` and `parsing` versions that are held or past the active bound (J1)."""
        ...

    async def ingest_attempt(self, tx: Tx, version_id: UUID) -> int:
        """The number in the version's workflow id (its ``manual_retry`` request count, ST-4)."""
        ...

    async def received_older_than(
        self, tx: Tx, min_age_s: int, limit: int
    ) -> list[tuple[UUID, int]]:
        """`received` versions older than ``min_age_s`` with their attempt (J2)."""
        ...

    async def close_stale_reindex(self, tx: Tx, bound: timedelta) -> int:
        """Fail requests stuck ``running`` past ``bound`` (J4)."""
        ...

    async def unfinished_indexed(self, tx: Tx) -> list[UUID]:
        """`indexed` versions J5 finishes: unnotified, or hidden though not deleted."""
        ...

    async def version_data(self, tx: Tx) -> list[VersionData]:
        """Versions with placement, state and chunk facts (J6)."""
        ...

    async def tenant_collections(
        self, tx: Tx
    ) -> tuple[list[tuple[UUID, UUID]], dict[UUID, set[int]]]:
        """``(collection_id, tender_id)`` pairs and generations the bound tenant's rows name."""
        ...

    async def tender_version_ids(self, tx: Tx, tender_id: UUID) -> list[UUID]:
        """The tender's version ids."""
        ...

    async def delete_tenant_rows(self, tx: Tx) -> tuple[int, int, int, int]:
        """Delete the bound tenant's rows; (chunks, tombstones, versions, rows left)."""
        ...

    async def tenant_rows_left(self, tx: Tx) -> int:
        """Rows of the bound tenant the erase empties."""
        ...

    async def mark_tenant_purged(self, tx: Tx, tenant_id: UUID) -> bool:
        """``purging`` to ``purged``; False when the registry did not say ``purging``."""
        ...


class TenantStatus(Protocol):
    """IAM's I-17 (LLD ID-38): whether a tenant still exists."""

    async def tenant_status_code(self, tenant_id: UUID) -> int | None:
        """The HTTP status, or None when nothing answered."""
        ...
