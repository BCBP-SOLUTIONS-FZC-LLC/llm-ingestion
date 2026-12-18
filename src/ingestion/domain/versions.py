"""A version row as the visibility step and the store see it, and the visibility rule (LLD 6.4).

Pure rules: which version of a logical document is the one visible, and what that changes.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.domain.lifecycle import State

HAS_DATA = frozenset({State.INDEXED, State.SUPERSEDED})
"""States whose chunks exist and are kept (LLD 6.4): ``indexed``, or ``superseded`` with data."""


class Placement(StrEnum):
    """Result of storing the placement (P-1)."""

    STORED = "stored"
    UNCHANGED = "unchanged"  # the same values again: a no-op
    CONFLICT = "conflict"  # different values: a contract defect (LLD 4.3.1)


@dataclass(frozen=True)
class PlacementValues:
    """What C-I1 answered, stored once on the version (LLD 4.3.1)."""

    collection_id: UUID
    physical_collection: str
    shard_key: str
    knowledge_level: str
    index_generation: int
    embedding_profile: str | None = None


@dataclass(frozen=True)
class VersionRow:
    """The fields of ``document_version`` the store and the visibility step read."""

    document_version_id: UUID
    tenant_id: UUID
    tender_id: UUID | None
    document_id: UUID
    version_number: int
    state: State
    collection_id: UUID | None
    physical_collection: str | None
    shard_key: str | None
    index_generation: int | None
    role_version: int
    tombstone: str | None = None  # 'deleted', 'restored', 'purged' or None
    visible: bool = False  # chunk rows currently carry is_current = true
    has_chunks: bool = True  # any chunk row exists; a `superseded` version without one has no data

    def ref(self) -> CollectionRef:
        """The scope of this version's Qdrant calls; a tenant-level one carries the sentinel."""
        if (
            self.collection_id is None
            or self.physical_collection is None
            or self.shard_key is None
            or self.index_generation is None
        ):
            raise ValueError(f"version {self.document_version_id} has no placement yet")
        return CollectionRef(
            self.tenant_id,
            self.tender_id or TENANT_WIDE_ID,
            self.collection_id,
            self.physical_collection,
            self.shard_key,
            self.index_generation,
        )

    @property
    def eligible(self) -> bool:
        """Has data, is not deleted and is not purged (LLD 6.4).

        A `superseded` version that never stored (cancelled, or arrived under a higher one) has no
        chunks and can never be revived: it would become `indexed` with nothing to show.
        """
        has_data = self.state is State.INDEXED or (
            self.state is State.SUPERSEDED and self.has_chunks
        )
        return has_data and self.tombstone not in ("deleted", "purged")


def winner(rows: Sequence[VersionRow]) -> VersionRow | None:
    """The highest ``version_number`` among the eligible versions of one logical document."""
    eligible = [r for r in rows if r.eligible]
    return max(eligible, key=lambda r: r.version_number) if eligible else None


@dataclass(frozen=True)
class Plan:
    """What the visibility step must do for one logical document, in order (LLD 6.4)."""

    hide: tuple[VersionRow, ...]
    show: VersionRow | None
    to_indexed: tuple[VersionRow, ...]  # S-09
    to_superseded: tuple[VersionRow, ...]  # S-07


def plan(rows: Sequence[VersionRow]) -> Plan:
    """The visibility plan: hide every other visible version, show the winner, fix the states."""
    w = winner(rows)
    hide = tuple(r for r in rows if r.visible and r is not w and r.state in HAS_DATA)
    show = w if (w is not None and not w.visible) else None
    to_indexed = (w,) if (w is not None and w.state is State.SUPERSEDED) else ()
    # S-07 is for every *lower* indexed version (LLD 6.4 step 4). A deleted higher version stays
    # indexed: delete and restore change no state except S-07 and S-09 (LLD 6.5).
    to_superseded = tuple(
        r
        for r in rows
        if w is not None and r.state is State.INDEXED and r.version_number < w.version_number
    )
    return Plan(hide, show, to_indexed, to_superseded)
