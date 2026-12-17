"""Input and output models of the engine functions: ids, counts and codes only (INT-8)."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class VersionState:
    """EA-3 ``version_state``: what a workflow needs to decide its next move."""

    document_version_id: UUID
    state: str
    tombstone: str | None
    hold_reason: str | None
    role_version: int
    has_collection: bool


@dataclass(frozen=True)
class CollectionPlacement:
    """``resolve_collection``: where the version's chunks go (R&G's C-I1 answer, stored once)."""

    collection_id: UUID
    physical_collection: str
    shard_key: str
    index_generation: int
    stored_now: bool


@dataclass(frozen=True)
class Admitted:
    """EA-4 ``admit_version``: ``admitted``, or the seconds to wait (a hold is recorded)."""

    admitted: bool
    wait_s: int = 0


@dataclass(frozen=True)
class HoldRecorded:
    """EA-2 ``record_hold``: the reason recorded, whether this call set it, and whether to alert."""

    hold_reason: str
    set: bool
    alert: bool


@dataclass(frozen=True)
class HoldReleased:
    """EA-2 ``release_hold``: whether this call cleared a hold."""

    released: bool


@dataclass(frozen=True)
class Quarantined:
    """EA-1 ``quarantine_version``: what was written; ``already`` marks a repeat of the attempt."""

    reason: str
    klass: str
    stage: str
    cause: str | None
    failure_count: int
    already: bool
