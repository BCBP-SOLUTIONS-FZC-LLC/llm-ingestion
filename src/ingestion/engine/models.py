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


@dataclass(frozen=True)
class Superseded:
    """``supersede_after_cancel``: what was removed; ``already`` marks a repeat (writes nothing)."""

    points_removed: int
    rows_removed: int
    already: bool


@dataclass(frozen=True)
class ReindexPlan:
    """``prepare_reindex``: the retry is cleared to run; ``moved`` says this call made S-06.

    ``keep_ir`` is always true: an ingest pod cannot delete S3 (WK-10), so the IR stays, and
    ``parse`` parses the source again by itself when the IR is gone (LLD 7.3). ``attempt`` is
    the version's count of ``manual_retry`` requests, the number in the workflow id (ST-4).
    """

    keep_ir: bool
    attempt: int
    moved: bool


@dataclass(frozen=True)
class EraseDecision:
    """``erase_should_proceed``: ``proceed``, ``abandon``, ``wait`` (``seconds``) or ``refuse``.

    ``code`` is set for ``refuse`` only: ``iam_unreachable``, ``iam_denied``, ``iam_error`` or
    ``iam_not_configured``.
    """

    decision: str
    seconds: int = 0
    code: str | None = None


@dataclass(frozen=True)
class OpenWork:
    """``list_open_work``: workflow ids to cancel, and erase ids to wait for (tenant scope only)."""

    cancel_ids: tuple[str, ...]
    wait_ids: tuple[str, ...]


@dataclass(frozen=True)
class PlacementRead:
    """``read_placement``: what was saved in the ledger (ids stay in the ledger, not here)."""

    collections: int
    generations: int
    from_saved: int  # collections R&G no longer answers for, kept from an earlier save


@dataclass(frozen=True)
class Fenced:
    """``fence_and_hide``: ``found`` false means never received; ``already`` means a repeat."""

    found: bool
    already: bool


@dataclass(frozen=True)
class Deleted:
    """``delete_points`` and ``delete_rows``: what this call removed (zero on a repeat)."""

    points: int
    chunk_rows: int
    versions: int = 0
    tombstones: int = 0


@dataclass(frozen=True)
class Verified:
    """``verify``: what is left in each store; every count must be zero before the ledger closes."""

    points: int
    rows: int


@dataclass(frozen=True)
class Published:
    """``ledger_and_publish``: ``closed`` is true for the call that completed the ledger row."""

    closed: bool
    events: int
