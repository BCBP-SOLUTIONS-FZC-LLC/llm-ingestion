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

    ``code`` is set for ``refuse``: ``iam_unreachable``, ``iam_denied``, ``iam_error`` or
    ``iam_not_configured``; and for the ``wait`` of the soak: ``tenant_soak`` (IAM's ``wait``, a
    ``200``, has none: the workflow refuses after the second of those only).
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
    objects: int = 0  # ``delete_objects``: S3 object versions and delete markers
    caches: int = 0  # ``delete_caches``: Valkey keys


@dataclass(frozen=True)
class Verified:
    """``verify``: what is left in each store; every count must be zero before the ledger closes."""

    points: int
    rows: int
    objects: int = 0  # S3 object versions and delete markers under the scope's prefixes
    caches: int = 0  # Valkey keys of the scope


@dataclass(frozen=True)
class Published:
    """``ledger_and_publish``: ``closed`` is true for the call that completed the ledger row."""

    closed: bool
    events: int


@dataclass(frozen=True)
class TenantErased:
    """``erase_tenant``: the passes it took (the last two found nothing) and what it removed."""

    passes: int
    points: int
    chunk_rows: int
    objects: int
    caches: int


@dataclass(frozen=True)
class J1Result:
    """Sweep J1 (stuck versions).

    ``quarantined`` versions; ``not_cancelled`` left because their workflow did not acknowledge
    a cancel; ``alerts`` are holds that alert instead of quarantining (``collection_frozen``,
    ``admission``, ``key_access_denied``: exempt from the liveness bound, ST-2).
    """

    quarantined: int
    not_cancelled: int
    alerts: int


@dataclass(frozen=True)
class J2Result:
    """Sweep J2 (orphaned start): `received` versions past the interval, and those it started."""

    checked: int
    started: int


@dataclass(frozen=True)
class J3Result:
    """Sweep J3 (dead-letter drain).

    Dead letters ``redriven``, poison handovers quarantined as ``dlq_drained`` (``drained``),
    messages ``left`` on the queue, and ``erase_pages``: erase events, which are never drained.
    """

    redriven: int
    drained: int
    left: int
    erase_pages: int


@dataclass(frozen=True)
class J4Result:
    """Sweep J4 (the ``reindex_request`` half): requests closed ``failed`` after the bound."""

    closed: int


@dataclass(frozen=True)
class J5Result:
    """Sweep J5: `indexed` versions that were unfinished, and how many this pass finished."""

    unfinished: int
    finished: int


@dataclass(frozen=True)
class J6Report:
    """Sweep J6, report only (it repairs nothing): what Qdrant, rows and S3 disagree on."""

    orphan_points: int
    missing_points: int
    empty_tsv_rows: int
    terminal_content: int
    orphan_objects: int

    @property
    def clean(self) -> bool:
        """True when every count is zero."""
        counts = (
            self.orphan_points, self.missing_points, self.empty_tsv_rows,
            self.terminal_content, self.orphan_objects,
        )  # fmt: skip
        return not any(counts)


@dataclass(frozen=True)
class J8Result:
    """Sweep J8 (the ledger check).

    ``entries`` read from S3; ``found_data`` completed ones that still found data (erased again
    when ``replay``, counted in ``replayed``); ``resumed`` incomplete ones taken up; and
    ``skipped_tenant`` tenant erases left to the gate (a tenant purge is not replayed blind);
    ``malformed`` entries that name no scope, target or tenant, or a tenant entry whose target is
    not its own tenant or whose id is not the one its scope and target give (read, counted, never
    acted on); ``registry_disagrees`` valid tenant entries whose tenant the registry does not
    call `purging` or `purged` (a restore reverted it): counted, nothing written or erased.
    """

    entries: int
    found_data: int
    replayed: int
    resumed: int
    skipped_tenant: int
    malformed: int = 0
    registry_disagrees: int = 0


@dataclass(frozen=True)
class Parsed:
    """``parse``: where the IR is (an object key in our working bucket) and what the run did.

    Counts only. ``ocr_pages`` are the pages lane B read (cache hits included); ``ocr_calls`` are
    the Gateway calls this run made; ``cache_hits`` are pages a former attempt had finished.
    """

    ir_key: str
    pages: int
    pages_needs_review: int
    ocr_pages: int
    ocr_calls: int
    cache_hits: int


@dataclass(frozen=True)
class Chunked:
    """``chunk``: where the chunk set is (OQ-20: our working bucket) and how many chunks."""

    chunk_set_key: str
    chunks: int


@dataclass(frozen=True)
class Stored:
    """``embed_store``: steps 1 to 11 of LLD 7.7, and the lower versions to cancel (EA-7).

    ``cancel_ids`` are ``ingest:{document_version_id}:{attempt}`` of every lower version of the
    same document that is still `received` or `parsing`: the workflow cancels them and then calls
    ``supersede_after_cancel`` for each.
    """

    chunks: int
    committed: bool
    indexed_notified: bool
    cancel_ids: tuple[str, ...] = ()
