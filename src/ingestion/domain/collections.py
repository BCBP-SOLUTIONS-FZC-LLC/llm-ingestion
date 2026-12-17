"""Collection resolution outcomes: how Ingestion classifies R&G's C-I1 answer (LLD 7.2).

Pure rules. The table of LLD 7.2 is ``classify_resolve``; nothing here makes a call.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ingestion.domain.reasons import HoldReason, QuarantineReason

TENANT_WIDE_ID = UUID("00000000-0000-7000-8000-4c4c4d000001")
"""R&G's ``TENANT_WIDE`` sentinel: the ``tender_id`` of a tenant collection (R&G LLD 5.7.16).

It goes to R&G, Qdrant and the chunk rows only. A tenant-level ``document_version`` keeps a NULL
``tender_id``, so locks, sibling reads and event payloads use the row's own value.
"""
ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]*")
"""The problem body's ``errorCode`` is read only when it is upper snake (LLD 7.2)."""
PLACEMENT_STATUSES = frozenset({"active", "provisioning"})


@dataclass(frozen=True)
class Placement:
    """What C-I1 answered (R&G's ``PlacementResponse``); stored once on the version (LLD 4.3.1)."""

    collection_id: UUID
    physical_collection: str
    shard_key: str
    knowledge_level: str
    status: str
    active_index_generation: int
    embedding_profile: str | None
    embedding_dimension: int | None
    record_version: int
    created: bool


@dataclass(frozen=True)
class CollectionRef:
    """One collection at one index generation: the scope of every Qdrant call (LLD 4.5).

    ``tender_id`` is the scope's: a tender's id, or the ``TENANT_WIDE`` sentinel for a tenant one.
    """

    tenant_id: UUID
    tender_id: UUID
    collection_id: UUID
    physical_collection: str
    shard_key: str
    index_generation: int

    @property
    def document_tender_id(self) -> UUID | None:
        """The version row's own ``tender_id``: None for a tenant-level collection."""
        return None if self.tender_id == TENANT_WIDE_ID else self.tender_id


@dataclass(frozen=True)
class Placed:
    """Success: store the placement once."""

    placement: Placement


@dataclass(frozen=True)
class Hold:
    """Retry later with capped backoff; the version stays ``received`` (LLD 13.4)."""

    reason: HoldReason


@dataclass(frozen=True)
class Quarantine:
    """Stop: the version is quarantined at once, no retry."""

    reason: QuarantineReason
    cause: str | None
    alert: bool


ResolveOutcome = Placed | Hold | Quarantine


def _error_code(body: Any) -> str | None:
    code = body.get("errorCode") if isinstance(body, dict) else None
    return code if isinstance(code, str) and ERROR_CODE.fullmatch(code) else None


def _contract(cause: str) -> Quarantine:
    return Quarantine(QuarantineReason.COLLECTION_CONTRACT_VIOLATION, cause, alert=True)


def parse_placement(status: int, body: Any) -> Placement | None:
    """R&G's ``PlacementResponse`` as a ``Placement``, or None when a field is missing or bad."""
    try:
        return Placement(
            collection_id=UUID(body["collection_id"]),
            physical_collection=str(body["physical_collection"]),
            shard_key=str(body["shard_key"]),
            knowledge_level=str(body["knowledge_level"]),
            status=str(body["status"]),
            active_index_generation=int(body["active_index_generation"]),
            embedding_profile=body.get("embedding_profile"),
            embedding_dimension=body.get("embedding_dimension"),
            record_version=int(body["record_version"]),
            created=status == 201,
        )
    except KeyError, TypeError, ValueError:
        return None


def classify_resolve(status: int | None, body: Any) -> ResolveOutcome:
    """The C-I1 answer table of LLD 7.2. ``status`` None means no answer (timeout, refused)."""
    if status is None:
        return Hold(HoldReason.RG_UNAVAILABLE)
    code = _error_code(body)
    if status in (200, 201):
        p = parse_placement(status, body)
        if p is None:
            return _contract("malformed_placement")
        return Placed(p) if p.status in PLACEMENT_STATUSES else _contract("unexpected_status")
    if status == 409:
        if code == "COLLECTION_FROZEN":
            return Hold(HoldReason.COLLECTION_FROZEN)
        if code == "COLLECTION_SLOT_UNAVAILABLE":
            return _contract("collection_slot_unavailable")
        if code == "COLLECTION_NOT_PROVISIONED":
            return _contract("collection_not_provisioned")
        return _contract("unknown_409_code")
    if status == 410:
        return Quarantine(QuarantineReason.COLLECTION_PURGING, None, alert=False)
    if status == 503 and code == "SCOPE_STORE_UNAVAILABLE":
        return Hold(HoldReason.SCOPE_STORE_UNAVAILABLE)
    if status in (429, 500, 503) or status >= 500:
        return Hold(HoldReason.RG_UNAVAILABLE)
    return _contract("http_4xx" if 400 <= status < 500 else "unknown_status")


@dataclass(frozen=True)
class Activated:
    """C-I4 answered ``200``: the generation is active (also for a repeat)."""

    active_index_generation: int
    previous: int | None
    record_version: int


@dataclass(frozen=True)
class Reread:
    """``409 OPTIMISTIC_LOCK_CONFLICT``: read the placement again (C-I2), then retry (LLD 7.7)."""


@dataclass(frozen=True)
class Retry:
    """``404``, ``503``, a timeout or no answer: retry later (R&G's lock wait is 5 s)."""


@dataclass(frozen=True)
class NotApplicable:
    """``409 MIGRATION_INCOMPLETE``: a promotion target, activated by C-I8 and not by this call."""


ActivateOutcome = Activated | Reread | Retry | NotApplicable | Hold


def classify_activate(status: int | None, body: Any) -> ActivateOutcome:
    """The C-I4 answer table of LLD 7.7 step 10."""
    if status is None or status in (404, 429, 503) or status >= 500:
        return Retry()
    code = _error_code(body)
    if status == 200:
        try:
            gen = int(body["active_index_generation"])
            prev = body.get("previous")
            return Activated(gen, None if prev is None else int(prev), int(body["record_version"]))
        except KeyError, TypeError, ValueError:
            return Hold(HoldReason.UNCLASSIFIED)
    if status == 409 and code == "OPTIMISTIC_LOCK_CONFLICT":
        return Reread()
    if status == 409 and code == "MIGRATION_INCOMPLETE":
        return NotApplicable()
    # GENERATION_NOT_VERIFIED is a defect; EMBEDDING_PROFILE_MISMATCH needs a person; anything
    # else is unknown. Each is a hold with an alert under the closed list of LLD 22.3.
    return Hold(HoldReason.UNCLASSIFIED)


@dataclass(frozen=True)
class PlacementFound:
    """C-I2 answered ``200``."""

    placement: Placement


@dataclass(frozen=True)
class PlacementGone:
    """C-I2 answered ``404``: R&G has no such collection (the saved placement is used, LLD 8.3)."""


PlacementOutcome = PlacementFound | PlacementGone | Hold


def classify_placement(status: int | None, body: Any) -> PlacementOutcome:
    """C-I2: any well-formed ``200`` is a placement; the caller decides what its status allows.

    R&G answers C-I2 in every collection status (COL-13). ``404`` is gone; no answer or a server
    error holds; anything else is a defect.
    """
    if status == 404:
        return PlacementGone()
    if status == 200:
        p = parse_placement(200, body)
        return PlacementFound(p) if p is not None else Hold(HoldReason.UNCLASSIFIED)
    if status is None or status in (429, 500, 503) or status >= 500:
        return Hold(HoldReason.RG_UNAVAILABLE)
    return Hold(HoldReason.UNCLASSIFIED)
