"""The closed lists of quarantine reasons (LLD 22.2) and hold reasons (LLD 22.3).

A reason, stage or cause outside these lists is a defect: it ends as ``stage_failure`` /
``unclassified`` and alerts (LLD 7.8). The lists are data so a test can compare them with the LLD.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class QuarantineReason(StrEnum):
    """Every quarantine reason of LLD 22.2."""

    UNSUPPORTED_FORMAT = "unsupported_format"
    SIZE_EXCEEDED = "size_exceeded"
    VIRUS_SCAN_FAILURE = "virus_scan_failure"
    OUT_OF_TAXONOMY = "out_of_taxonomy"
    EMPTY_EXTRACTION = "empty_extraction"
    PARSE_TIMEOUT = "parse_timeout"
    EMBED_FAILURE = "embed_failure"
    STORE_FAILURE = "store_failure"
    COLLECTION_CONTRACT_VIOLATION = "collection_contract_violation"
    COLLECTION_PURGING = "collection_purging"
    INPUT_CONTRACT_VIOLATION = "input_contract_violation"
    LIMIT_EXCEEDED = "limit_exceeded"
    STAGE_FAILURE = "stage_failure"


class HoldReason(StrEnum):
    """Every hold reason of LLD 22.3 (stored on the row, returned by I-2, a metric label)."""

    COLLECTION_FROZEN = "collection_frozen"
    TENANT_COLLECTION_UNRESOLVED = "tenant_collection_unresolved"
    ADMISSION = "admission"
    RG_UNAVAILABLE = "rg_unavailable"
    SCOPE_STORE_UNAVAILABLE = "scope_store_unavailable"
    KEY_SERVICE_UNAVAILABLE = "key_service_unavailable"
    KEY_ACCESS_DENIED = "key_access_denied"
    SOURCE_THROTTLED = "source_throttled"
    OCR_UNAVAILABLE = "ocr_unavailable"
    GATEWAY_QUOTA = "gateway_quota"
    RESIDENCY_CAPACITY = "residency_capacity"
    PROFILE_UNAVAILABLE = "profile_unavailable"
    QDRANT_UNAVAILABLE = "qdrant_unavailable"
    DATABASE_UNAVAILABLE = "database_unavailable"
    DEPENDENCY_PAUSED = "dependency_paused"
    RETRIES_EXHAUSTED = "retries_exhausted"
    UNCLASSIFIED = "unclassified"


EXEMPT_FROM_LIVENESS = frozenset(
    {
        HoldReason.COLLECTION_FROZEN,
        HoldReason.TENANT_COLLECTION_UNRESOLVED,
        HoldReason.ADMISSION,
        HoldReason.KEY_ACCESS_DENIED,
    }
)
"""Holds not counted against the liveness bound (ST-2, ID-23, ID-36)."""


@dataclass(frozen=True)
class Entry:
    """One row of LLD 22.2: where it can happen, which causes, its class and remediations."""

    stages: frozenset[str]  # empty means any stage
    causes: frozenset[str]  # empty means the reason has no named cause
    classes: frozenset[str]  # D document, C contract, P platform
    remediations: frozenset[str]


def _e(stages: str, causes: str, classes: str, remediations: str) -> Entry:
    def s(x: str) -> frozenset[str]:
        return frozenset(p.strip() for p in x.split(",") if p.strip())

    return Entry(s(stages), s(causes), s(classes), s(remediations))


R = QuarantineReason
REGISTRY: dict[QuarantineReason, Entry] = {
    R.UNSUPPORTED_FORMAT: _e("intake,parse", "legacy_format,no_lane", "D", "replace_source"),
    R.SIZE_EXCEEDED: _e("intake", "over_limit", "D", "replace_source"),
    R.VIRUS_SCAN_FAILURE: _e(
        "intake", "infected,scan_inconclusive", "D", "replace_source,contact_support"
    ),
    R.OUT_OF_TAXONOMY: _e("intake", "", "D", "supply_role"),
    R.EMPTY_EXTRACTION: _e("parse,chunk", "near_empty_yield,zero_chunks", "D", "replace_source"),
    R.PARSE_TIMEOUT: _e("parse", "stage_timeout,workflow_timeout", "P", "retry_later"),
    R.EMBED_FAILURE: _e(
        "embed",
        "retry_exhausted,model_version_mismatch,invalid_vector,token_limit_exceeded,"
        "gateway_contract_violation",
        "P,C",
        "retry_later,contact_support",
    ),
    R.STORE_FAILURE: _e(
        "store", "retry_exhausted,db_rejection,verify_shortfall", "P", "retry_later"
    ),
    R.COLLECTION_CONTRACT_VIOLATION: _e(
        "intake,store",
        "unknown_409_code,http_4xx,unknown_status,collection_slot_unavailable,"
        "collection_not_provisioned,malformed_placement,unexpected_status",
        "C",
        "contact_support",
    ),
    R.COLLECTION_PURGING: _e("intake", "", "P", ""),
    R.INPUT_CONTRACT_VIOLATION: _e(
        "intake,parse",
        "role_absent,version_key_conflict,tenant_mismatch,size_mismatch,plaintext_hash_mismatch,key_row_id_invalid",
        "C",
        "contact_support",
    ),
    R.LIMIT_EXCEEDED: _e(
        "parse",
        "page_cap,decompressed_bytes,expansion_ratio,child_time,child_memory",
        "D",
        "replace_source",
    ),
    R.STAGE_FAILURE: _e(
        "",
        "stage_timeout,corrupt_file,password_protected,source_unavailable,source_decrypt_failed,"
        "hold_timeout,dlq_drained,unclassified",
        "D,P",
        "",
    ),
}


@dataclass(frozen=True)
class Classified:
    """A triple that is in the registry, or the unclassified fallback with its alert."""

    reason: QuarantineReason
    stage: str
    cause: str | None
    alert: bool


def classify(reason: str, stage: str, cause: str | None = None) -> Classified:
    """Return the triple if the registry knows it; else ``stage_failure`` / ``unclassified``."""
    try:
        r = QuarantineReason(reason)
    except ValueError:
        return Classified(QuarantineReason.STAGE_FAILURE, stage, "unclassified", alert=True)
    e = REGISTRY[r]
    stage_ok = not e.stages or stage in e.stages
    cause_ok = (cause is None and not e.causes) or (cause is not None and cause in e.causes)
    if r is QuarantineReason.OUT_OF_TAXONOMY or r is QuarantineReason.COLLECTION_PURGING:
        cause_ok = cause is None
    if stage_ok and cause_ok:
        return Classified(r, stage, cause, alert=cause in ("infected", "unclassified"))
    return Classified(QuarantineReason.STAGE_FAILURE, stage, "unclassified", alert=True)


def hold(reason: str) -> HoldReason:
    """The hold reason, or ``unclassified`` for a code outside the closed list (it alerts)."""
    try:
        return HoldReason(reason)
    except ValueError:
        return HoldReason.UNCLASSIFIED
