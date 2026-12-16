"""Intake: the handover message and the decision table of LLD 7.1.3. Pure rules, no I/O."""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import UUID

SHA256 = re.compile(r"[0-9a-f]{64}")
MAX_SIZE_BYTES = 2 * 1024**3  # an archive; the document limit is enforced in intake check 3


class SchemaViolation(ValueError):
    """The payload cannot be read: dead-letter with reason ``schema_violation`` (LLD 7.1.1)."""


@dataclass(frozen=True)
class VersionReceived:
    """``TenderDocumentVersionReceived`` after validation (LLD 7.1.2). No file name exists."""

    tenant_id: UUID
    tender_id: UUID | None
    document_id: UUID
    document_version_id: UUID
    version_number: int
    object_key: str
    object_version_id: str
    wrapped_data_key: str
    data_key_version: int
    media_type: str
    extension: str | None
    size_bytes: int
    sha256: str
    claimed_role: str | None
    role_confidence: float
    role_set_by_person: bool
    role_version: int
    tender_restricted: bool
    duplicate_of_version_id: UUID | None
    is_replacement: bool


def _uuid(p: dict[str, Any], k: str, *, required: bool = True) -> UUID | None:
    v = p.get(k)
    if v is None:
        if required:
            raise SchemaViolation(f"{k} is required")
        return None
    try:
        u = UUID(str(v))
    except ValueError as exc:
        raise SchemaViolation(f"{k} is not a uuid") from exc
    if not isinstance(v, str) or str(u) != v:
        raise SchemaViolation(f"{k} is not a canonical uuid")
    return u


def _int(p: dict[str, Any], k: str, *, minimum: int) -> int:
    v = p.get(k)
    if isinstance(v, bool) or not isinstance(v, int) or v < minimum:
        raise SchemaViolation(f"{k} must be an integer of at least {minimum}")
    return v


def _str(p: dict[str, Any], k: str, *, required: bool = True) -> str | None:
    v = p.get(k)
    if v is None:
        if required:
            raise SchemaViolation(f"{k} is required")
        return None
    if not isinstance(v, str) or not v or "\x00" in v:
        raise SchemaViolation(f"{k} must be a non-empty string")
    return v


def _bool(p: dict[str, Any], k: str, *, default: bool | None = None) -> bool:
    v = p.get(k, default)
    if not isinstance(v, bool):
        raise SchemaViolation(f"{k} must be a boolean")
    return v


def parse_version_received(payload: Any, envelope_tenant: UUID) -> VersionReceived:
    """Validate a handover payload.

    The tenant is the envelope's; a payload field that differs is refused, never trusted
    (LLD 11.2). ``claimed_role`` may be absent (check 4 handles it).
    """
    if not isinstance(payload, dict):
        raise SchemaViolation("payload is not an object")
    tenant = _uuid(payload, "tenant_id")
    if tenant != envelope_tenant:
        raise SchemaViolation("tenant_id differs from the envelope's")
    conf = payload.get("role_confidence", 0)
    if isinstance(conf, bool) or not isinstance(conf, (int, float)) or not 0 <= conf <= 1:
        raise SchemaViolation("role_confidence must be a number from 0 to 1")
    sha = _str(payload, "sha256")
    assert sha is not None
    if not SHA256.fullmatch(sha):
        raise SchemaViolation("sha256 must be 64 lower-case hex characters")
    dkv = payload.get("data_key_version")
    if isinstance(dkv, str) and dkv.isdigit():
        dkv = int(dkv)
    if isinstance(dkv, bool) or not isinstance(dkv, int) or dkv < 0:
        raise SchemaViolation("data_key_version must be a non-negative integer")
    role = payload.get("claimed_role")
    if role is not None and (not isinstance(role, str) or not role or "\x00" in role):
        raise SchemaViolation("claimed_role must be a non-empty string when present")
    assert tenant is not None
    doc, ver = _uuid(payload, "document_id"), _uuid(payload, "document_version_id")
    assert doc is not None and ver is not None
    return VersionReceived(
        tenant_id=tenant,
        tender_id=_uuid(payload, "tender_id", required=False),
        document_id=doc,
        document_version_id=ver,
        version_number=_int(payload, "version_number", minimum=1),
        object_key=_str(payload, "object_key") or "",
        object_version_id=_str(payload, "object_version_id") or "",
        wrapped_data_key=_str(payload, "wrapped_data_key") or "",
        data_key_version=dkv,
        media_type=_str(payload, "media_type") or "",
        extension=_str(payload, "extension", required=False),
        size_bytes=_int(payload, "size_bytes", minimum=0),
        sha256=sha,
        claimed_role=role,
        role_confidence=float(conf),
        role_set_by_person=_bool(payload, "role_set_by_person", default=False),
        role_version=_int(payload, "role_version", minimum=0) if "role_version" in payload else 0,
        tender_restricted=_bool(payload, "tender_restricted", default=False),
        duplicate_of_version_id=_uuid(payload, "duplicate_of_version_id", required=False),
        is_replacement=_bool(payload, "is_replacement"),
    )


class Action(StrEnum):
    """What the consumer does with a handover (the first match of LLD 7.1.3 decides)."""

    IGNORE_TENANT_ENDING = "ignore_tenant_ending"  # 1
    IGNORE_PURGED = "ignore_purged"  # 2
    CONTRACT_VIOLATION = "contract_violation"  # 3: same id, different bytes; alert, no change
    RESTART_RECEIVED = "restart_received"  # 3: a redelivery of a `received` version
    DO_NOTHING = "do_nothing"  # 3: a redelivery of anything else
    QUARANTINE_ROLE_ABSENT = "quarantine_role_absent"  # 4
    QUARANTINE_KEY_CONFLICT = "quarantine_key_conflict"  # 5
    SUPERSEDE = "supersede"  # 6: a higher version is indexed
    RECEIVE = "receive"  # 7: S-01


@dataclass(frozen=True)
class Existing:
    """The row already stored under the message's ``document_version_id``."""

    state: str
    sha256: str
    object_version_id: str


@dataclass(frozen=True)
class Facts:
    """What the consumer read in its transaction before deciding."""

    tenant_status: str | None  # None until the tenant's first event
    tombstone: str | None  # 'deleted', 'restored', 'purged' or None
    existing: Existing | None
    live_key_conflict: bool  # another live row has the same logical key
    higher_indexed: UUID | None  # the `indexed` higher version of the document, if any


def decide(msg: VersionReceived, f: Facts) -> Action:
    """The checks of LLD 7.1.3, in order; the first match decides."""
    if f.tenant_status in ("purging", "purged"):
        return Action.IGNORE_TENANT_ENDING
    if f.tombstone == "purged":
        return Action.IGNORE_PURGED
    if f.existing is not None:
        if f.existing.sha256 != msg.sha256 or f.existing.object_version_id != msg.object_version_id:
            return Action.CONTRACT_VIOLATION
        return Action.RESTART_RECEIVED if f.existing.state == "received" else Action.DO_NOTHING
    if msg.claimed_role is None:
        return Action.QUARANTINE_ROLE_ABSENT
    if f.live_key_conflict:
        return Action.QUARANTINE_KEY_CONFLICT
    if f.higher_indexed is not None:
        return Action.SUPERSEDE
    return Action.RECEIVE
