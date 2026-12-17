"""The pure intake checks of LLD 7.1.4: 1 (key), 3 (size), 4 (format), 5 (role), HEAD length.

Cheapest first, the first failure wins. Checks that need S3, the key service or the decrypt stream
(6 to 8) are not here: they need bytes.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass
from urllib.parse import unquote
from uuid import UUID

from ingestion.domain.reasons import Classified, QuarantineReason, classify

PART_BYTES = 8_388_608
TAG_BYTES = 16
STAGE = "intake"

LANES = {
    "application/pdf": "A",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "A",
    "text/html": "A",
    "text/plain": "A",
    "text/markdown": "A",
    "image/jpeg": "B",
    "image/png": "B",
    "image/tiff": "B",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "C",
    "text/csv": "C",
}
"""The format allowlist by sniffed media type, with its lane (LLD 7.3 "Formats")."""
LEGACY = frozenset(
    {"application/msword", "application/vnd.ms-excel", "application/vnd.ms-powerpoint"}
)
"""``.doc``, ``.xls``, ``.ppt``: rejected with a request for a modern format or PDF."""

_ENCODED = re.compile(r"%(2e|2f|5c|00)", re.IGNORECASE)


@dataclass(frozen=True)
class Check:
    """The verdict: ``failure`` is None when the version passes every check here."""

    failure: Classified | None

    @property
    def ok(self) -> bool:
        """True when nothing failed."""
        return self.failure is None


def _fail(reason: QuarantineReason, cause: str | None = None) -> Check:
    return Check(classify(reason.value, STAGE, cause))


def key_prefix(tenant_id: UUID) -> str:
    """``tenants/{tenant_id}/``; it ends at the slash, so ``tenantA/`` is not ``tenantAB/``."""
    return f"tenants/{tenant_id}/"


def key_is_the_tenants(tenant_id: UUID, object_key: str) -> bool:
    """Check 1: the key is under the tenant's prefix, canonical, with nothing odd in it."""
    if (
        not object_key.startswith(key_prefix(tenant_id))
        or "\\" in object_key
        or "\x00" in object_key
    ):
        return False
    if _ENCODED.search(object_key) or unquote(object_key) != object_key:
        return False  # an encoded dot, slash, backslash or NUL, or any other escape
    rest = object_key[len(key_prefix(tenant_id)) :].split("/")
    return all(seg not in ("", ".", "..") for seg in rest)


def sealed_length(size_bytes: int) -> int:
    """The object's length for ``size_bytes`` of plaintext: 16 bytes of tag per sealed part.

    An empty plaintext is one sealed part of 16 bytes (Tender's reply of 15 December, B2).
    """
    parts = max(1, -(-size_bytes // PART_BYTES))
    return size_bytes + TAG_BYTES * parts


def check_object_key(tenant_id: UUID, object_key: str) -> Check:
    """Check 1. Runs before any S3 or R&G call."""
    if key_is_the_tenants(tenant_id, object_key):
        return Check(None)
    return _fail(QuarantineReason.INPUT_CONTRACT_VIOLATION, "tenant_mismatch")


def check_size(size_bytes: int, limit_bytes: int) -> Check:
    """Check 3: a negative size is refused (contract), over the limit is ``size_exceeded``.

    A size of zero is a real, announced empty file (Tender B2); it goes on and ends as an
    empty extraction, not as a contract violation.
    """
    if size_bytes < 0:
        return _fail(QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")
    if size_bytes > limit_bytes:
        return _fail(QuarantineReason.SIZE_EXCEEDED, "over_limit")
    return Check(None)


def check_head_length(size_bytes: int, head_length: int) -> Check:
    """The ``HEAD`` length must equal ``size_bytes + 16 * max(1, ceil(size_bytes / 8 MiB))``."""
    if head_length != sealed_length(size_bytes):
        return _fail(QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")
    return Check(None)


def check_format(media_type: str) -> Check:
    """Check 4: the allowlist on the sniffed media type."""
    if media_type in LANES:
        return Check(None)
    return _fail(
        QuarantineReason.UNSUPPORTED_FORMAT, "legacy_format" if media_type in LEGACY else "no_lane"
    )


def check_role(role: str, taxonomy: Collection[str]) -> Check:
    """Check 5: the role is in the taxonomy; ``unknown`` is always accepted."""
    if role == "unknown" or role in taxonomy:
        return Check(None)
    return _fail(QuarantineReason.OUT_OF_TAXONOMY)


def run(
    *,
    tenant_id: UUID,
    object_key: str,
    size_bytes: int,
    size_limit_bytes: int,
    media_type: str,
    role: str,
    taxonomy: Collection[str],
) -> Check:
    """Checks 1, 3, 4, 5 in that order; the first failure wins (check 2 is the resolve step)."""
    for result in (
        check_object_key(tenant_id, object_key),
        check_size(size_bytes, size_limit_bytes),
        check_format(media_type),
        check_role(role, taxonomy),
    ):
        if not result.ok:
            return result
    return Check(None)
