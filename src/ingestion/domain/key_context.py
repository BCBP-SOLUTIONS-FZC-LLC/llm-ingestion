"""Tender's key context and the outcome of one key unwrap (Tender's reply of 15 December, B1).

The key service is a transit engine with a derived key, so every call carries a context: the
standard base64 of ``<tenant uuid>/document_version/<key row id>``. The tenant comes from the event
envelope, never a payload field. The key row id is the last segment of the event's ``object_key``
(a restored duplicate has its own object, so its own id). The plain data key lives only in memory.
"""

from __future__ import annotations

import base64
import binascii
import re
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from ingestion.domain.reasons import HoldReason

DATA_KEY_BYTES = 32
PURPOSE = "documents"  # the binding purpose of a document key (Platform's PE-D-8, §4.4)
_WRAPPED = re.compile(r"vault:v([1-9][0-9]*):")
KEY_ROW_ID_CAUSE = "key_row_id_invalid"  # an `input_contract_violation` cause (LLD 22.2)


class KeyContextError(ValueError):
    """The key row id in ``object_key`` is not a canonical UUID: an input contract violation."""


def key_row_id(object_key: str) -> UUID:
    """The last path segment of ``object_key``; call it after check 1 has passed."""
    last = object_key.rsplit("/", 1)[-1]
    try:
        row = UUID(last)
    except ValueError:
        raise KeyContextError(KEY_ROW_ID_CAUSE) from None
    if str(row) != last:  # lower case, hyphenated: the only form Tender writes
        raise KeyContextError(KEY_ROW_ID_CAUSE)
    return row


def key_version_of(wrapped_data_key: str) -> int | None:
    """The ``N`` of a ``vault:v<N>:...`` wrapped key, or None when it is not that form."""
    m = _WRAPPED.match(wrapped_data_key)
    return int(m.group(1)) if m else None


def unwrap_context(tenant_id: UUID, object_key: str) -> str:
    """Standard base64, with padding, of ``<tenant>/document_version/<key row id>``."""
    text = f"{tenant_id}/document_version/{key_row_id(object_key)}"
    return base64.b64encode(text.encode()).decode()


@dataclass(frozen=True)
class Unwrapped:
    """The 32-byte data key. ``repr=False``: it must never reach a log or an exception text."""

    data_key: bytes = field(repr=False)


@dataclass(frozen=True)
class UnwrapRefused:
    """The key service refused this key: wrong context, key gone, a bad wrapped key.

    Quarantine (``stage_failure``, ``source_decrypt_failed``); retrying cannot help.
    """

    status: int


@dataclass(frozen=True)
class UnwrapUnavailable:
    """Nothing the document did: the service is down, throttled, or refuses *our* identity.

    Hold and alert (``hold_reason`` says which); never condemn a document for it.
    """

    cause: str

    @property
    def hold_reason(self) -> str:
        """The hold a stage records for this outcome (LLD 22.3, ID-36).

        ``key_access_denied`` when our own credential is refused (a kill-switch, a policy edit, an
        expired entitlement): exempt from the liveness bound, so the document waits and alerts and
        is never quarantined as ``hold_timeout``. ``key_service_unavailable`` for an outage, which
        is bounded like any other hold.
        """
        if self.cause == "access_denied":
            return HoldReason.KEY_ACCESS_DENIED.value
        return HoldReason.KEY_SERVICE_UNAVAILABLE.value

    @property
    def retryable(self) -> bool:
        """False for ``access_denied``.

        Platform's library already re-logged in once, so this is a role or policy problem that is
        Platform's: park the message with a long backoff and alert, do not keep redelivering.
        Everything else (down, throttled, timeout) is retried.
        """
        return self.cause != "access_denied"


UnwrapOutcome = Unwrapped | UnwrapRefused | UnwrapUnavailable


def classify_unwrap(status: int, body: dict[str, Any] | None) -> UnwrapOutcome:
    """One reply of ``POST transit/decrypt/<key>``. The body is never copied into the outcome."""
    if status == 200:
        try:
            key = base64.b64decode(
                str(((body or {}).get("data") or {}).get("plaintext")), validate=True
            )
        except binascii.Error, ValueError:
            return UnwrapRefused(status)
        return Unwrapped(key) if len(key) == DATA_KEY_BYTES else UnwrapRefused(status)
    if status in (400, 404):
        return UnwrapRefused(status)
    if status in (401, 403):
        return UnwrapUnavailable("access_denied")
    return UnwrapUnavailable(f"status_{status}")
