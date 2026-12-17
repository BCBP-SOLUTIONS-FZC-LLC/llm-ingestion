"""The key service: OpenBao's transit engine, ``POST transit/decrypt/<key>`` (Tender B1, B6).

One request per call; retries belong to the activity's retry policy. The reply holds the plain data
key, so nothing here logs, traces or raises with a body. **Plain httpx, not the platform client
factory:** that factory copies the caller's identity and trace headers onto every request, and
Platform's handoff of 15 December 2026 says a key-service call must not carry them. Platform's
``platform-encryption-py`` (PE-OQ-13) is meant to replace this module behind ``KeyService``.
Which identity Ingestion presents in production, and its policy, are Platform's and still open
(LLD OQ-9): the token is handed in. Tender asked for a decrypt-only policy on
``transit/decrypt/tender-erasure-*``.
"""

from __future__ import annotations

from collections.abc import Mapping
from uuid import UUID

import httpx
from fastapicommon.logging import get_logger
from fastapicommon.logging.sanitize import sanitize_fields

from ingestion.domain.intake_checks import key_is_the_tenants
from ingestion.domain.key_context import (
    PURPOSE,
    KeyContextError,
    UnwrapOutcome,
    Unwrapped,
    UnwrapRefused,
    UnwrapUnavailable,
    classify_unwrap,
    key_row_id,
    key_version_of,
    unwrap_context,
)

log = get_logger(__name__)

KEY_NAME = "tender-erasure-{tenant_id}"  # the deployment's template (Tender B1)
MOUNT = "transit"


def _audited(out: UnwrapOutcome, audit: Mapping[str, object]) -> UnwrapOutcome:
    """One audit line per decrypt that reached the key service: who, which, what happened.

    Never the data key, the wrapped key or the token (Platform's PE-OQ-11; its LLD 10.4 control 5).
    """
    if isinstance(out, Unwrapped):
        outcome, detail = "unwrapped", ""
    elif isinstance(out, UnwrapRefused):
        outcome, detail = "refused", str(out.status)
    else:
        outcome, detail = "unavailable", out.cause
    log.info("key_unwrap", **sanitize_fields({**audit, "outcome": outcome, "detail": detail}))
    return out


class OpenBaoKeyService:
    """Unwraps a tenant's data keys."""

    def __init__(
        self,
        base_url: str,
        token: str,
        timeout_s: float,
        *,
        key_name: str = KEY_NAME,
        mount: str = MOUNT,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        """``timeout_s`` is 5 s by LLD 9 (key service). ``transport`` is for fault injection."""
        self._http = httpx.AsyncClient(base_url=base_url, timeout=timeout_s, transport=transport)
        self._token, self._key_name, self._mount = token, key_name, mount

    async def unwrap(
        self,
        tenant_id: UUID,
        object_key: str,
        wrapped_data_key: str,
        *,
        document_version_id: UUID,
        event_id: UUID,
        correlation_id: str,
    ) -> UnwrapOutcome:
        """Raises ``KeyContextError`` when ``object_key`` is not the tenant's or has no key row id.

        Intake check 1 (the key is under ``tenants/{tenant}/``, ID-40) runs here too, before the
        key service is called, so a caller that forgot it cannot unwrap another tenant's key.
        """
        if not key_is_the_tenants(tenant_id, object_key):
            raise KeyContextError("tenant_mismatch")
        context = unwrap_context(tenant_id, object_key)
        path = f"/v1/{self._mount}/decrypt/{self._key_name.format(tenant_id=tenant_id)}"
        key_version = key_version_of(wrapped_data_key)
        audit = {
            "tenant_id": str(tenant_id),
            "document_version_id": str(document_version_id),
            "key_row_id": str(key_row_id(object_key)),
            "purpose": PURPOSE,
            "key_version": key_version if key_version is not None else "unknown",
            "event_id": str(event_id),
            "correlation_id": correlation_id,
        }
        try:
            r = await self._http.post(
                path,
                headers={"X-Vault-Token": self._token},
                json={"ciphertext": wrapped_data_key, "context": context},
            )
        except httpx.HTTPError:
            return _audited(UnwrapUnavailable("unreachable"), audit)
        try:
            body = r.json()
        except ValueError:
            body = None
        out = classify_unwrap(r.status_code, body if isinstance(body, dict) else None)
        return _audited(out, audit)

    async def aclose(self) -> None:
        """Close the connection pool."""
        await self._http.aclose()
