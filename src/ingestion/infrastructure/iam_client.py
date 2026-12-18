"""Client of IAM I-17, ``GET /api/v1/internal/tenants/{id}/plan-context`` (LLD ID-38).

Sends ``x-user-id`` and ``x-tenant-roles`` of ``ingestion-system`` and the path tenant as
``x-tenant-id``. IAM merged its admission of this caller on 11 December 2026 (PR #84, commit
``d29eb10``): ``ingestion-system`` is accepted on I-17 only. Read from IAM's code and checked
against its real image: without ``x-tenant-id`` IAM answers ``401`` (its identity bridge parses
the header as a UUID before the route runs), and ``401`` never purges, so the header is required.

**The platform client factory with ``forward_identity=False``** (fastapicommon 0.9): the default
forwards the bound request context's ``x-user-id`` and ``x-tenant-id``, so a system caller's
identity could become a user's. With it off, only ``traceparent`` and ``x-request-id`` are added and
the three headers below stay as written here. Istio and NetworkPolicy admission are not tested here
(they need the cluster).
"""

from __future__ import annotations

from uuid import UUID

import httpx
from fastapicommon.propagation import create_platform_http_client

CALLER = "ingestion-system"
PATH = "/api/v1/internal/tenants/{tenant_id}/plan-context"
GONE_CODE = "TENANT_NOT_FOUND"
NOT_THE_ANSWER = 502
"""Returned for a ``404`` that is not IAM's "tenant not found" (a wrong route or prefix, a mesh
"no route"). It is a refusal: a purge starts only on ``404`` with ``errorCode`` ``TENANT_NOT_FOUND``
(Ingestion Workers LLD LI-17)."""


def _error_code(r: httpx.Response) -> str | None:
    try:
        body = r.json()
    except ValueError:
        return None
    code = body.get("errorCode") if isinstance(body, dict) else None
    return code if isinstance(code, str) else None


class IamClient:
    """Asks IAM whether a tenant still exists."""

    def __init__(
        self,
        base_url: str,
        timeout_s: float,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        """``timeout_s`` is 5 s by LLD 9 (EA-8). ``transport`` is for tests."""
        self._http = create_platform_http_client(
            base_url=base_url, timeout=timeout_s, transport=transport, forward_identity=False
        )

    async def tenant_status_code(self, tenant_id: UUID) -> int | None:
        """The HTTP status of I-17, or None when nothing answered.

        A ``404`` is reported as ``404`` only when its body says ``errorCode`` ``TENANT_NOT_FOUND``
        (checked against IAM's real image: an unknown route answers ``404`` ``ROUTE_NOT_FOUND``);
        any other ``404`` is reported as ``NOT_THE_ANSWER``.
        """
        try:
            r = await self._http.get(
                PATH.format(tenant_id=tenant_id),
                headers={
                    "x-user-id": CALLER,
                    "x-tenant-roles": CALLER,
                    "x-tenant-id": str(tenant_id),
                },
            )
        except httpx.HTTPError:
            return None
        if r.status_code == 404 and _error_code(r) != GONE_CODE:
            return NOT_THE_ANSWER
        return r.status_code

    async def aclose(self) -> None:
        """Close the connection pool."""
        await self._http.aclose()
