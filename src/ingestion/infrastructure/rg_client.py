"""Client of R&G's C-I1 (LLD 7.2). HTTP is built only here, through the platform client factory."""

from __future__ import annotations

from typing import Any
from uuid import UUID

import httpx
from fastapicommon.propagation import create_platform_http_client

from ingestion.domain.collections import (
    ActivateOutcome,
    PlacementOutcome,
    ResolveOutcome,
    classify_activate,
    classify_placement,
    classify_resolve,
)

RESOLVE_PATH = "/api/v1/internal/collections/resolve"


class RgClient:
    """Calls R&G; every answer, including no answer, becomes a ``ResolveOutcome``."""

    def __init__(self, base_url: str, timeout_s: float) -> None:
        """``timeout_s`` is the ``rg.timeout_s`` setting (LLD 16)."""
        # forward_identity=False: the caller names the tenant on each call (an event's envelope),
        # and fastapicommon 0.9 drops an explicit identity header when no request context is bound.
        self._http = create_platform_http_client(
            base_url=base_url, timeout=timeout_s, forward_identity=False
        )

    async def resolve(
        self, tenant_id: UUID, tender_id: UUID, tender_restricted: bool | None = None
    ) -> ResolveOutcome:
        """C-I1: resolve or create the tender's collection, with the tenant's ``x-tenant-id``."""
        body: dict[str, Any] = {"tender_id": str(tender_id)}
        if tender_restricted is not None:
            body["tender_restricted"] = tender_restricted
        try:
            r = await self._http.post(
                RESOLVE_PATH, json=body, headers={"x-tenant-id": str(tenant_id)}
            )
        except httpx.HTTPError:
            return classify_resolve(None, None)
        try:
            payload = r.json()
        except ValueError:
            payload = None
        return classify_resolve(r.status_code, payload)

    async def _send(
        self, method: str, path: str, tenant_id: UUID, body: dict[str, Any] | None = None
    ) -> tuple[int | None, Any]:
        try:
            r = await self._http.request(
                method, path, json=body, headers={"x-tenant-id": str(tenant_id)}
            )
        except httpx.HTTPError:
            return None, None
        try:
            return r.status_code, r.json()
        except ValueError:
            return r.status_code, None

    async def placement(self, tenant_id: UUID, collection_id: UUID) -> PlacementOutcome:
        """C-I2: read a collection's placement."""
        return classify_placement(
            *await self._send("GET", f"/api/v1/internal/collections/{collection_id}", tenant_id)
        )

    async def activate(
        self,
        tenant_id: UUID,
        collection_id: UUID,
        generation: int,
        record_version: int,
        observed_embedding_model: str | None = None,
    ) -> ActivateOutcome:
        """C-I4: activate a verified generation; idempotent for the active one."""
        body: dict[str, Any] = {"record_version": record_version}
        if observed_embedding_model is not None:
            body["observed_embedding_model"] = observed_embedding_model
        path = (
            f"/api/v1/internal/collections/{collection_id}/index-generations/{generation}/activate"
        )
        return classify_activate(*await self._send("POST", path, tenant_id, body))

    async def aclose(self) -> None:
        """Close the HTTP client."""
        await self._http.aclose()
