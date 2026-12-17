"""Client of the Model Gateway ``embed`` route (LLD 7.6). HTTP is built only here.

Not R&G's query-time client: no 300 ms timeout and no breaker. ``timeout_s`` is the route's
timeout (``embed.timeout_s``, 120 s by EM-1); retries and holds live in ``application.embed``.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID

import httpx
from fastapicommon.propagation import create_platform_http_client

from ingestion.domain.embedding import EmbedOutcome, classify_embed

MODEL = "embed"
"""The Gateway task class (R&G 05e884e ``TASK_EMBED``). The real model is the Gateway's profile."""


PAYERS = frozenset({"tenant", "platform"})


class GatewayClient:
    """Sends one embed request; every answer, including no answer, becomes an ``EmbedOutcome``."""

    def __init__(self, base_url: str, path: str, timeout_s: float) -> None:
        """``path`` and ``timeout_s`` are the ``embed.*`` settings (LLD 16)."""
        # forward_identity=False: the caller names the tenant on each call (an event's envelope),
        # and fastapicommon 0.9 drops an explicit identity header when no request context is bound.
        self._http = create_platform_http_client(
            base_url=base_url, timeout=timeout_s, forward_identity=False
        )
        self._path = path

    async def embed(
        self,
        tenant_id: UUID,
        texts: Sequence[str],
        *,
        payer: str,
        residency_mode: str | None = None,
        correlation_id: str = "",
    ) -> EmbedOutcome:
        """POST ``{"model": "embed", "input": [...]}`` with the tenant and payer headers (EM-5).

        ``payer`` is who the tokens are charged to (Commercial CD-40): ``tenant`` for work done on
        a tenant's behalf, which is every ingest a tenant's upload starts; ``platform`` for platform
        reference collections and platform-started re-index campaigns.
        """
        if payer not in PAYERS:
            raise ValueError(f"payer must be one of {sorted(PAYERS)}")
        headers = {"x-tenant-id": str(tenant_id), "x-payer": payer}
        if residency_mode:
            headers["x-residency-mode"] = residency_mode
        if correlation_id:
            headers["x-correlation-id"] = correlation_id
        try:
            r = await self._http.post(
                self._path, json={"model": MODEL, "input": list(texts)}, headers=headers
            )
        except httpx.HTTPError:
            return classify_embed(None, None)
        body: Any
        try:
            body = r.json()
        except ValueError:
            body = None
        return classify_embed(r.status_code, body, r.headers.get("retry-after"))

    async def aclose(self) -> None:
        """Close the HTTP client."""
        await self._http.aclose()
