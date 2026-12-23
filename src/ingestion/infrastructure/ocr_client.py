"""Client of the Model Gateway ``ocr`` route (LLD 7.3 lane B). HTTP is built only here.

Sends one page as one chat call (R&G's answer of 22 December 2026; the route is local and not
merged on their side). The page is a JPEG already flattened onto white (``parsing.render``). Retries
and holds live in ``application.parse``; this client makes one request and classifies the answer.
"""

from __future__ import annotations

import base64
from typing import Any
from uuid import UUID

import httpx
from fastapicommon.propagation import create_platform_http_client

from ingestion.domain.ocr import PROMPT, OcrOutcome, classify_ocr

MODEL = "ocr"
"""The Gateway task class. The real model behind it is the Gateway's (a local stand-in today)."""
PAYERS = frozenset({"tenant", "platform"})


class GatewayOcrClient:
    """Sends one page; every answer, including no answer, becomes an ``OcrOutcome``."""

    def __init__(self, base_url: str, path: str, timeout_s: float) -> None:
        """``path`` and ``timeout_s`` are the ``ocr.*`` settings (LLD 16)."""
        self._http = create_platform_http_client(
            base_url=base_url, timeout=timeout_s, forward_identity=False
        )
        self._path = path

    async def read(
        self, tenant_id: UUID, jpeg: bytes, *, payer: str, correlation_id: str = ""
    ) -> OcrOutcome:
        """POST the page with the tenant and payer headers (the same as ``embed``, EM-5)."""
        if payer not in PAYERS:
            raise ValueError(f"payer must be one of {sorted(PAYERS)}")
        headers = {"x-tenant-id": str(tenant_id), "x-payer": payer}
        if correlation_id:
            headers["x-correlation-id"] = correlation_id
        url = "data:image/jpeg;base64," + base64.b64encode(jpeg).decode("ascii")
        body = {
            "model": MODEL,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": PROMPT},
                {"type": "image_url", "image_url": {"url": url}},
            ]}],
        }  # fmt: skip
        try:
            r = await self._http.post(self._path, json=body, headers=headers)
        except httpx.HTTPError:
            return classify_ocr(None, None)
        answer: Any
        try:
            answer = r.json()
        except ValueError:
            answer = None
        return classify_ocr(r.status_code, answer, r.headers.get("retry-after"))

    async def aclose(self) -> None:
        """Close the HTTP client."""
        await self._http.aclose()
