"""Our HTTP clients when a real peer answers badly or not at all (LLD 13.3, EM-6, ID-38).

Every case uses the real peer or a real unreachable port. A bad body is the real answer with its
body replaced on the way back: fault injection wrapping the real transport, not a stand-in peer.
"""

from __future__ import annotations

import os
import uuid

import httpx
import pytest

from ingestion.domain.collections import (
    Retry,
    classify_activate,
    classify_placement,
    classify_resolve,
)
from ingestion.infrastructure.gateway_client import GatewayClient
from ingestion.infrastructure.iam_client import IamClient
from ingestion.infrastructure.key_service import OpenBaoKeyService
from ingestion.infrastructure.rg_client import RgClient
from tests import support_tender_object as t
from tests.support_stack import RG_URL

pytestmark = pytest.mark.integration
DEAD = "http://127.0.0.1:1"  # nothing listens: the connection is refused
GATEWAY = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:1975")


class Recorder(httpx.AsyncBaseTransport):
    """Forwards to the real peer, remembers what was sent and the status that came back, and with
    ``body`` set returns that body (not JSON) in place of the peer's own: fault injection wrapping
    the real transport, not a stand-in peer."""

    def __init__(self, body: bytes | None = None) -> None:
        self._real = httpx.AsyncHTTPTransport()
        self._body = body
        self.sent: list[httpx.Headers] = []
        self.status: int | None = None

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.sent.append(request.headers)
        r = await self._real.handle_async_request(request)
        await r.aread()
        self.status = r.status_code
        if self._body is None:
            return httpx.Response(r.status_code, headers=r.headers, content=r.content)
        return httpx.Response(
            r.status_code, headers={"content-type": "text/html"}, content=self._body
        )


NOT_JSON = b"<html>not json</html>"


def with_transport(client: RgClient, transport: httpx.AsyncBaseTransport) -> RgClient:
    client._http = httpx.AsyncClient(  # noqa: SLF001
        base_url=RG_URL, timeout=5, transport=transport
    )
    return client


async def test_r_and_g_not_answering_is_the_hold_of_the_classification_table() -> None:
    c = RgClient(DEAD, 1.0)
    try:
        tenant, coll = uuid.uuid4(), uuid.uuid4()
        assert await c.resolve(tenant, uuid.uuid4()) == classify_resolve(None, None)
        assert await c.placement(tenant, coll) == classify_placement(None, None)
        got = await c.activate(tenant, coll, 1, 1, observed_embedding_model="nomic-embed-text")
        assert got == classify_activate(None, None)
        assert isinstance(got, Retry)
    finally:
        await c.aclose()


async def test_r_and_g_answering_with_a_body_that_is_not_json_is_classified_by_its_status() -> None:
    rec = Recorder(NOT_JSON)
    c = with_transport(RgClient(RG_URL, 5.0), rec)
    try:
        tenant = uuid.uuid4()
        assert await c.resolve(tenant, uuid.uuid4()) == classify_resolve(rec.status, None)
        assert rec.status is not None
        assert await c.placement(tenant, uuid.uuid4()) == classify_placement(rec.status, None)
    finally:
        await c.aclose()


async def test_the_gateway_takes_the_residency_mode_and_the_correlation_id_per_call() -> None:
    rec = Recorder()
    g = GatewayClient(GATEWAY, "/v1/embeddings", 60)
    g._http = httpx.AsyncClient(base_url=GATEWAY, timeout=60, transport=rec)  # noqa: SLF001
    try:
        tenant = uuid.uuid4()
        await g.embed(
            tenant, ["a clause"], payer="tenant", residency_mode="strict", correlation_id="corr-1"
        )
    finally:
        await g.aclose()
    sent = rec.sent[0]
    assert sent["x-residency-mode"] == "strict"
    assert sent["x-correlation-id"] == "corr-1", "an explicit correlation id survives (LLD 15.4)"
    assert sent["x-tenant-id"] == str(tenant) and sent["x-payer"] == "tenant"
    assert rec.status is not None, "the real Gateway answered"


async def test_iam_not_answering_is_no_status_so_a_purge_never_proceeds() -> None:
    c = IamClient(DEAD, 1)
    try:
        assert await c.tenant_status_code(uuid.uuid4()) is None
    finally:
        await c.aclose()


async def test_the_key_service_answering_with_a_body_that_is_not_json_does_not_unwrap() -> None:
    from ingestion.domain.key_context import Unwrapped

    svc = OpenBaoKeyService(t.OPENBAO_URL, t.prepare_openbao(), 5, transport=Recorder(NOT_JSON))
    try:
        out = await svc.unwrap(
            t.TENANT, t.object_key(t.A), t.A.wrapped_key,
            document_version_id=uuid.uuid4(), event_id=uuid.uuid4(), correlation_id="c",
        )  # fmt: skip
        assert not isinstance(out, Unwrapped)
    finally:
        await svc.aclose()
