"""A6.5, the client half: IAM I-17 against IAM's real image (``iam-org-membership``).

The peer runs in our compose stack (``make iam-up``, profile ``iam``; ``IAM_PEER_URL``, default
port 28181) at IAM's merge of PR #84 (``d29eb10``). Only the app-layer admission is tested; Istio and NetworkPolicy need a
cluster (the proof column says staging). A tenant that exists is not created here: the real
answers tested are ``404`` for an unknown tenant, and the refusals.
"""

import os
from uuid import UUID, uuid4

import httpx
import pytest
from fastapicommon.context import RequestContext, request_context_scope
from fastapicommon.context.models import CurrentUser

from ingestion.engine import EraseDecision, erase_should_proceed
from ingestion.infrastructure.iam_client import CALLER, PATH, IamClient
from tests.integration.test_engine_erase import registry
from tests.support_engine import engine_ctx, purge_intent
from tests.support_stack import Env

pytestmark = pytest.mark.integration

BASE = os.environ.get("IAM_PEER_URL", "http://127.0.0.1:28181")


def _identity(tenant: UUID | None = None) -> dict[str, str]:
    h = {"x-user-id": CALLER, "x-tenant-roles": CALLER}
    return {**h, "x-tenant-id": str(tenant)} if tenant else h


async def test_an_unknown_tenant_answers_404_which_is_what_lets_a_purge_proceed() -> None:
    c = IamClient(BASE, 5)
    try:
        assert await c.tenant_status_code(uuid4()) == 404
    finally:
        await c.aclose()


async def test_a_wrong_route_answers_404_but_not_the_answer_so_it_never_proves_a_gone_tenant() -> (
    None
):
    """IAM answers 404 ROUTE_NOT_FOUND for an unknown route (checked on the real image). A bare 404
    must not start a purge: only 404 with TENANT_NOT_FOUND does, so this is reported as 502."""
    c = IamClient(BASE + "/wrong-prefix", 5)
    try:
        assert await c.tenant_status_code(uuid4()) == 502
    finally:
        await c.aclose()


async def test_iam_refuses_the_identity_without_a_tenant_header_so_the_header_is_needed() -> None:
    """The control for the fix: the first client sent no ``x-tenant-id`` and got 401."""
    t = uuid4()
    async with httpx.AsyncClient(base_url=BASE, timeout=5) as c:
        without = await c.get(PATH.format(tenant_id=t), headers=_identity())
        with_it = await c.get(PATH.format(tenant_id=t), headers=_identity(t))
    assert (without.status_code, with_it.status_code) == (401, 404)


async def test_ingestion_system_is_admitted_on_i17_only() -> None:
    t = uuid4()
    async with httpx.AsyncClient(base_url=BASE, timeout=5) as c:
        locale = await c.get(f"/api/v1/internal/tenants/{t}/locale", headers=_identity(t))
        write = await c.post("/api/v1/internal/tenants", json={}, headers=_identity(t))
    assert locale.status_code == 403 and write.status_code == 403


class _Recorder(httpx.AsyncBaseTransport):
    def __init__(self) -> None:
        self.seen: list[httpx.Headers] = []
        self._real = httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request.headers)
        return await self._real.handle_async_request(request)


async def test_a_bound_request_context_cannot_replace_the_system_identity() -> None:
    ctx = RequestContext(
        request_id="req-1",
        correlation_id="corr-1",
        user=CurrentUser(user_id="a-user", tenant_id=str(uuid4()), roles=("admin",)),
    )
    rec = _Recorder()
    c = IamClient(BASE, 5, transport=rec)
    t = uuid4()
    try:
        with request_context_scope(ctx):
            assert await c.tenant_status_code(t) == 404
    finally:
        await c.aclose()
    sent = rec.seen[0]
    assert sent["x-user-id"] == CALLER and sent["x-tenant-id"] == str(t)
    assert sent["x-request-id"] == "req-1", "the correlation header is added, identity is not"
    assert "x-correlation-id" not in sent, (
        "a gap, not a design: the library sends it with identity only (LLD 15.4)"
    )


async def test_a_purging_tenant_that_iam_does_not_know_proceeds_on_the_real_404(env: Env) -> None:
    iam = IamClient(BASE, 5.0)
    ctx, rg = engine_ctx(env, iam)
    try:
        t = uuid4()
        await registry(env, t, "purging")
        await purge_intent(env, t)
        assert await erase_should_proceed(ctx, t, "tenant", t) == EraseDecision("proceed")
    finally:
        await iam.aclose()
        await rg.aclose()
