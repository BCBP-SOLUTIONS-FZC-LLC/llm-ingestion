"""A2.2 and A2.9: the key unwrap against a real OpenBao holding Tender's test key.

OpenBao is the compose service (dev mode); the key is Tender's published test key restored from its
backup; the token has only the decrypt-only policy Tender asked Platform for. Platform's own
identity and policy are not tested here (LLD OQ-9).
"""

import base64
import logging
from collections.abc import AsyncIterator
from uuid import uuid4

import httpx
import pytest
from structlog.testing import capture_logs

from ingestion.domain.key_context import (
    KeyContextError,
    UnwrapOutcome,
    Unwrapped,
    UnwrapRefused,
    UnwrapUnavailable,
)
from ingestion.infrastructure.key_service import OpenBaoKeyService
from tests import support_tender_object as t

pytestmark = pytest.mark.integration

VERSION = uuid4()
EVENT = uuid4()
CORRELATION = "corr-test-1"


async def _unwrap(svc: OpenBaoKeyService, tenant, key, wrapped):  # type: ignore[no-untyped-def]
    return await svc.unwrap(
        tenant,
        key,
        wrapped,
        document_version_id=VERSION,
        event_id=EVENT,
        correlation_id=CORRELATION,
    )


@pytest.fixture(scope="module")
def token() -> str:
    return t.prepare_openbao()


@pytest.fixture
async def svc(token: str) -> AsyncIterator[OpenBaoKeyService]:
    s = OpenBaoKeyService(t.OPENBAO_URL, token, 5)
    yield s
    await s.aclose()


@pytest.mark.parametrize("o", [t.A, t.B, t.C])
async def test_every_test_object_unwraps_to_tenders_published_data_key(
    svc: OpenBaoKeyService, o: t.Obj
) -> None:
    for key in (t.object_key(o, uuid4()), t.object_key(o)):  # under a tender, tenant-level
        out = await _unwrap(svc, t.TENANT, key, o.wrapped_key)
        assert isinstance(out, Unwrapped) and out.data_key == t.data_key(o)


async def test_a_wrong_row_id_or_tenant_is_refused_and_a_bad_wrapped_key_is_refused(
    svc: OpenBaoKeyService,
) -> None:
    wrong_row = await _unwrap(svc, t.TENANT, t.object_key(t.B), t.A.wrapped_key)
    assert wrong_row == UnwrapRefused(400)
    other = f"tenants/{t.TENANT}/documents/{uuid4()}"
    assert await _unwrap(svc, t.TENANT, other, t.A.wrapped_key) == UnwrapRefused(400)
    assert await _unwrap(svc, t.TENANT, t.object_key(t.A), "vault:v1:AAAA") == UnwrapRefused(400)
    # another tenant has no key of this name: nothing to unwrap with (the key is that tenant's own)
    stranger = uuid4()
    own_key = f"tenants/{stranger}/documents/{uuid4()}"
    out = await _unwrap(svc, stranger, own_key, t.A.wrapped_key)
    assert isinstance(out, UnwrapRefused) and out.status in (400, 404)
    # check 1 runs inside `unwrap`: another tenant's object key never reaches the key service
    with pytest.raises(KeyContextError, match="tenant_mismatch"):
        await _unwrap(svc, stranger, t.object_key(t.A), t.A.wrapped_key)


async def test_our_own_access_failures_and_an_outage_hold_never_quarantine(token: str) -> None:
    denied = OpenBaoKeyService(t.OPENBAO_URL, "not-a-token", 5)
    down = OpenBaoKeyService("http://127.0.0.1:9", token, 2)  # a closed port
    try:
        got = await _unwrap(denied, t.TENANT, t.object_key(t.A), t.A.wrapped_key)
        assert got == UnwrapUnavailable("access_denied")
        assert await _unwrap(
            down, t.TENANT, t.object_key(t.A), t.A.wrapped_key
        ) == UnwrapUnavailable("unreachable")
    finally:
        await denied.aclose()
        await down.aclose()


async def test_an_object_key_without_a_key_row_id_is_a_contract_violation(
    svc: OpenBaoKeyService,
) -> None:
    with pytest.raises(KeyContextError):
        await _unwrap(svc, t.TENANT, f"tenants/{t.TENANT}/documents/not-a-uuid", t.A.wrapped_key)


def test_the_token_can_only_decrypt(token: str) -> None:
    """The least-privilege shape Tender asked Platform for: no encrypt, no key reads."""
    body = {"plaintext": "AAAA", "context": t.A.context_b64}
    enc = httpx.post(
        f"{t.OPENBAO_URL}/v1/transit/encrypt/{t.KEY_NAME}",
        json=body,
        headers={"X-Vault-Token": token},
    )
    assert enc.status_code == 403
    info = httpx.get(
        f"{t.OPENBAO_URL}/v1/transit/keys/{t.KEY_NAME}", headers={"X-Vault-Token": token}
    )
    assert info.status_code == 403


async def test_no_data_key_reaches_a_log_an_exception_or_an_outcome_text(
    token: str, caplog: pytest.LogCaptureFixture
) -> None:
    """ADV-6: a scan of everything the three paths emit, success, refusal and outage."""
    caplog.set_level(logging.DEBUG)  # every logger, httpx and httpcore included
    ok = OpenBaoKeyService(t.OPENBAO_URL, token, 5)
    down = OpenBaoKeyService("http://127.0.0.1:9", token, 2)
    outcomes: list[UnwrapOutcome] = []
    errors: list[str] = []
    with capture_logs() as audit:  # the structured audit lines of the key client
        try:
            for o in (t.A, t.B, t.C):
                outcomes.append(await _unwrap(ok, t.TENANT, t.object_key(o), o.wrapped_key))
            outcomes.append(await _unwrap(ok, t.TENANT, t.object_key(t.B), t.A.wrapped_key))
            outcomes.append(await _unwrap(down, t.TENANT, t.object_key(t.A), t.A.wrapped_key))
            try:
                await _unwrap(ok, t.TENANT, f"tenants/{t.TENANT}/documents/x", t.A.wrapped_key)
            except KeyContextError as e:
                errors += [str(e), repr(e)]
        finally:
            await ok.aclose()
            await down.aclose()
    assert len([e for e in audit if e["event"] == "key_unwrap"]) == 5  # the audit text is scanned
    seen = "\n".join(
        [
            caplog.text,
            repr(audit),
            *(repr(o) for o in outcomes),
            *(str(o) for o in outcomes),
            *errors,
        ]  # fmt: skip
    )
    assert "transit/decrypt/" in caplog.text  # the scan sees the transport's own log lines
    for o in (t.A, t.B, t.C):
        raw = t.data_key(o)
        for needle in (
            o.data_key_b64,
            raw.hex(),
            base64.urlsafe_b64encode(raw).decode(),
            repr(raw),
        ):
            assert needle not in seen
    assert "X-Vault-Token" not in seen and token not in seen


class _Recorder(httpx.AsyncBaseTransport):
    """Passes every request to the real network and keeps the headers it sent."""

    def __init__(self) -> None:
        self.seen: list[httpx.Headers] = []
        self._real = httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request.headers)
        return await self._real.handle_async_request(request)


async def test_the_call_carries_no_identity_or_trace_header_even_inside_a_request_context(
    token: str,
) -> None:
    """Platform's handoff (PE-OQ-13): the key service must not get the caller's identity headers.

    The control shows the platform client factory WOULD send them in the same context.
    """
    from fastapicommon.context import RequestContext, request_context_scope
    from fastapicommon.context.models import CurrentUser
    from fastapicommon.propagation import create_platform_http_client

    ctx = RequestContext(
        request_id="req-1",
        correlation_id="corr-1",
        user=CurrentUser(user_id="u-1", tenant_id=str(t.TENANT), roles=("admin",)),
    )
    leaks = {"x-user-id", "x-tenant-id", "x-tenant-roles", "x-request-id", "x-correlation-id"}
    control, ours = _Recorder(), _Recorder()
    with request_context_scope(ctx):
        platform = create_platform_http_client(base_url=t.OPENBAO_URL, transport=control)
        await platform.get("/v1/sys/health")
        await platform.aclose()
        svc = OpenBaoKeyService(t.OPENBAO_URL, token, 5, transport=ours)
        out = await _unwrap(svc, t.TENANT, t.object_key(t.A), t.A.wrapped_key)
        await svc.aclose()
    assert leaks <= {k.lower() for k in control.seen[0]}, "the control must show the leak"
    assert isinstance(out, Unwrapped)
    sent = {k.lower() for k in ours.seen[0]}
    assert not (leaks & sent) and "traceparent" not in sent and "tracestate" not in sent
    assert "x-vault-token" in sent


async def test_every_decrypt_leaves_one_audit_line_with_who_which_and_what_happened(
    token: str,
) -> None:
    """Platform's PE-OQ-11: tenant, document reference, correlation id and outcome, no key."""
    ok = OpenBaoKeyService(t.OPENBAO_URL, token, 5)
    down = OpenBaoKeyService("http://127.0.0.1:9", token, 2)
    try:
        with capture_logs() as cap:
            await _unwrap(ok, t.TENANT, t.object_key(t.A), t.A.wrapped_key)  # success
            await _unwrap(ok, t.TENANT, t.object_key(t.B), t.A.wrapped_key)  # refusal
            await _unwrap(down, t.TENANT, t.object_key(t.A), t.A.wrapped_key)  # outage
            with pytest.raises(KeyContextError):  # never reaches the key service: no line
                await _unwrap(ok, t.TENANT, f"tenants/{t.TENANT}/documents/x", t.A.wrapped_key)
    finally:
        await ok.aclose()
        await down.aclose()
    lines = [e for e in cap if e["event"] == "key_unwrap"]
    assert [(e["outcome"], e["detail"]) for e in lines] == [
        ("unwrapped", ""), ("refused", "400"), ("unavailable", "unreachable")
    ]  # fmt: skip
    assert [e["key_row_id"] for e in lines] == [str(t.A.row_id), str(t.B.row_id), str(t.A.row_id)]
    assert {(e["purpose"], e["key_version"], e["event_id"]) for e in lines} == {
        ("documents", 1, str(EVENT))
    }  # fmt: skip
    for e in lines:
        assert e["tenant_id"] == str(t.TENANT) and e["document_version_id"] == str(VERSION)
        assert e["correlation_id"] == CORRELATION
        assert set(e) == {"event", "log_level", "tenant_id", "document_version_id", "key_row_id",
                          "purpose", "key_version", "event_id", "outcome", "detail",
                          "correlation_id"}  # fmt: skip
