"""The I-17 client's reading of IAM's answers: our logic only, proves nothing about IAM.

IAM's real image answers `404 TENANT_NOT_FOUND` for a tenant it never had (`tests/peers/test_iam_i17.py`
runs that where the image is); every other answer and every failure of the wire is scripted through
the client's own ``transport=``. A purge starts only on a `404` that says `TENANT_NOT_FOUND`.
"""

from __future__ import annotations

import uuid

import httpx
import pytest

from ingestion.infrastructure.iam_client import CALLER, NOT_THE_ANSWER, IamClient

T = uuid.uuid4()


async def status(response: httpx.Response | Exception) -> int | None:
    def handler(request: httpx.Request) -> httpx.Response:
        if isinstance(response, Exception):
            raise response
        return response

    client = IamClient("http://iam.invalid", 1.0, transport=httpx.MockTransport(handler))
    try:
        return await client.tenant_status_code(T)
    finally:
        await client.aclose()


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (httpx.Response(404, json={"errorCode": "TENANT_NOT_FOUND"}), 404),
        (httpx.Response(404, json={"errorCode": "ROUTE_NOT_FOUND"}), NOT_THE_ANSWER),
        (httpx.Response(404, json={"errorCode": 404}), NOT_THE_ANSWER),
        (httpx.Response(404, json=["TENANT_NOT_FOUND"]), NOT_THE_ANSWER),
        (httpx.Response(404, json={}), NOT_THE_ANSWER),
        (httpx.Response(404, content=b"<html>no route</html>"), NOT_THE_ANSWER),
        (httpx.Response(404), NOT_THE_ANSWER),
        (httpx.Response(200, json={"plan": "x"}), 200),
        (httpx.Response(403, json={}), 403),
        (httpx.Response(503, content=b"down"), 503),
    ],
)
async def test_only_a_404_that_names_the_missing_tenant_counts_as_gone(
    response: httpx.Response, expected: int
) -> None:
    assert await status(response) == expected


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("slow"),
        httpx.RemoteProtocolError("reset"),
    ],
)
async def test_no_answer_is_none_and_never_a_purge(error: Exception) -> None:
    assert await status(error) is None


async def test_the_call_names_the_system_caller_and_the_tenant_in_the_path_and_header() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={})

    client = IamClient("http://iam.invalid", 1.0, transport=httpx.MockTransport(handler))
    await client.tenant_status_code(T)
    await client.aclose()
    (r,) = seen
    assert r.url.path == f"/api/v1/internal/tenants/{T}/plan-context"
    assert (r.headers["x-user-id"], r.headers["x-tenant-roles"], r.headers["x-tenant-id"]) == (
        CALLER, CALLER, str(T),
    )  # fmt: skip
