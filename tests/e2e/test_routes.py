"""A1.9 and A5.5, A5.6: routes I-1 to I-5 over HTTP on real Postgres, as the service role.

The app is the real app (platform middleware, error handlers, ``require_tenant``); the requests go
through its ASGI interface. Rows are made by the real store and by plain SQL for quarantine.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import jsonschema
import pytest
import yaml

from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.postgres.status import PgReindex, PgStatus
from ingestion.presentation.main import create_app
from tests.support_stack import Env, add_ver, new_doc, sql, store, tombstone

pytestmark = pytest.mark.integration
SETTINGS = Settings(_env_file=None, environment="test", enable_metrics=False)  # type: ignore[call-arg]


@pytest.fixture
async def http(env: Env) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(SETTINGS, env.app, PgStatus(), PgReindex())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://ingestion"
    ) as c:
        yield c


def as_tenant(d) -> dict[str, str]:  # type: ignore[no-untyped-def]
    return {"x-tenant-id": str(d.tenant)}


async def quarantine(env: Env, d, v: uuid.UUID, reason: str = "parse_timeout") -> None:  # type: ignore[no-untyped-def]
    await sql(
        env,
        d,
        "UPDATE ingestion.document_version SET state='quarantined' WHERE document_version_id=$1",
        v,
    )  # noqa: E501
    await sql(
        env, d,
        "INSERT INTO ingestion.quarantine (quarantine_id, tenant_id, document_version_id, reason, "
        "class, stage_failed, cause) VALUES ($1,$2,$3,$4::ingestion.quarantine_reason,'document',"
        "'parse','slow')", uuid.uuid4(), d.tenant, v, reason,
    )  # fmt: skip


@pytest.mark.parametrize(
    "headers",
    [{}, {"x-tenant-id": "not-a-uuid"}, {"x-tenant-id": "urn:uuid:" + str(uuid.uuid4())}],
)
async def test_every_route_needs_one_tenant_uuid(http: httpx.AsyncClient, headers) -> None:  # type: ignore[no-untyped-def]
    v = uuid.uuid4()
    calls = [
        ("GET", f"/api/v1/internal/documents/{v}"),
        ("GET", "/api/v1/internal/documents"),
        ("GET", f"/api/v1/internal/collections/{v}/status"),
        ("GET", "/api/v1/internal/quarantine"),
        ("POST", f"/internal/reindex/{v}"),
    ]
    for method, path in calls:
        r = await http.request(method, path, headers=headers)
        assert r.status_code == 401, (path, r.status_code, r.text)
        assert r.json()["errorCode"] == "UNAUTHORIZED"


async def test_i2_status_of_an_indexed_version_and_404_for_unknown_and_other_tenants(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    r = await http.get(f"/api/v1/internal/documents/{v}", headers=as_tenant(d))
    assert r.status_code == 200
    body = r.json()
    assert (body["state"], body["is_current"], body["failure_count"]) == ("indexed", True, 0)
    assert body["collection_id"] == str(d.collection) and body["index_generation"] == 1
    assert body["last_quarantine"] == {"reason": None, "stage": None, "cause": None}
    other = {"x-tenant-id": str(uuid.uuid4())}
    for h, vid in ((other, v), (as_tenant(d), uuid.uuid4())):
        r = await http.get(f"/api/v1/internal/documents/{vid}", headers=h)
        assert r.status_code == 404 and r.json()["errorCode"] == "NOT_FOUND"


async def test_i3_pages_by_state_in_order_and_refuses_bad_input(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    ids = [await add_ver(env, d, n) for n in (1, 2, 3)]
    h = as_tenant(d)
    seen: list[str] = []
    cursor = None
    for _ in range(5):
        r = await http.get(
            "/api/v1/internal/documents",
            params={"state": "parsing", "limit": 2, **({"cursor": cursor} if cursor else {})},
            headers=h,
        )
        assert r.status_code == 200
        seen += [i["document_version_id"] for i in r.json()["items"]]
        cursor = r.json()["next_cursor"]
        if cursor is None:
            break
    assert seen == [str(i) for i in ids], "every version once, in (updated_at, id) order"
    none = await http.get("/api/v1/internal/documents", params={"state": "indexed"}, headers=h)
    assert none.json() == {"items": [], "next_cursor": None}
    for params in ({"state": "bogus"}, {"limit": 0}, {"limit": 501}, {"cursor": "xx"}):
        r = await http.get("/api/v1/internal/documents", params=params, headers=h)
        assert r.status_code == 400 and r.json()["errorCode"] == "VALIDATION_FAILED", params


async def test_i4_counts_by_state_and_404_for_a_collection_with_no_version(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    v1, _ = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, v1, 2)
    r = await http.get(f"/api/v1/internal/collections/{d.collection}/status", headers=as_tenant(d))
    assert r.status_code == 200
    assert r.json() == {
        "collection_id": str(d.collection),
        "counts": {"received": 0, "parsing": 1, "indexed": 1, "quarantined": 0, "superseded": 0},
    }
    r = await http.get(f"/api/v1/internal/collections/{uuid.uuid4()}/status", headers=as_tenant(d))
    assert r.status_code == 404


async def test_i5_lists_quarantined_newest_first_without_details(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    a, b = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await quarantine(env, d, a)
    await quarantine(env, d, b, "embed_failure")
    r = await http.get(
        "/api/v1/internal/quarantine", params={"collection_id": str(d.collection)},
        headers=as_tenant(d),
    )  # fmt: skip
    items = r.json()["items"]
    assert [i["document_version_id"] for i in items] == [str(b), str(a)]
    assert items[0]["reason"] == "embed_failure" and items[0]["class"] == "document"
    assert "details" not in items[0] and items[0]["failure_count"] == 1
    page = await http.get("/api/v1/internal/quarantine", params={"limit": 1}, headers=as_tenant(d))
    nxt = await http.get(
        "/api/v1/internal/quarantine",
        params={"limit": 1, "cursor": page.json()["next_cursor"]}, headers=as_tenant(d),
    )  # fmt: skip
    assert [i["document_version_id"] for i in nxt.json()["items"]] == [str(a)]
    assert nxt.json()["next_cursor"] is None


async def test_i1_accepts_a_quarantined_version_once_and_refuses_the_rest(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    h = as_tenant(d)
    q = await add_ver(env, d, 1)
    await quarantine(env, d, q)
    r = await http.post(f"/internal/reindex/{q}", headers=h)
    assert r.status_code == 202 and r.content == b""
    r = await http.post(f"/internal/reindex/{q}", headers=h)
    assert (r.status_code, r.json()["errorCode"]) == (409, "REINDEX_IN_PROGRESS")

    live = await add_ver(env, d, 2)
    await store(env, d, live, 1)
    r = await http.post(f"/internal/reindex/{live}", headers=h)
    assert (r.status_code, r.json()["errorCode"]) == (409, "VERSION_NOT_QUARANTINED")

    gone = await add_ver(env, d, 3)
    await quarantine(env, d, gone)
    await tombstone(env, d, gone, "deleted")
    r = await http.post(f"/internal/reindex/{gone}", headers=h)
    assert (r.status_code, r.json()["errorCode"]) == (409, "DOCUMENT_DELETED")

    r = await http.post(f"/internal/reindex/{uuid.uuid4()}", headers=h)
    assert r.status_code == 404


# --- A1.10: the answers match the checked-in contract, status by status --------------------------

OPENAPI = yaml.safe_load((Path(__file__).parents[2] / "docs/swagger/openapi.yaml").read_text())


def contract(method: str, path: str, status: int) -> dict[str, Any]:
    """The schema the file declares for this answer, with ``$ref`` left for the validator."""
    op = OPENAPI["paths"][path][method.lower()]
    assert status in op["responses"], f"{method} {path} answers {status}: not in the file"
    resp = op["responses"][status]
    if "$ref" in resp:
        resp = OPENAPI["components"]["responses"][resp["$ref"].rsplit("/", 1)[1]]
    content = resp.get("content")
    if not content:
        return {}
    media = "application/json" if "application/json" in content else "application/problem+json"
    return {**content[media]["schema"], "components": OPENAPI["components"]}


def conforms(method: str, template: str, r: httpx.Response) -> None:
    schema = contract(method, template, r.status_code)
    if schema:
        jsonschema.validate(r.json(), schema, format_checker=jsonschema.FormatChecker())
    else:
        assert r.content == b"", "the file declares an empty body"


async def test_every_built_route_answers_as_the_openapi_file_says(
    env: Env, http: httpx.AsyncClient
) -> None:
    d = await new_doc(env)
    h = as_tenant(d)
    ok = await add_ver(env, d, 1)
    await store(env, d, ok, 2)
    q = await add_ver(env, d, 2)
    await quarantine(env, d, q)
    v = uuid.uuid4()
    docs, one = "/api/v1/internal/documents", "/api/v1/internal/documents/{document_version_id}"
    col = "/api/v1/internal/collections/{collection_id}/status"
    checks = [
        ("GET", one, f"{docs}/{ok}", h),
        ("GET", one, f"{docs}/{v}", h),
        ("GET", one, f"{docs}/{v}", {}),
        ("GET", docs, docs, h),
        ("GET", docs, docs + "?state=bogus", h),
        ("GET", col, f"/api/v1/internal/collections/{d.collection}/status", h),
        ("GET", col, f"/api/v1/internal/collections/{v}/status", h),
        ("GET", "/api/v1/internal/quarantine", "/api/v1/internal/quarantine", h),
        ("POST", "/internal/reindex/{document_version_id}", f"/internal/reindex/{q}", h),
        ("POST", "/internal/reindex/{document_version_id}", f"/internal/reindex/{q}", h),
        ("POST", "/internal/reindex/{document_version_id}", f"/internal/reindex/{ok}", h),
        ("POST", "/internal/reindex/{document_version_id}", f"/internal/reindex/{v}", h),
    ]
    for method, template, url, headers in checks:
        r = await http.request(method, url, headers=headers)
        conforms(method, template, r)
