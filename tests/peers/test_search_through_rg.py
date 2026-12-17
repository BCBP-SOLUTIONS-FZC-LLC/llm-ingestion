"""A4.9: a document we stored is found through R&G's real search, ``POST /api/v1/search`` (R-1).

Everything on the path is real: R&G's service on 28080 (placement, scope resolution, the lexical
read through our view, the dense search in Qdrant, rerank and judge through the Gateway), R&G's
Gateway on 1975 with a real embedding model behind it (`make gateway-up-ollama` in R&G's repo), our
store stage, and our embed code. Documents are embedded with the profile's document instruction and
R&G embeds the query with its query instruction, as the profile says.

Not real here: no Tender runs, so R&G cannot fetch a pack and uses its own platform default pack; the
answer is then ``206`` with a ``pack`` marker (LLD 6.1, LD-14). No IAM call is made on this path.
The test writes one ``tender_departments`` row, which Tender's event would write in production.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest

from ingestion.application.embed import embed_texts
from ingestion.domain.embedding_profile import parse_profile
from ingestion.infrastructure.gateway_client import GatewayClient
from tests.support_stack import RG_URL, Doc, Env, add_ver, chunks_of, new_doc

pytestmark = pytest.mark.integration
GATEWAY = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:1975")
PROFILE = parse_profile(
    json.loads(Path("tests/data/rg-embedding-profiles-c0ca3be.json").read_text())["profiles"][0]
)
REF = f"{PROFILE.profile_id}@{PROFILE.version}"
TEXTS = [
    "Payment is made within thirty days of an approved invoice.",
    "Bidders must hold a valid trade licence issued in the Emirate of Dubai.",
    "Liquidated damages apply at one tenth of one percent per day of delay.",
]


async def no_sleep(_: float) -> None:
    return None


async def search(
    tenant: uuid.UUID, tender: uuid.UUID, dept: uuid.UUID, query: str
) -> httpx.Response:
    headers = {
        "x-tenant-id": str(tenant),
        "x-user-id": str(uuid.uuid4()),
        "x-departments": f"{dept}:member",
    }
    async with httpx.AsyncClient(base_url=RG_URL, timeout=120) as c:
        return await c.post(
            "/api/v1/search",
            headers=headers,
            json={"query": query, "scope": {"tender_id": str(tender)}},
        )


async def test_a_stored_document_is_found_by_r_and_gs_real_search(corpus_env: Env) -> None:
    env = corpus_env
    d = await new_doc(env)
    dept = uuid.uuid4()
    admin = await env.db.connect()
    try:
        async with admin.transaction():
            await admin.execute("SELECT set_config('app.tenant_id', $1, true)", str(d.tenant))
            await admin.execute(
                "INSERT INTO tender_departments (tenant_id, tender_id, version, department_ids)"
                " VALUES ($1, $2, 1, $3)", d.tenant, d.tender, [dept],
            )  # fmt: skip
    finally:
        await admin.close()

    gw = GatewayClient(GATEWAY, "/v1/embeddings", 60)
    try:  # documents carry the profile's document instruction; the stored text does not
        got = await embed_texts(
            gw, d.tenant, [PROFILE.document_instruction + t for t in TEXTS],
            [len(t.split()) + 4 for t in TEXTS], PROFILE, batch_size=3, attempts=2, payer="tenant", sleep=no_sleep,
        )  # fmt: skip
    finally:
        await gw.aclose()
    assert got.model == PROFILE.expected_model
    v = await add_ver(env, d, 1)
    cs = [
        replace(c, text=TEXTS[c.chunk_ordinal], vector=got.vectors[c.chunk_ordinal],
                embedding_model_version=got.model)
        for c in chunks_of(d, v, len(TEXTS))
    ]  # fmt: skip
    r = await env.stage.run(
        d.tenant, v, cs, dimension=PROFILE.dimension, role_version=1, embedding_profile=REF
    )
    assert r.committed

    first = f"{v}:0"
    # Words the document does not share: only the dense half (our vectors, R&G's query embedding)
    # can find it.
    dense = await ok(d, dept, "how long until the contractor receives the money it is owed")
    assert dense["chunks"][0]["chunk_id"] == first
    assert dense["chunks"][0]["source_half"] == "dense"
    # Words it does share: both halves rank it first, so its fused score is the sum of two lists
    # (RRF, k=60: 2/61), not one (1/61). The lexical half reads our view `ingestion.v_chunk_read_v1`.
    both = await ok(d, dept, "approved invoice thirty days")
    assert both["chunks"][0]["chunk_id"] == first
    assert both["chunks"][0]["fused_score"] > 1.5 / 61
    assert both["chunks"][0]["excerpt"] == TEXTS[0]  # the stored text, without the instruction
    # Another tenant, and a caller from a department that does not own the tender, are both told
    # there is no collection in scope (R&G's scope resolution, not an outage), never our chunks.
    for tenant, department in ((uuid.uuid4(), dept), (d.tenant, uuid.uuid4())):
        denied = await search(tenant, d.tender, department, "approved invoice thirty days")
        assert denied.status_code == 404, denied.text
        assert denied.json()["errorCode"] == "COLLECTION_NOT_FOUND"


async def ok(d: Doc, dept: uuid.UUID, query: str) -> dict[str, Any]:
    """200 or 206, and no marker that says a search half or the embedding was lost."""
    resp = await search(d.tenant, d.tender, dept, query)
    assert resp.status_code in (200, 206), resp.text
    body: dict[str, Any] = resp.json()
    markers = body["verdict"]["degradation_markers"]
    assert (resp.status_code == 206) == bool(markers)
    # Tender is not running here, so the pack falls back to R&G's platform default; the refiner is
    # R&G's own optional step (its 150 ms deadline) and falls back to the raw query.
    assert {m["stage"] for m in markers} <= {"pack", "refine", "rerank"}, markers
    return body
