"""Tenant-level documents (R&G D1 to D6, LLD 7.2): a version with no ``tender_id`` goes to the
tenant collection R&G resolves for the ``TENANT_WIDE`` sentinel, on real Postgres, Qdrant and R&G.

The row keeps a NULL ``tender_id``; the sentinel is on the chunk rows, the Qdrant points and the
read view only, and no event carries it. Search through R&G's route is not part of this file.
"""

from __future__ import annotations

import dataclasses
import json
import uuid
from datetime import UTC, datetime

import pytest

from ingestion.application.store import InvalidChunkSet
from ingestion.corpusscope.qdrant import QdrantScopedReader
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.infrastructure.qdrant.adapter import scope_of
from tests.integration.test_erase_version import _erase, _purged_events
from tests.support_rows import as_tenant
from tests.support_stack import (
    DIM,
    Env,
    add_ver,
    chunks_of,
    events,
    found_in_search,
    new_doc,
    new_tenant_doc,
    state_of,
    store,
)

pytestmark = pytest.mark.integration


async def _one(env: Env, d, query: str, *args, role: str = "ing_app_login"):  # type: ignore[no-untyped-def]
    c = await env.db.connect(role)
    try:
        async with as_tenant(c, d.tenant):
            return await c.fetch(query, *args)
    finally:
        await c.close()


def _data(e: dict[str, object]) -> dict[str, object]:
    p = e["payload"]
    return json.loads(p)["data"] if isinstance(p, str) else p["data"]  # type: ignore[index,no-any-return]


async def test_the_sentinel_is_on_chunks_points_and_view_rows_and_never_on_the_version_row(
    env: Env,
) -> None:
    d = await new_tenant_doc(env)
    assert d.tender == TENANT_WIDE_ID
    v = await add_ver(env, d, 1)
    result = await store(env, d, v, 3)
    assert result.committed and await state_of(env, d, v) == "indexed"
    row = await _one(env, d, "SELECT tender_id FROM ingestion.document_version "
                     "WHERE document_version_id = $1", v)  # fmt: skip
    assert row[0]["tender_id"] is None, "the version row keeps its NULL tender_id"
    rows = await _one(env, d, "SELECT DISTINCT tender_id, knowledge_level::text AS lvl "
                      "FROM ingestion.chunk WHERE document_version_id = $1", v)  # fmt: skip
    assert [(r["tender_id"], r["lvl"]) for r in rows] == [(TENANT_WIDE_ID, "TENANT_WIDE")]
    view = await _one(env, d, "SELECT tender_id, collection_id, index_generation, is_current "
                      "FROM ingestion.v_chunk_read_v1 WHERE chunk_id = $1", f"{v}:0",
                    role="rag_app_login")  # fmt: skip
    assert [(r["tender_id"], r["collection_id"], r["index_generation"], r["is_current"])
            for r in view] == [(TENANT_WIDE_ID, d.collection, d.generation, True)]  # fmt: skip
    token, _ = scope_of(CollectionRef(d.tenant, TENANT_WIDE_ID, d.collection, d.physical,
                                      d.shard, d.generation))  # fmt: skip
    hits = await QdrantScopedReader(env.qdrant).dense_search(
        token, d.collection, [1.0] * DIM, 50, now=datetime.now(UTC)
    )
    assert {h.payload["chunk_id"] for h in hits} == {f"{v}:{i}" for i in range(3)}
    assert {(h.payload["tender_id"], h.payload["knowledge_level"]) for h in hits} == {
        (str(TENANT_WIDE_ID), "TENANT_WIDE")
    }
    indexed = [e for e in await events(env, v) if e["event_type"] == "DocumentIndexed"]
    assert len(indexed) == 1 and "tender_id" not in _data(indexed[0])  # schema-checked by `events`


async def test_a_chunk_with_a_tender_id_is_refused_by_a_tenant_collection(env: Env) -> None:
    d = await new_tenant_doc(env)
    v = await add_ver(env, d, 1)
    bad = [dataclasses.replace(c, tender_id=uuid.uuid4()) for c in chunks_of(d, v, 2)]
    with pytest.raises(InvalidChunkSet, match="tender_id"):
        await env.stage.run(d.tenant, v, bad, dimension=DIM, role_version=1)
    assert await state_of(env, d, v) == "parsing", "nothing was written or committed"
    rows = await _one(env, d, "SELECT count(*) AS n FROM ingestion.chunk "
                      "WHERE document_version_id = $1", v)  # fmt: skip
    assert rows[0]["n"] == 0


async def test_a_tender_chunk_set_with_the_sentinel_is_refused_by_a_tender_collection(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    bad = [dataclasses.replace(c, tender_id=TENANT_WIDE_ID) for c in chunks_of(d, v, 2)]
    with pytest.raises(InvalidChunkSet, match="tender_id"):
        await env.stage.run(d.tenant, v, bad, dimension=DIM, role_version=1)


async def test_a_newer_tenant_level_version_supersedes_the_older_one_under_one_lock(
    env: Env,
) -> None:
    d = await new_tenant_doc(env)
    v1 = await add_ver(env, d, 1)
    await store(env, d, v1, 2)
    v2 = await add_ver(env, d, 2)
    await store(env, d, v2, 2, number=2)
    assert await state_of(env, d, v1) == "superseded" and await state_of(env, d, v2) == "indexed"
    assert await found_in_search(env, d) == {f"{v2}:0", f"{v2}:1"}


async def test_erasing_a_tenant_level_version_empties_both_stores_and_sends_no_tender_id(
    env: Env,
) -> None:
    d = await new_tenant_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 3)
    assert await found_in_search(env, d)
    r = await _erase(env, d, v)
    assert (r.outcome, r.points, r.chunk_rows, r.events) == ("erased", 3, 3, 1)
    assert await state_of(env, d, v) == "purged" and await found_in_search(env, d) == set()
    purged = await _purged_events(env, v)
    assert len(purged) == 1 and "tender_id" not in _data(purged[0])
    again = await _erase(env, d, v)
    assert (again.outcome, again.events) == ("already_complete", 0)
