"""A4.4, A4.5, A4.3 (Qdrant half), ISO-9: the adapter against a real Qdrant v1.20.3 (cluster mode)."""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
from qdrant_client import AsyncQdrantClient, models

from ingestion.corpusscope.qdrant import QdrantScopedReader
from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import CollectionRef
from ingestion.infrastructure.qdrant import QdrantIndex
from ingestion.infrastructure.qdrant.adapter import PAYLOAD_INDEXES, scope_of


def _ref(tenant, tender, cid, coll, sk="sk1", gen=1):  # type: ignore[no-untyped-def]
    return CollectionRef(tenant, tender, cid, coll, sk, gen)


pytestmark = pytest.mark.integration
URL = f"http://localhost:{os.environ.get('ING_QDRANT_REST_PORT', '26335')}"
DIM = 8


@pytest.fixture
async def client() -> AsyncIterator[AsyncQdrantClient]:
    c = AsyncQdrantClient(url=URL, timeout=30)
    yield c
    await c.close()


@pytest.fixture
async def coll(client: AsyncQdrantClient) -> AsyncIterator[str]:
    name = "t_" + uuid.uuid4().hex[:12]
    yield name
    await client.delete_collection(name)


def _chunks(tenant: uuid.UUID, tender: uuid.UUID, coll_id: uuid.UUID, version: uuid.UUID,
            n: int, gen: int = 1, doc: uuid.UUID | None = None) -> list[Chunk]:  # fmt: skip
    doc = doc or uuid.uuid4()
    return [
        Chunk(
            document_version_id=version, chunk_ordinal=i, index_generation=gen,
            collection_id=coll_id, tenant_id=tenant, tender_id=tender, document_id=doc,
            document_version=1, knowledge_level="TENDER", language="en-GB", script_direction="ltr",
            document_role="specification", document_title="t.pdf", text=f"chunk {i}", lane="text",
            parser_id="p", parser_version="1", chunker_version="1", embedding_model_version="m1",
            profile_version="1", profile_ingestion_version="1", language_config_version="1",
            vector=tuple(float(i + 1) if j == i % DIM else 0.1 for j in range(DIM)),
        )
        for i in range(n)
    ]  # fmt: skip


async def test_collection_is_created_once_with_exactly_the_lld_indexes(
    client: AsyncQdrantClient, coll: str
) -> None:
    ix = QdrantIndex(client)
    assert await ix.ensure_collection(coll, "sk1", DIM) is True
    assert await ix.ensure_collection(coll, "sk1", DIM) is False  # create-if-missing
    info = await client.get_collection(coll)
    assert set(info.payload_schema) == set(PAYLOAD_INDEXES)
    got = {k: v.data_type.value for k, v in info.payload_schema.items()}
    assert got == {
        "tenant_id": "uuid", "tender_id": "uuid", "collection_id": "uuid",
        "index_generation": "integer", "is_current": "bool", "document_role": "keyword",
        "language": "text", "entity_types": "keyword", "document_id": "keyword",
        "document_version_id": "uuid",
    }  # fmt: skip
    assert "chunk_id" not in got  # not indexed yet (LLD 4.5)
    params = info.config.params
    assert params.sharding_method == models.ShardingMethod.CUSTOM
    assert params.vectors.distance == models.Distance.COSINE  # type: ignore[union-attr]
    assert info.config.hnsw_config.m == 16 and info.config.hnsw_config.ef_construct == 100


async def test_a_vector_size_mismatch_is_refused(client: AsyncQdrantClient, coll: str) -> None:
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    with pytest.raises(ValueError, match="vector size"):
        await ix.ensure_collection(coll, "sk1", DIM + 1)


async def test_the_real_dimension_of_the_proposed_profile_is_accepted(
    client: AsyncQdrantClient, coll: str
) -> None:
    """768 is R&G's proposed profile dimension (en-nomic-embed-text@1); only the size is used."""
    assert await QdrantIndex(client).ensure_collection(coll, "sk1", 768) is True


async def test_write_verify_and_show_a_version(client: AsyncQdrantClient, coll: str) -> None:
    tenant, tender, cid, version = (uuid.uuid4() for _ in range(4))
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    chunks = _chunks(tenant, tender, cid, version, 5)
    await ix.upsert(coll, "sk1", chunks)
    ref = _ref(tenant, tender, cid, coll)
    token, _ = scope_of(ref)
    assert await ix.count_version(ref, version) == 5
    assert await ix.retrieve_ids(ref, [c.point_id for c in chunks]) == {c.point_id for c in chunks}
    # a missing point is absent from the retrieve (verify shortfall, LLD 7.7 step 7)
    assert await ix.retrieve_ids(ref, [*(c.point_id for c in chunks), str(uuid.uuid4())]) == {
        c.point_id for c in chunks
    }
    # hidden until shown: R&G's own vendored dense search finds nothing, then all five
    reader = QdrantScopedReader(client)
    now = datetime.now(UTC)
    assert await reader.dense_search(token, cid, [1.0] * DIM, 10, now=now) == []
    await ix.set_current(ref, version, True)
    hits = await reader.dense_search(token, cid, [1.0] * DIM, 10, now=now)
    assert {h.payload["chunk_id"] for h in hits} == {c.chunk_id for c in chunks}
    await ix.set_current(ref, version, False)
    assert await reader.dense_search(token, cid, [1.0] * DIM, 10, now=now) == []


async def test_a_repeat_write_changes_nothing(client: AsyncQdrantClient, coll: str) -> None:
    tenant, tender, cid, version = (uuid.uuid4() for _ in range(4))
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    chunks = _chunks(tenant, tender, cid, version, 4)
    await ix.upsert(coll, "sk1", chunks)
    await ix.upsert(coll, "sk1", chunks)
    assert await ix.count_version(_ref(tenant, tender, cid, coll), version) == 4


async def test_delete_ids_removes_only_the_named_points(
    client: AsyncQdrantClient, coll: str
) -> None:
    tenant, tender, cid, version = (uuid.uuid4() for _ in range(4))
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    chunks = _chunks(tenant, tender, cid, version, 5)
    await ix.upsert(coll, "sk1", chunks)
    ref = _ref(tenant, tender, cid, coll)
    await ix.delete_ids(ref, [c.point_id for c in chunks[3:]])
    assert await ix.count_version(ref, version) == 3


async def test_another_generation_is_another_point(client: AsyncQdrantClient, coll: str) -> None:
    tenant, tender, cid, version = (uuid.uuid4() for _ in range(4))
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    await ix.upsert(coll, "sk1", _chunks(tenant, tender, cid, version, 3, gen=1))
    await ix.upsert(coll, "sk1", _chunks(tenant, tender, cid, version, 3, gen=2))
    g1, g2 = _ref(tenant, tender, cid, coll, gen=1), _ref(tenant, tender, cid, coll, gen=2)
    assert await ix.count_version(g1, version) == 3
    assert await ix.count_version(g2, version) == 3
    await ix.delete_version(g1, version)
    assert await ix.count_version(g1, version) == 0
    assert await ix.count_version(g2, version) == 3, "deleting generation 1 left generation 2"


async def test_iso9_two_tenants_in_one_collection_never_see_or_delete_each_other(
    client: AsyncQdrantClient, coll: str
) -> None:
    """LLD 18.5 ISO-9 on a real Qdrant: same physical collection and shard key, two tenants."""
    ta, tb = uuid.uuid4(), uuid.uuid4()
    tender_a, tender_b = uuid.uuid4(), uuid.uuid4()
    ca, cb = uuid.uuid4(), uuid.uuid4()
    va, vb = uuid.uuid4(), uuid.uuid4()
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "shared", DIM)
    await ix.upsert(coll, "shared", _chunks(ta, tender_a, ca, va, 3))
    await ix.upsert(coll, "shared", _chunks(tb, tender_b, cb, vb, 3))
    ra, rb = _ref(ta, tender_a, ca, coll, "shared"), _ref(tb, tender_b, cb, coll, "shared")
    tok_a, _ = scope_of(ra)
    await ix.set_current(ra, va, True)
    await ix.set_current(rb, vb, True)
    hits = await QdrantScopedReader(client).dense_search(
        tok_a, ca, [1.0] * DIM, 20, now=datetime.now(UTC)
    )
    assert hits and {h.payload["tenant_id"] for h in hits} == {str(ta)}
    # A's scope with B's version id deletes nothing of B's, and nothing of A's either
    await ix.delete_version(ra, vb)
    assert await ix.count_version(rb, vb) == 3
    assert await ix.count_version(ra, va) == 3
    # A's scope counting B's version id sees none of B's points
    assert await ix.count_version(ra, vb) == 0
    await ix.delete_version(ra, va)
    assert await ix.count_version(ra, va) == 0
    assert await ix.count_version(rb, vb) == 3


async def test_language_filter_matches_the_primary_subtag(
    client: AsyncQdrantClient, coll: str
) -> None:
    """R&G filters language with MatchText on the primary subtag, so `en` must reach `en-GB`."""
    tenant, tender, cid, version = (uuid.uuid4() for _ in range(4))
    ix = QdrantIndex(client)
    await ix.ensure_collection(coll, "sk1", DIM)
    await ix.upsert(coll, "sk1", _chunks(tenant, tender, cid, version, 2))  # language en-GB
    ref = _ref(tenant, tender, cid, coll)
    token, _ = scope_of(ref)
    await ix.set_current(ref, version, True)
    reader = QdrantScopedReader(client)
    now = datetime.now(UTC)
    hits = await reader.dense_search(token, cid, [1.0] * DIM, 10, now=now, language="en")
    assert len(hits) == 2
    assert await reader.dense_search(token, cid, [1.0] * DIM, 10, now=now, language="ar") == []
