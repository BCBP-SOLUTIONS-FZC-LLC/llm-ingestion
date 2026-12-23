"""What `QdrantIndex` does with a collection that is not there, and with an error that is not that.

A real Qdrant (v1.20.3, cluster mode). A physical collection that was never created, or was
already deleted, answers `404`: a count is zero, a delete has nothing to do and a listing is empty,
so a repeated or late erase finishes (LLD 8.2). Any other error (here a `500`, injected by wrapping
the real client's call) must reach the caller: an erase never reports "nothing there" for a failure.
Our logic only for the injected errors; proves nothing about Qdrant's own error behaviour.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from qdrant_client import AsyncQdrantClient
from qdrant_client.http.exceptions import UnexpectedResponse

from ingestion.domain.collections import CollectionRef
from ingestion.infrastructure.qdrant import QdrantIndex
from ingestion.infrastructure.qdrant.adapter import open_index

pytestmark = pytest.mark.integration
URL = f"http://localhost:{os.environ.get('ING_QDRANT_REST_PORT', '26335')}"
DIM = 8


def ref(physical: str) -> CollectionRef:
    return CollectionRef(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), physical, "sk1", 1)


@pytest.fixture
async def client() -> AsyncIterator[AsyncQdrantClient]:
    c = AsyncQdrantClient(url=URL, timeout=30)
    yield c
    await c.close()


async def test_a_collection_that_does_not_exist_holds_no_point_and_nothing_to_delete(
    client: AsyncQdrantClient,
) -> None:
    index = QdrantIndex(client)
    r = ref("never_" + uuid.uuid4().hex[:12])
    assert await client.collection_exists(r.physical_collection) is False
    assert await index.count_version(r, uuid.uuid4()) == 0
    assert await index.count_generation(r) == 0
    assert await index.generation_point_ids(r) == set()
    await index.delete_version(r, uuid.uuid4())  # no error: there is nothing to delete
    await index.delete_generation(r)
    assert await client.collection_exists(r.physical_collection) is False, "and nothing was created"


class Failing:
    """The real client; the listed calls raise a Qdrant `500`."""

    def __init__(self, inner: AsyncQdrantClient, *names: str) -> None:
        self._inner, self._names = inner, names

    def __getattr__(self, name: str) -> Any:
        if name in self._names:

            async def boom(*a: Any, **k: Any) -> Any:
                raise UnexpectedResponse(500, "Internal Server Error", b"broken", {})

            return boom
        return getattr(self._inner, name)


@pytest.mark.parametrize(
    ("call", "method"),
    [
        ("count_version", "count"),
        ("count_generation", "count"),
        ("generation_point_ids", "scroll"),
        ("delete_version", "delete"),
        ("delete_generation", "delete"),
    ],
)
async def test_an_error_that_is_not_a_missing_collection_reaches_the_caller(
    client: AsyncQdrantClient, call: str, method: str
) -> None:
    index = QdrantIndex(Failing(client, method))  # type: ignore[arg-type]
    r = ref("whatever")
    args = (r, uuid.uuid4()) if call in ("count_version", "delete_version") else (r,)
    with pytest.raises(UnexpectedResponse) as e:
        await getattr(index, call)(*args)
    assert e.value.status_code == 500


async def test_a_collection_created_by_another_writer_in_between_is_not_an_error(
    client: AsyncQdrantClient,
) -> None:
    name = "race_" + uuid.uuid4().hex[:12]

    class Late(Failing):
        async def collection_exists(self, *a: Any, **k: Any) -> bool:
            return False  # the check ran before the other writer created it

    try:
        await QdrantIndex(client).ensure_collection(name, "sk1", DIM)
        again = QdrantIndex(Late(client))  # type: ignore[arg-type]
        assert await again.ensure_collection(name, "sk1", DIM) is False
        info = await client.get_collection(name)
        assert info.config.params.vectors.size == DIM  # type: ignore[union-attr]
    finally:
        await client.delete_collection(name)


async def test_a_create_or_shard_key_error_that_is_not_already_exists_is_raised(
    client: AsyncQdrantClient,
) -> None:
    name = "bad_" + uuid.uuid4().hex[:12]
    with pytest.raises(UnexpectedResponse):
        await QdrantIndex(Failing(client, "create_collection")).ensure_collection(  # type: ignore[arg-type]
            name, "sk1", DIM
        )
    try:
        await QdrantIndex(client).ensure_collection(name, "sk1", DIM)
        with pytest.raises(UnexpectedResponse):
            await QdrantIndex(Failing(client, "create_shard_key")).ensure_collection(  # type: ignore[arg-type]
                name, "sk1", DIM
            )
    finally:
        await client.delete_collection(name)


async def test_open_index_gives_a_working_index_and_the_function_that_closes_it() -> None:
    index, close = open_index(URL, 10)
    name = "open_" + uuid.uuid4().hex[:12]
    try:
        assert await index.ensure_collection(name, "sk1", DIM) is True
    finally:
        await index._c.delete_collection(name)  # noqa: SLF001
        await index.aclose()
    await close()  # closing twice is the owner's call: the client tolerates it
