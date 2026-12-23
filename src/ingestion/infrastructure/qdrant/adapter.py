"""Qdrant writes and verification for one collection at one generation (LLD 4.5, 7.7).

Every filter is built by the vendored ``corpusscope`` from a ``ScopeToken`` made locally from the
placement (ID-41), so a delete, count or scroll always carries the four mandatory terms. This
module adds only the version term. Every call carries the shard key (LLD 4.5).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

from qdrant_client import AsyncQdrantClient, models
from qdrant_client.http.exceptions import UnexpectedResponse

from ingestion.corpusscope.filters import delete_filter, scroll_filter
from ingestion.corpusscope.model import TYPE_TENANT, TYPE_TENDER, Level
from ingestion.corpusscope.token import ScopedCollection, ScopeToken
from ingestion.domain.chunks import Chunk, payload
from ingestion.domain.collections import CollectionRef

DISTANCE = models.Distance.COSINE
HNSW = models.HnswConfigDiff(m=16, ef_construct=100)  # design defaults (LLD 4.5)
TOKEN_TTL = timedelta(minutes=5)

# LLD 4.5: the fields that carry a payload index, with their types.
KEYWORD, UUID_T, INTEGER, BOOL = (
    models.PayloadSchemaType.KEYWORD,
    models.PayloadSchemaType.UUID,
    models.PayloadSchemaType.INTEGER,
    models.PayloadSchemaType.BOOL,
)
PAYLOAD_INDEXES: dict[str, models.PayloadSchemaType | models.TextIndexParams] = {
    "tenant_id": UUID_T,
    "tender_id": UUID_T,
    "collection_id": UUID_T,
    "index_generation": INTEGER,
    "is_current": BOOL,
    "document_role": KEYWORD,
    "language": models.TextIndexParams(
        type=models.TextIndexType.TEXT, tokenizer=models.TokenizerType.WORD, lowercase=True
    ),
    "entity_types": KEYWORD,
    "document_id": KEYWORD,
    "document_version_id": UUID_T,
}


def scope_of(
    ref: CollectionRef, *, now: datetime | None = None
) -> tuple[ScopeToken, ScopedCollection]:
    """A short-lived token for exactly one collection at one generation (ID-41)."""
    now = now or datetime.now(UTC)
    c = ScopedCollection(
        id=ref.collection_id,
        type=TYPE_TENANT if ref.document_tender_id is None else TYPE_TENDER,
        level=Level.SEARCH,
        weight=Decimal(1),
        physical_collection=ref.physical_collection,
        shard_key=ref.shard_key,
        tenant_id=ref.tenant_id,
        tender_id=ref.tender_id,
        index_generation=ref.index_generation,
        purge_epoch=0,
    )
    token = ScopeToken.create(
        tenant_id=ref.tenant_id,
        principal_id=None,
        collections=(c,),
        level=Level.SEARCH,
        clamped=False,
        resolved_at=now,
        expires_at=now + TOKEN_TTL,
    )
    return token, c


def _version_term(document_version_id: UUID) -> models.FieldCondition:
    return models.FieldCondition(
        key="document_version_id", match=models.MatchValue(value=str(document_version_id))
    )


def _missing(exc: UnexpectedResponse) -> bool:
    """A ``404`` on a collection: it does not exist, so it holds no point to count or delete."""
    return exc.status_code == 404


class QdrantIndex:
    """Ingestion's Qdrant writer."""

    def __init__(self, client: AsyncQdrantClient) -> None:
        """Wrap an async client built from the service's ``QDRANT_URL``."""
        self._c = client

    async def aclose(self) -> None:
        """Close the client."""
        await self._c.close()

    async def ensure_collection(
        self, physical_collection: str, shard_key: str, dimension: int
    ) -> bool:
        """Create the physical collection and shard key if missing, with every payload index.

        Idempotent. Returns True when this call created the collection. A collection that exists
        with a different vector size is a defect and raises (LLD 7.7: a dimension mismatch holds).
        """
        created = False
        if not await self._c.collection_exists(physical_collection):
            try:
                await self._c.create_collection(
                    collection_name=physical_collection,
                    vectors_config=models.VectorParams(
                        size=dimension, distance=DISTANCE, hnsw_config=HNSW, on_disk=True
                    ),
                    sharding_method=models.ShardingMethod.CUSTOM,
                    on_disk_payload=True,
                )
                created = True
            except UnexpectedResponse as exc:  # another writer created it between check and create
                if exc.status_code != 409 or b"already exists" not in (exc.content or b""):
                    raise
        if not created:
            info = await self._c.get_collection(physical_collection)
            vectors = info.config.params.vectors
            size = vectors.size if isinstance(vectors, models.VectorParams) else None
            if size != dimension:
                raise ValueError(
                    f"{physical_collection}: vector size {size}, the generation needs {dimension}"
                )
        try:
            await self._c.create_shard_key(physical_collection, shard_key)
        except UnexpectedResponse as exc:
            if exc.status_code != 400 or b"already exists" not in (exc.content or b""):
                raise
        for field_name, schema in PAYLOAD_INDEXES.items():
            await self._c.create_payload_index(
                physical_collection, field_name=field_name, field_schema=schema, wait=True
            )
        return created

    async def upsert(
        self,
        physical_collection: str,
        shard_key: str,
        chunks: Sequence[Chunk],
        *,
        is_current: bool = False,
    ) -> None:
        """Batched write, ``wait`` true, the shard key on the request (LLD 7.7 step 5)."""
        points = [
            models.PointStruct(
                id=c.point_id, vector=list(c.vector), payload=payload(c, is_current=is_current)
            )
            for c in chunks
        ]
        await self._c.upsert(
            physical_collection, points=points, wait=True, shard_key_selector=shard_key
        )

    async def count_version(self, ref: CollectionRef, document_version_id: UUID) -> int:
        """Exact count of a version's points at this generation (LLD 7.7 step 7)."""
        try:
            token, c = scope_of(ref)
            base = scroll_filter(token, c.id, now=datetime.now(UTC))
            res = await self._c.count(
                c.physical_collection,
                count_filter=models.Filter(
                    must=[*(base.must or []), _version_term(document_version_id)]
                ),
                exact=True,
                shard_key_selector=c.shard_key,
            )
            return res.count
        except UnexpectedResponse as exc:
            if _missing(exc):
                return 0
            raise

    async def retrieve_ids(self, ref: CollectionRef, point_ids: Sequence[str]) -> set[str]:
        """The ids among ``point_ids`` that exist (LLD 7.7 step 7)."""
        got = await self._c.retrieve(
            ref.physical_collection,
            ids=list(point_ids),
            with_payload=False,
            with_vectors=False,
            shard_key_selector=ref.shard_key,
        )
        return {str(p.id) for p in got}

    async def delete_ids(self, ref: CollectionRef, point_ids: Sequence[str]) -> None:
        """Delete points by id inside the collection (the tail trim, LLD 7.7 step 6).

        The ids are recomputed from rows of one version and generation, and the shard key is on
        the call; a tenant is never named by an id alone, so this is only called with ids that
        ``point_id`` produced for this scope.
        """
        await self._c.delete(
            ref.physical_collection,
            points_selector=models.PointIdsList(points=list(point_ids)),
            wait=True,
            shard_key_selector=ref.shard_key,
        )

    async def delete_version(self, ref: CollectionRef, document_version_id: UUID) -> None:
        """Delete every point of one version at this generation, under the four mandatory terms."""
        try:
            token, c = scope_of(ref)
            base = delete_filter(token, c.id, now=datetime.now(UTC))
            await self._c.delete(
                c.physical_collection,
                points_selector=models.FilterSelector(
                    filter=models.Filter(
                        must=[*(base.must or []), _version_term(document_version_id)]
                    )
                ),
                wait=True,
                shard_key_selector=c.shard_key,
            )
        except UnexpectedResponse as exc:
            if _missing(exc):
                return
            raise

    async def set_role(self, ref: CollectionRef, document_version_id: UUID, role: str) -> None:
        """Set ``document_role`` on a version's points, in place with no re-embed (LLD 10.2)."""
        token, c = scope_of(ref)
        base = scroll_filter(token, c.id, now=datetime.now(UTC))
        await self._c.set_payload(
            c.physical_collection,
            payload={"document_role": role},
            points=models.Filter(must=[*(base.must or []), _version_term(document_version_id)]),
            wait=True,
            shard_key_selector=c.shard_key,
        )

    async def count_generation(self, ref: CollectionRef) -> int:
        """Exact count of every point of the collection at this generation (erase verify)."""
        try:
            token, c = scope_of(ref)
            base = scroll_filter(token, c.id, now=datetime.now(UTC))
            res = await self._c.count(
                c.physical_collection,
                count_filter=base,
                exact=True,
                shard_key_selector=c.shard_key,
            )
            return res.count
        except UnexpectedResponse as exc:
            if _missing(exc):
                return 0
            raise

    async def generation_point_ids(self, ref: CollectionRef) -> set[str]:
        """Every point id of the collection at this generation, under the scoped filter (J6).

        ``scroll_filter`` is corpusscope's (the mandatory terms, no ``is_current``): the read cannot
        widen past the tenant, tender, collection and generation, and hidden points are listed.
        """
        try:
            token, c = scope_of(ref)
            base = scroll_filter(token, c.id, now=datetime.now(UTC))
            ids: set[str] = set()
            offset: Any = None
            while True:
                points, offset = await self._c.scroll(
                    c.physical_collection, scroll_filter=base, limit=1000, offset=offset,
                    with_payload=False, with_vectors=False, shard_key_selector=c.shard_key,
                )  # fmt: skip
                ids.update(str(p.id) for p in points)
                if offset is None:
                    return ids
        except UnexpectedResponse as exc:
            if _missing(exc):
                return set()
            raise

    async def delete_generation(self, ref: CollectionRef) -> None:
        """Delete every point of one collection at one generation, under the four mandatory terms.

        Never tender-wide or tenant-wide: the erase loops per collection and generation (ISO-4).
        """
        try:
            token, c = scope_of(ref)
            base = delete_filter(token, c.id, now=datetime.now(UTC))
            await self._c.delete(
                c.physical_collection,
                points_selector=models.FilterSelector(filter=base),
                wait=True,
                shard_key_selector=c.shard_key,
            )
        except UnexpectedResponse as exc:
            if _missing(exc):
                return
            raise

    async def set_current(
        self, ref: CollectionRef, document_version_id: UUID, is_current: bool
    ) -> None:
        """Flip ``is_current`` on a version's points (the visibility step, LLD 6.4)."""
        token, c = scope_of(ref)
        base = scroll_filter(token, c.id, now=datetime.now(UTC))
        await self._c.set_payload(
            c.physical_collection,
            payload={"is_current": is_current},
            points=models.Filter(must=[*(base.must or []), _version_term(document_version_id)]),
            wait=True,
            shard_key_selector=c.shard_key,
        )


def open_index(url: str, timeout_s: int) -> tuple[QdrantIndex, Callable[[], Awaitable[None]]]:
    """A real client and its index, with the function that closes the client (DEP-1 home)."""
    client = AsyncQdrantClient(url=url, timeout=timeout_s)
    return QdrantIndex(client), client.close
