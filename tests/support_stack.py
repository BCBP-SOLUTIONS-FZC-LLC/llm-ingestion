"""The real-stack fixture and helpers shared by the integration tests (Postgres, PgBouncer,
Qdrant, R&G's service). The store runs as the worker role, ``ing_activity_login`` (LLD 3.3)."""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest
from eventcommon import Envelope
from qdrant_client import AsyncQdrantClient

from ingestion.application.intake import CONSUMER
from ingestion.application.ports import Once
from ingestion.application.store import (
    StoreStage,
)
from ingestion.corpusscope.qdrant import QdrantScopedReader
from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef, Placed
from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.migrate import migrate
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.inbox import PgInbox
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.roles import PgRoles
from ingestion.infrastructure.postgres.tx import PgTxRunner
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.qdrant import QdrantIndex
from ingestion.infrastructure.qdrant.adapter import scope_of
from ingestion.infrastructure.rg_client import RgClient
from tests.support_db import ADMIN_DSN, Db, create_db, drop_db
from tests.support_rows import add_version, as_tenant

DIM = 8
RG_URL = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")
QDRANT = f"http://localhost:{os.environ.get('ING_QDRANT_REST_PORT', '26335')}"
BOUNCER = os.environ.get("ING_PGBOUNCER_PORT", "25536")


@dataclass
class Env:
    db: Db
    stage: StoreStage
    qdrant: AsyncQdrantClient
    index: QdrantIndex
    rg: RgClient
    runner: PgTxRunner  # the worker role (ing_activity_login)
    app: PgTxRunner  # the service role (ing_app_login): consumers and routes
    inbox: PgInbox  # eventcommon's ledger on that role's pool
    collections: list[str]
    pools: list[Any]


async def build_env(d: Db) -> Env:
    """The store stage, pools and clients on database ``d``."""
    settings = Settings(_env_file=None, environment="test")  # type: ignore[call-arg]
    pool = await create_pool(
        d.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/"), "t", settings
    )
    app_pool = await create_pool(
        d.dsn("ing_app_login").replace(":25435/", f":{BOUNCER}/"), "t", settings
    )
    qd = AsyncQdrantClient(url=QDRANT, timeout=30)
    rg = RgClient(RG_URL, 5.0)
    runner = PgTxRunner(pool)
    index = QdrantIndex(qd)
    return Env(
        d,
        StoreStage(runner, PgVersions(), PgChunks(), index, rg, PgOutbox(), PgIntents(), PgRoles()),
        qd,
        index,
        rg,
        runner,
        PgTxRunner(app_pool),
        PgInbox(app_pool),
        [],
        [pool, app_pool],
    )


async def close_env(e: Env) -> None:
    for name in e.collections:
        await e.qdrant.delete_collection(name)
    await e.qdrant.close()
    await e.rg.aclose()
    for pool in e.pools:
        await pool.drain_and_close()


@pytest.fixture
async def env() -> AsyncIterator[Env]:
    d = await create_db()
    e = await build_env(d)
    yield e
    await close_env(e)
    await drop_db(d)


@pytest.fixture
async def corpus_env() -> AsyncIterator[Env]:
    """Our code on the stack's own ``llm_corpus`` (not a throwaway database), the database R&G's
    running service reads. For the tests that go through R&G's real routes (A4.9)."""
    await migrate(ADMIN_DSN)  # idempotent; R&G's migrations came first when its service started
    e = await build_env(Db("llm_corpus"))
    yield e
    await close_env(e)


@dataclass
class Doc:
    tenant: uuid.UUID
    tender: uuid.UUID
    document: uuid.UUID
    collection: uuid.UUID
    physical: str
    shard: str
    generation: int


async def new_doc(env: Env, tenant: uuid.UUID | None = None) -> Doc:
    """A real placement from R&G's C-I1 for a fresh tenant and tender."""
    tenant, tender = tenant or uuid.uuid4(), uuid.uuid4()
    out = await env.rg.resolve(tenant, tender)
    assert isinstance(out, Placed), out
    p = out.placement
    env.collections.append(p.physical_collection)
    return Doc(tenant, tender, uuid.uuid4(), p.collection_id, p.physical_collection, p.shard_key,
               p.active_index_generation)  # fmt: skip


async def new_tenant_doc(env: Env, tenant: uuid.UUID | None = None) -> Doc:
    """A real tenant collection from R&G's C-I1, asked with the TENANT_WIDE sentinel (R&G D1)."""
    tenant = tenant or uuid.uuid4()
    out = await env.rg.resolve(tenant, TENANT_WIDE_ID)
    assert isinstance(out, Placed), out
    p = out.placement
    assert (p.knowledge_level, p.status) == ("TENANT_WIDE", "active"), p
    env.collections.append(p.physical_collection)
    return Doc(tenant, TENANT_WIDE_ID, uuid.uuid4(), p.collection_id, p.physical_collection,
               p.shard_key, p.active_index_generation)  # fmt: skip


def level_of(d: Doc) -> str:
    return "TENANT_WIDE" if d.tender == TENANT_WIDE_ID else "TENDER"


async def add_ver(env: Env, d: Doc, n: int, state: str = "parsing") -> uuid.UUID:
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return await add_version(
                c, d.tenant, state=state,
                tender_id=None if d.tender == TENANT_WIDE_ID else d.tender,
                document_id=d.document, version_number=n, collection_id=d.collection,
                physical_collection=d.physical, shard_key=d.shard, knowledge_level=level_of(d),
            )  # fmt: skip
    finally:
        await c.close()


def chunks_of(d: Doc, version: uuid.UUID, n: int, number: int = 1) -> list[Chunk]:
    return [
        Chunk(
            document_version_id=version, chunk_ordinal=i, index_generation=d.generation,
            collection_id=d.collection, tenant_id=d.tenant, tender_id=d.tender,
            document_id=d.document, document_version=number, knowledge_level=level_of(d),
            language="en", script_direction="ltr", document_role="specification",
            document_title="t.pdf", text=f"v{number} clause {i}", lane="text", parser_id="p",
            parser_version="1", chunker_version="1", embedding_model_version="m1",
            profile_version="1", profile_ingestion_version="1", language_config_version="1",
            vector=tuple(1.0 if j == i % DIM else 0.1 for j in range(DIM)),
        )
        for i in range(n)
    ]  # fmt: skip


async def events(env: Env, v: uuid.UUID) -> list[dict[str, object]]:
    """The envelopes in the outbox for one version, oldest first (read as the database owner)."""
    c = await env.db.connect()
    try:
        rows = await c.fetch(
            "SELECT event_type, tenant_id, payload FROM ingestion.outbox_events "
            "WHERE payload::text LIKE $1 ORDER BY created_at, id", f"%{v}%",
        )  # fmt: skip
        out = [dict(r) for r in rows]
    finally:
        await c.close()
    for e in out:  # every event a test reads must match the repo's own contract (A1.10)
        check_schema(str(e["event_type"]), e["payload"])
    return out


def check_schema(event_type: str, payload: object) -> None:
    """Validate an envelope against ``api/asyncapi.yaml``: the data schema and the envelope rules.

    The asyncapi file is the source of truth (LLD 11.6); ``test_contracts`` keeps ``schemas/events``
    equal to it. The envelope rules are those of its ``messageTraits.envelope``: ``type`` is the
    event, ``source`` is ``llm-ingestion``, ``subject`` is the version id, ``tenant_id`` matches.
    """
    import json
    from pathlib import Path

    import jsonschema
    import yaml

    doc = yaml.safe_load((Path(__file__).parents[1] / "api/asyncapi.yaml").read_text())
    body = json.loads(payload) if isinstance(payload, str) else payload
    data = body["data"]  # type: ignore[index]
    schema = {**doc["components"]["schemas"][event_type], "components": doc["components"]}
    jsonschema.validate(data, schema, format_checker=jsonschema.FormatChecker())
    assert body["type"] == event_type and body["source"] == "llm-ingestion"  # type: ignore[index]
    assert body["subject"] == data["document_version_id"], "subject is the version id"  # type: ignore[index]
    assert body["tenant_id"] == data["tenant_id"]  # type: ignore[index]


async def indexed_events(env: Env, v: uuid.UUID) -> list[dict[str, object]]:
    """Only the ``DocumentIndexed`` envelopes of a version (visibility events are separate)."""
    return [e for e in await events(env, v) if e["event_type"] == "DocumentIndexed"]


def ref_of(d: Doc) -> CollectionRef:
    return CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation)


async def sql(env: Env, d: Doc, query: str, *args: object, login: str = "ing_app_login") -> None:
    """Run one statement as a role with the tenant bound, and fail loudly if it changed nothing."""
    c = await env.db.connect(login)
    try:
        async with as_tenant(c, d.tenant):
            tag = await c.execute(query, *args)
            assert not tag.endswith(" 0"), tag
    finally:
        await c.close()


async def state_of(env: Env, d: Doc, v: uuid.UUID) -> str:
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return str(
                await c.fetchval(
                    "SELECT state::text FROM ingestion.document_version WHERE document_version_id=$1",
                    v,
                )
            )
    finally:
        await c.close()


async def row_flags(env: Env, d: Doc, v: uuid.UUID) -> list[bool]:
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            rows = await c.fetch(
                "SELECT is_current FROM ingestion.chunk WHERE document_version_id=$1", v
            )
            return [r["is_current"] for r in rows]
    finally:
        await c.close()


async def found_in_search(env: Env, d: Doc) -> set[str]:
    """What R&G's own vendored dense search finds for this collection."""
    token, _ = scope_of(
        CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation)
    )
    hits = await QdrantScopedReader(env.qdrant).dense_search(
        token, d.collection, [1.0] * DIM, 50, now=datetime.now(UTC)
    )
    return {h.payload["chunk_id"] for h in hits}


async def store(env: Env, d: Doc, v: uuid.UUID, n: int, number: int = 1):  # type: ignore[no-untyped-def]
    return await env.stage.run(
        d.tenant, v, chunks_of(d, v, n, number), dimension=DIM, role_version=1
    )


async def tombstone(env: Env, d: Doc, v: uuid.UUID, status: str) -> None:
    """Write a tombstone as the worker role (idempotent upsert; the PK is its only key)."""
    await sql(
        env, d,
        "INSERT INTO ingestion.version_tombstone (document_version_id, tenant_id, status, "
        "event_time, event_id) VALUES ($1, $2, $3::ingestion.tombstone_status, now(), $4) "
        "ON CONFLICT (document_version_id) DO UPDATE SET status = EXCLUDED.status",
        v, d.tenant, status, uuid.uuid4(), login="ing_app_login",
    )  # fmt: skip


async def set_rg_status(tenant: uuid.UUID, collection_id: uuid.UUID, status: str) -> None:
    """Set R&G's collection status as its owner role, tenant bound; fails if no row changed."""
    conn = await asyncpg.connect(ADMIN_DSN)
    try:
        async with conn.transaction():
            await conn.execute("SET LOCAL ROLE rag_owner")
            await conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant))
            before = "active" if status == "frozen" else None
            tag = await conn.execute(
                "UPDATE public.collections SET status = $2::collection_status, "
                "status_before_freeze = $3::collection_status WHERE id = $1",
                collection_id,
                status,
                before,
            )
            assert tag == "UPDATE 1", (
                f"R&G's row was not updated ({tag}); the test would be vacuous"
            )
    finally:
        await conn.close()


def once_for(
    env: Env,
    tenant: uuid.UUID,
    event_id: uuid.UUID | None = None,
    event_type: str = "TenderDocumentVersionReceived",
) -> Once[Any]:
    """``once`` for one delivery: the real envelope type, stood in for the unbuilt SQS loop.

    The same ``event_id`` is the same message redelivered.
    """
    e: Envelope[Any] = Envelope(
        id=str(event_id or uuid.uuid4()),
        type=event_type,
        source="tender",
        data={},
        time=datetime.now(UTC),
        tenant_id=str(tenant),
    )
    return env.inbox.once(CONSUMER, e, tenant)
