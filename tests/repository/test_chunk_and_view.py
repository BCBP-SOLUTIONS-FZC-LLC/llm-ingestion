"""A0.7: chunk immutability and the read view `ingestion.v_chunk_read_v1` as R&G's roles."""

from __future__ import annotations

import asyncpg
import pytest

from tests.support_db import Db
from tests.support_rows import T_A, T_B, add_chunk, add_version, as_tenant

pytestmark = pytest.mark.integration

VIEW_COLUMNS = [
    "tenant_id",
    "tender_id",
    "collection_id",
    "index_generation",
    "is_current",
    "chunk_id",
    "document_id",
    "document_version",
    "document_title",
    "document_role",
    "language",
    "heading_path",
    "clause_ref",
    "parent_chunk_id",
    "text",
    "tsv",
    "lexical_config",
    "language_config_version",
]


async def test_view_has_the_18_columns_and_is_security_invoker(db: Db) -> None:
    c = await db.connect()
    try:
        cols = [
            r["attname"]
            for r in await c.fetch(
                "SELECT attname FROM pg_attribute WHERE attrelid='ingestion.v_chunk_read_v1'::regclass "
                "AND attnum>0 AND NOT attisdropped ORDER BY attnum"
            )
        ]
        opts = await c.fetchval(
            "SELECT reloptions FROM pg_class WHERE oid='ingestion.v_chunk_read_v1'::regclass"
        )
    finally:
        await c.close()
    assert cols == VIEW_COLUMNS and len(cols) == 18
    assert "security_invoker=true" in opts


async def test_chunk_is_immutable_except_is_current_and_role(db: Db) -> None:
    c = await db.connect("ing_activity_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            await add_chunk(c, T_A, vid)
            await c.execute(
                "UPDATE ingestion.chunk SET is_current=true, document_role='other' WHERE document_version_id=$1",
                vid,
            )
        with pytest.raises(asyncpg.IntegrityConstraintViolationError):
            async with as_tenant(c, T_A):
                await c.execute(
                    "UPDATE ingestion.chunk SET text='changed' WHERE document_version_id=$1", vid
                )
    finally:
        await c.close()


@pytest.mark.parametrize("role", ["rag_app_login", "rag_activity_login"])
async def test_rag_roles_read_the_view_under_row_security(db: Db, role: str) -> None:
    w = await db.connect("ing_activity_login")
    try:
        for tenant in (T_A, T_B):
            async with as_tenant(w, tenant):
                vid = await add_version(w, tenant)
                await add_chunk(w, tenant, vid, text=f"clause for {tenant}")
    finally:
        await w.close()
    r = await db.connect(role)
    try:
        async with as_tenant(r, T_A):
            rows = await r.fetch(
                "SELECT tenant_id, text, heading_path, lexical_config FROM ingestion.v_chunk_read_v1"
            )
        assert rows and {x["tenant_id"] for x in rows} == {T_A}
        assert rows[0]["lexical_config"] == "simple"
        async with as_tenant(r, None):
            assert await r.fetch("SELECT 1 FROM ingestion.v_chunk_read_v1") == []
    finally:
        await r.close()


GRANTED = (
    "tenant_id, tender_id, collection_id, index_generation, is_current, chunk_id, document_id, "
    "document_version, document_title, document_role, language, heading_path, clause_ref, "
    "parent_chunk_id, text, tsv, language_config_version"
)
REFUSED = [
    "SELECT bbox FROM ingestion.chunk",
    'SELECT "references" FROM ingestion.chunk',
    "SELECT * FROM ingestion.chunk",
    "SELECT lane FROM ingestion.chunk",
    "SELECT * FROM ingestion.document_version",
    "SELECT * FROM ingestion.tenant_registry",
    "SELECT * FROM ingestion.outbox_events",
    "SELECT * FROM ingestion.processed_events",
    "DELETE FROM ingestion.chunk",
    "UPDATE ingestion.chunk SET is_current = true",
    "INSERT INTO ingestion.chunk (text) VALUES ('x')",
]


@pytest.mark.parametrize("role", ["rag_app_login", "rag_activity_login"])
async def test_what_the_rag_roles_can_and_cannot_reach(db: Db, role: str) -> None:
    """A security_invoker view needs privileges on the table beneath it, so R&G's roles CAN read
    the 17 granted columns of ``chunk`` directly (under row security). "View only" (ID-29) is a
    contract, not something the database enforces. Everything else is refused."""
    w = await db.connect("ing_activity_login")
    try:
        async with as_tenant(w, T_A):
            await add_chunk(w, T_A, await add_version(w, T_A))
    finally:
        await w.close()
    r = await db.connect(role)
    try:
        async with as_tenant(r, T_A):
            assert await r.fetch(f"SELECT {GRANTED} FROM ingestion.chunk"), "granted columns read"
        async with as_tenant(r, None):
            assert await r.fetch(f"SELECT {GRANTED} FROM ingestion.chunk") == []
        for sql in REFUSED:
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                async with as_tenant(r, T_A):
                    await r.fetch(sql)
    finally:
        await r.close()


async def test_the_service_role_reads_chunks_but_never_writes_them(db: Db) -> None:
    """LLD 3.3: chunks are written and deleted by the worker role; the service role reads."""
    w = await db.connect("ing_activity_login")
    try:
        async with as_tenant(w, T_A):
            vid = await add_version(w, T_A)
            await add_chunk(w, T_A, vid)
    finally:
        await w.close()
    a = await db.connect("ing_app_login")
    try:
        async with as_tenant(a, T_A):
            assert (
                await a.fetchval(
                    "SELECT count(*) FROM ingestion.chunk WHERE document_version_id = $1", vid
                )
                == 1
            )
        for stmt in (
            "UPDATE ingestion.chunk SET is_current = true",
            "DELETE FROM ingestion.chunk",
        ):
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                async with as_tenant(a, T_A):
                    await a.execute(stmt)
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            async with as_tenant(a, T_A):
                await add_chunk(a, T_A, vid, 1)
    finally:
        await a.close()
