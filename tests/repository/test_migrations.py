"""A0.6, A0.7, A0.8: migrations apply up and down on a real database, beside R&G's."""

from __future__ import annotations

import pytest
from pgcommon.migrate import Runner

from ingestion.infrastructure.migrate import MIGRATIONS, migrate, with_search_path
from tests.support_db import Db, create_db, drop_db

pytestmark = pytest.mark.integration


async def _tables(db: Db) -> set[str]:
    c = await db.connect()
    try:
        rows = await c.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'ingestion' AND NOT EXISTS ("
            "SELECT 1 FROM pg_class WHERE oid = ('ingestion.' || tablename)::regclass AND relispartition)"
        )
        return {r["tablename"] for r in rows}
    finally:
        await c.close()


async def test_up_creates_the_tables_and_leaves_r_and_g_alone(db: Db) -> None:
    assert {
        "document_version",
        "chunk",
        "tenant_registry",
        "processed_events",
        "outbox_events",
        "outbox_dead_letters",
    } <= await _tables(db)
    c = await db.connect()
    try:
        rg = await c.fetchval("SELECT version FROM public.pgcommon_migrations")
        ours = await c.fetchval("SELECT version FROM ingestion.pgcommon_migrations")
        outbox_public = await c.fetchval("SELECT to_regclass('public.outbox_events')")
    finally:
        await c.close()
    assert rg == 9, "R&G's ledger must be untouched"
    assert ours == 14
    assert outbox_public == "outbox_events", "R&G keeps its own outbox"


async def test_second_up_is_a_no_op(db: Db) -> None:
    before = await _tables(db)
    await migrate(db.dsn())
    assert await _tables(db) == before


async def test_down_then_up_round_trips() -> None:
    d = await create_db()
    try:
        runner = Runner(with_search_path(d.dsn()), MIGRATIONS)
        await runner.down(14)
        after_down = await _tables(d)
        assert "document_version" not in after_down and "chunk" not in after_down
        await migrate(d.dsn())
        assert "chunk" in await _tables(d)
    finally:
        await drop_db(d)


async def test_the_registry_has_no_row_security_and_the_roles_can_use_the_event_tables(
    db: Db,
) -> None:
    c = await db.connect()
    try:
        rls = await c.fetchval(
            "SELECT relrowsecurity FROM pg_class WHERE oid='ingestion.tenant_registry'::regclass"
        )
        cols = [
            r["column_name"]
            for r in await c.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='ingestion' AND table_name='tenant_registry' ORDER BY ordinal_position"
            )
        ]
        priv = {
            (role, table, p): await c.fetchval(
                "SELECT has_table_privilege($1, $2, $3)", role, f"ingestion.{table}", p
            )
            for role in ("ing_app", "ing_activity")
            for table in ("outbox_events", "processed_events", "tenant_registry")
            for p in ("SELECT", "INSERT")
        }
    finally:
        await c.close()
    assert rls is False
    assert cols == ["tenant_id", "status", "changed_at"], "ids only"
    assert (
        priv[("ing_app", "outbox_events", "INSERT")]
        and priv[("ing_app", "processed_events", "INSERT")]
    )
    assert priv[("ing_app", "tenant_registry", "INSERT")]
    assert priv[("ing_activity", "outbox_events", "INSERT")]
    assert not priv[("ing_activity", "processed_events", "INSERT")]
    assert not priv[("ing_activity", "tenant_registry", "INSERT")]


async def test_the_app_role_writes_the_registry_without_a_tenant_bound(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id) VALUES (gen_random_uuid())"
        )
        assert await c.fetchval("SELECT count(*) FROM ingestion.tenant_registry") >= 1
    finally:
        await c.close()


async def test_the_last_two_migrations_round_trip_on_their_own() -> None:
    """0012 and 0013 down and up again, from a database that is otherwise at 0013: the privileges
    they set come back the same (no direct grant on a partition, nothing for ing_app on the view)."""
    d = await create_db()
    try:
        runner = Runner(with_search_path(d.dsn()), MIGRATIONS)
        await runner.down(2)
        await migrate(d.dsn())
        c = await d.connect()
        try:
            part = await c.fetchval(
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                "WHERE i.inhparent = 'ingestion.chunk'::regclass ORDER BY 1 LIMIT 1"
            )
            assert not await c.fetchval(
                "SELECT has_table_privilege('ing_app', $1, 'SELECT,INSERT,UPDATE')",
                f"ingestion.{part}",
            )
            assert not await c.fetchval(
                "SELECT has_table_privilege('ing_app', 'ingestion.v_chunk_read_v1', 'SELECT')"
            )
        finally:
            await c.close()
    finally:
        await drop_db(d)


async def test_0014_lets_the_worker_mark_only_its_own_purging_tenant_purged(db: Db) -> None:
    """The erase worker cannot UPDATE ``tenant_registry`` (no row security on it); the function is
    the one move it has: ``purging`` to ``purged``, for the tenant bound in the transaction."""
    import uuid

    import asyncpg

    from tests.support_rows import as_tenant

    a, b, c_ = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    owner = await db.connect()
    try:
        await owner.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES "
            "($1, 'purging'), ($2, 'purging'), ($3, 'active')", a, b, c_,
        )  # fmt: skip
    finally:
        await owner.close()
    w = await db.connect("ing_activity_login")
    try:
        async with as_tenant(w, a):
            assert await w.fetchval("SELECT ingestion.mark_tenant_purged($1)", b) is False
        async with as_tenant(w, c_):
            assert await w.fetchval("SELECT ingestion.mark_tenant_purged($1)", c_) is False
        async with as_tenant(w, None):
            assert await w.fetchval("SELECT ingestion.mark_tenant_purged($1)", a) is False
        async with as_tenant(w, a):
            assert await w.fetchval("SELECT ingestion.mark_tenant_purged($1)", a) is True
            assert await w.fetchval("SELECT ingestion.mark_tenant_purged($1)", a) is False
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await w.execute("UPDATE ingestion.tenant_registry SET status = 'purged'")
    finally:
        await w.close()
    owner = await db.connect()
    try:
        got = {
            r["tenant_id"]: r["status"]
            for r in await owner.fetch(
                "SELECT tenant_id, status::text AS status FROM ingestion.tenant_registry "
                "WHERE tenant_id = ANY($1)",
                [a, b, c_],
            )  # fmt: skip
        }
    finally:
        await owner.close()
    assert got == {a: "purged", b: "purging", c_: "active"}
