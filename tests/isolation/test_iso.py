"""A0.5: ISO-1 to ISO-3 (LLD 18.5) and the row-security probe, on real Postgres 19 with real roles."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
import pytest
from pgcommon import Config, Pool

from ingestion.infrastructure.rls_check import problems, problems_from
from tests.support_db import Db, create_db, drop_db
from tests.support_rows import T_A, T_B, add_chunk, add_version, as_tenant

pytestmark = pytest.mark.integration


@asynccontextmanager
async def _private_db() -> AsyncIterator[Db]:
    """A database of its own, for a test that changes grants or policies: the ``db`` fixture is
    shared by every test of this module."""
    d = await create_db()
    try:
        yield d
    finally:
        await drop_db(d)


async def _seed(db: Db) -> dict[uuid.UUID, uuid.UUID]:
    w = await db.connect("ing_app_login")
    out: dict[uuid.UUID, uuid.UUID] = {}
    try:
        for tenant in (T_A, T_B):
            async with as_tenant(w, tenant):
                out[tenant] = await add_version(w, tenant)
        w2 = await db.connect("ing_activity_login")
        try:
            for tenant, vid in out.items():
                async with as_tenant(w2, tenant):
                    await add_chunk(w2, tenant, vid)
        finally:
            await w2.close()
    finally:
        await w.close()
    return out


@pytest.mark.parametrize("role", ["ing_app_login", "ing_activity_login"])
async def test_iso1_a_tenant_sees_none_of_the_others_rows(db: Db, role: str) -> None:
    seeded = await _seed(db)
    c = await db.connect(role)
    try:
        for me, other in ((T_A, T_B), (T_B, T_A)):
            async with as_tenant(c, me):
                versions = await c.fetch(
                    "SELECT document_version_id, tenant_id FROM ingestion.document_version"
                )
                chunks = await c.fetch("SELECT tenant_id FROM ingestion.chunk")
            assert {v["tenant_id"] for v in versions} == {me}
            assert {x["tenant_id"] for x in chunks} == {me}
            assert seeded[other] not in {v["document_version_id"] for v in versions}
    finally:
        await c.close()


async def test_iso1_a_chunk_cannot_reference_another_tenants_version(db: Db) -> None:
    seeded = await _seed(db)
    c = await db.connect("ing_activity_login")
    try:
        with pytest.raises(asyncpg.ForeignKeyViolationError):
            async with as_tenant(c, T_A):
                await add_chunk(c, T_A, seeded[T_B], ordinal=7)
    finally:
        await c.close()


@pytest.mark.parametrize("role", ["ing_app_login", "ing_activity_login"])
async def test_iso2_a_missing_setting_returns_zero_rows(db: Db, role: str) -> None:
    await _seed(db)
    c = await db.connect(role)
    try:
        async with as_tenant(c, None):
            assert await c.fetch("SELECT 1 FROM ingestion.document_version") == []
            assert await c.fetch("SELECT 1 FROM ingestion.chunk") == []
        async with as_tenant(c, None):
            await c.execute("SELECT set_config('app.tenant_id', '', true)")
            assert await c.fetch("SELECT 1 FROM ingestion.document_version") == []
    finally:
        await c.close()


@pytest.mark.parametrize("role", ["ing_app_login", "ing_activity_login"])
async def test_iso3_a_write_for_another_tenant_is_refused(db: Db, role: str) -> None:
    c = await db.connect(role)
    try:
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            async with as_tenant(c, T_A):
                await add_version(c, T_B)
        seeded = await _seed(db)
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            async with as_tenant(c, T_A):
                await add_chunk(c, T_B, seeded[T_B], ordinal=9)
    finally:
        await c.close()


async def test_the_login_roles_are_not_superusers_nor_bypass(db: Db) -> None:
    c = await db.connect()
    try:
        rows = await c.fetch(
            "SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = ANY($1)",
            ["ing_app_login", "ing_activity_login", "ing_app", "ing_activity", "ing_owner"],
        )
    finally:
        await c.close()
    assert len(rows) == 5
    assert not any(r["rolsuper"] or r["rolbypassrls"] for r in rows)


RUNTIME_ROLES = ["ing_app", "ing_activity", "rag_app", "rag_activity", "public"]  # public: PUBLIC
ALL_PRIVILEGES = "SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER,MAINTAIN"


async def _partitions(c: asyncpg.Connection) -> list[str]:
    rows = await c.fetch(
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = 'ingestion.chunk'::regclass ORDER BY 1"
    )
    return [r["relname"] for r in rows]


async def test_no_runtime_role_holds_any_privilege_on_a_chunk_partition(db: Db) -> None:
    """A query through ``chunk`` applies only the parent's policy and needs no privilege on a
    partition. A query that names a partition skips the parent's policy, so a runtime role must
    hold nothing there. The default privileges of ``ing_owner`` once gave ``ing_app`` SELECT,
    INSERT and UPDATE on every new table, partitions included."""
    c = await db.connect()
    try:
        parts = await _partitions(c)
        assert len(parts) == 8, "the check must not pass for want of partitions"
        for part in parts:
            for role in RUNTIME_ROLES:
                rel = f"ingestion.{part}"
                table = await c.fetchval(
                    "SELECT has_table_privilege($1, $2, $3)", role, rel, ALL_PRIVILEGES
                )
                column = await c.fetchval(
                    "SELECT has_any_column_privilege($1, $2, 'SELECT,INSERT,UPDATE,REFERENCES')",
                    role, rel,
                )  # fmt: skip
                assert not table and not column, f"{role} holds a privilege on {rel}"
    finally:
        await c.close()


@pytest.mark.parametrize(
    "role", ["ing_app_login", "ing_activity_login", "rag_app_login", "rag_activity_login"]
)
async def test_a_partition_cannot_be_named_to_get_round_the_tenant_policy(
    db: Db, role: str
) -> None:
    await _seed(db)
    admin = await db.connect()
    try:
        parts = await _partitions(admin)
    finally:
        await admin.close()
    c = await db.connect(role)
    try:
        for part in parts:
            async with as_tenant(c, T_A):
                with pytest.raises(asyncpg.InsufficientPrivilegeError):
                    await c.fetch(f"SELECT tenant_id FROM ingestion.{part}")
    finally:
        await c.close()


# The privileges the runtime roles are meant to hold, one row per relation of schema ``ingestion``,
# read from the explicit GRANT and REVOKE lines of the migrations (0000 to 0013) and from LLD 4.3,
# not from what the catalogue happens to show: the default privileges once added UPDATE to every
# table for ing_app, and a table granted only by that default does not show in a grep.
EXPECTED = {
    # relation: (ing_app, ing_activity)
    "document_version": ("SIU", "SIUD"),  # 0013 names ing_app's; 0002 and 0007 ing_activity's
    "chunk": ("S", "SIUD"),  # 0003
    "version_tombstone": ("SIU", "SD"),  # 0006, 0007
    "tenant_registry": ("SIU", "S"),  # 0005, 0011
    "quarantine": ("SI", "SID"),  # 0008: append-only; 0012 removed the default UPDATE
    "pending_role": ("SIU", "SIUD"),  # 0008
    "reindex_request": ("SIU", "SIUD"),  # 0008 (no src statement updates it yet; see 0013)
    "c_i6_intent": ("SIU", "SIUD"),  # 0008 (same)
    "erasure_ledger": ("SI", "SIU"),  # 0009
    "outbox_events": ("SIUD", "SI"),  # 0005
    "outbox_dead_letters": ("SIUD", ""),  # 0005
    "processed_events": ("SIUD", ""),  # 0005
    "v_chunk_read_v1": ("", ""),  # the view is R&G's (rag_app, rag_activity); 0013 took ing_app's
}


@pytest.mark.parametrize("table", sorted(EXPECTED))
async def test_the_runtime_roles_hold_exactly_the_granted_privileges(db: Db, table: str) -> None:
    c = await db.connect()
    try:
        for role, expected in zip(("ing_app", "ing_activity"), EXPECTED[table], strict=True):
            held = ""
            for letter, priv in (
                ("S", "SELECT"),
                ("I", "INSERT"),
                ("U", "UPDATE"),
                ("D", "DELETE"),
            ):
                if await c.fetchval(
                    "SELECT has_table_privilege($1, $2, $3)", role, f"ingestion.{table}", priv
                ):
                    held += letter
            assert held == expected, f"{role} on {table}: holds {held!r}, granted {expected!r}"
    finally:
        await c.close()


async def test_the_probe_is_clean_on_the_migrated_schema(db: Db) -> None:
    pool = await Pool.create(Config(dsn=db.dsn(), max_conns=1, min_conns=1))
    try:
        assert await problems(pool) == []
    finally:
        await pool.drain_and_close()


async def test_the_probe_catches_a_table_without_row_security(db: Db) -> None:
    c = await db.connect()
    try:
        await c.execute("CREATE TABLE ingestion.leaky (tenant_id uuid)")
        pool = await Pool.create(Config(dsn=db.dsn(), max_conns=1, min_conns=1))
        try:
            found = await problems(pool)
        finally:
            await pool.drain_and_close()
        await c.execute("DROP TABLE ingestion.leaky")
    finally:
        await c.close()
    assert found == [
        "leaky: row security not enabled",
        "leaky: row security not forced",
        "leaky: no policy",
    ]


def test_the_rule_flags_enabled_but_not_forced() -> None:
    rows = [
        {"relname": "t", "relrowsecurity": True, "relforcerowsecurity": False, "has_policy": True}
    ]
    assert problems_from(rows) == ["t: row security not forced"]


async def test_the_forced_policy_on_each_partition_holds_even_if_a_role_is_granted_it() -> None:
    """The second line of defence of migration 0012: even if a grant on a partition came back,
    the partition's own forced policy still shows a tenant only its own rows."""
    async with _private_db() as db:
        await _seed(db)
        admin = await db.connect()
        try:
            parts = await _partitions(admin)
            for part in parts:
                await admin.execute(f"GRANT SELECT ON ingestion.{part} TO ing_app")
        finally:
            await admin.close()
        c = await db.connect("ing_app_login")
        try:
            seen: set[uuid.UUID] = set()
            for part in parts:
                async with as_tenant(c, T_A):
                    rows = await c.fetch(f"SELECT tenant_id FROM ingestion.{part}")
                    seen |= {r["tenant_id"] for r in rows}
            assert seen == {T_A}, (
                "a named partition showed rows of another tenant or none of its own"
            )
        finally:
            await c.close()


async def _probe(db: Db) -> list[str]:
    pool = await Pool.create(Config(dsn=db.dsn(), max_conns=1, min_conns=1))
    try:
        return await problems(pool)
    finally:
        await pool.drain_and_close()


async def test_the_probe_catches_a_partition_that_a_runtime_role_can_reach() -> None:
    async with _private_db() as db:
        admin = await db.connect()
        try:
            part = (await _partitions(admin))[0]
            await admin.execute(f"GRANT SELECT ON ingestion.{part} TO ing_app")
        finally:
            await admin.close()
        assert await _probe(db) == [f"{part}: partition reachable by ing_app"]


async def test_the_probe_catches_a_policy_that_is_not_the_uniform_tenant_policy() -> None:
    async with _private_db() as db:
        admin = await db.connect()
        try:
            await admin.execute("DROP POLICY tenant_isolation ON ingestion.quarantine")
            await admin.execute(
                "CREATE POLICY tenant_isolation ON ingestion.quarantine "
                "USING (true) WITH CHECK (true)"
            )
        finally:
            await admin.close()
        assert await _probe(db) == ["quarantine: policy is not the uniform tenant policy"]
