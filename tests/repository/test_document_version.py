"""A0.6: document_version triggers and immutability on a real database (TRG-1, TRG-3, placement)."""

from __future__ import annotations

import uuid

import asyncpg
import pytest

from tests.support_db import Db
from tests.support_rows import T_A, add_version, as_tenant

pytestmark = pytest.mark.integration


async def _app(db: Db) -> asyncpg.Connection:
    return await db.connect("ing_app_login")


async def _state(c: asyncpg.Connection, vid: uuid.UUID) -> str:
    async with as_tenant(c, T_A):
        return await _state_in_tx(c, vid)


async def _state_in_tx(c: asyncpg.Connection, vid: uuid.UUID) -> str:
    return str(
        await c.fetchval(
            "SELECT state::text FROM ingestion.document_version WHERE document_version_id=$1", vid
        )
    )


async def test_touch_bumps_record_version_only_on_change(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            await c.execute(
                "UPDATE ingestion.document_version SET hold_seconds = hold_seconds WHERE document_version_id=$1",
                vid,
            )
            assert (
                await c.fetchval(
                    "SELECT record_version FROM ingestion.document_version WHERE document_version_id=$1",
                    vid,
                )
                == 1
            )
            await c.execute(
                "UPDATE ingestion.document_version SET hold_seconds = 5 WHERE document_version_id=$1",
                vid,
            )
            assert (
                await c.fetchval(
                    "SELECT record_version FROM ingestion.document_version WHERE document_version_id=$1",
                    vid,
                )
                == 2
            )
    finally:
        await c.close()


async def _refused(c: asyncpg.Connection, tenant: uuid.UUID, sql: str, *args: object) -> None:
    with pytest.raises(asyncpg.IntegrityConstraintViolationError):
        async with as_tenant(c, tenant):
            await c.execute(sql, *args)


async def test_purged_is_terminal(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A, state="purged", document_role=None)
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET state='received' WHERE document_version_id=$1",
            vid,
        )
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET hold_seconds=9 WHERE document_version_id=$1",
            vid,
        )
    finally:
        await c.close()


async def test_indexed_never_demotes(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(
                c, T_A, state="indexed", collection_id=uuid.uuid4(), knowledge_level="TENDER"
            )
        for to in ("parsing", "quarantined"):
            await _refused(
                c,
                T_A,
                f"UPDATE ingestion.document_version SET state='{to}' WHERE document_version_id=$1",
                vid,
            )
    finally:
        await c.close()


async def test_superseded_moves_only_to_purged_or_indexed_under_the_lock(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(
                c, T_A, state="superseded", collection_id=uuid.uuid4(), knowledge_level="TENDER"
            )
            tender, doc = await c.fetchrow(
                "SELECT tender_id, document_id FROM ingestion.document_version WHERE document_version_id=$1",
                vid,
            )  # type: ignore[misc]
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET state='received' WHERE document_version_id=$1",
            vid,
        )
        # indexed without the lock: refused
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET state='indexed' WHERE document_version_id=$1",
            vid,
        )
        # indexed with the lock held in this transaction: allowed (S-09)
        async with as_tenant(c, T_A):
            await c.execute(
                "SELECT pg_advisory_xact_lock(ingestion.doc_lock_key($1,$2,$3))", T_A, tender, doc
            )
            await c.execute(
                "UPDATE ingestion.document_version SET state='indexed' WHERE document_version_id=$1",
                vid,
            )
        assert await _state(c, vid) == "indexed"
        # the lock key of another document does not satisfy the check
    finally:
        await c.close()


async def test_a_lock_on_another_document_does_not_satisfy_s09(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(
                c, T_A, state="superseded", collection_id=uuid.uuid4(), knowledge_level="TENDER"
            )
        with pytest.raises(asyncpg.IntegrityConstraintViolationError):
            async with as_tenant(c, T_A):
                await c.execute(
                    "SELECT pg_advisory_xact_lock(ingestion.doc_lock_key($1,$2,$3))",
                    T_A,
                    uuid.uuid4(),
                    uuid.uuid4(),
                )
                await c.execute(
                    "UPDATE ingestion.document_version SET state='indexed' WHERE document_version_id=$1",
                    vid,
                )
    finally:
        await c.close()


async def test_identity_and_placement_are_immutable(db: Db) -> None:
    c = await _app(db)
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            await c.execute(
                "UPDATE ingestion.document_version SET collection_id=$2, knowledge_level='TENDER', "
                "physical_collection='p', shard_key='s' WHERE document_version_id=$1",
                vid,
                uuid.uuid4(),
            )
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET document_id=$2 WHERE document_version_id=$1",
            vid,
            uuid.uuid4(),
        )
        await _refused(
            c,
            T_A,
            "UPDATE ingestion.document_version SET collection_id=$2 WHERE document_version_id=$1",
            vid,
            uuid.uuid4(),
        )
    finally:
        await c.close()


async def test_logical_key_is_unique_while_live_but_not_once_quarantined(db: Db) -> None:
    c = await _app(db)
    try:
        tender, doc = uuid.uuid4(), uuid.uuid4()
        async with as_tenant(c, T_A):
            await add_version(c, T_A, tender_id=tender, document_id=doc, version_number=1)
        with pytest.raises(asyncpg.UniqueViolationError):
            async with as_tenant(c, T_A):
                await add_version(c, T_A, tender_id=tender, document_id=doc, version_number=1)
        async with as_tenant(c, T_A):
            await add_version(
                c, T_A, tender_id=tender, document_id=doc, version_number=1, state="quarantined"
            )
    finally:
        await c.close()
