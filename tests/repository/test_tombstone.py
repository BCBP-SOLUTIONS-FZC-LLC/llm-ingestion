"""TRG-4 and the tombstone grants (LLD 4.3.3) on a real database."""

from __future__ import annotations

import uuid

import asyncpg
import pytest

from tests.support_db import Db
from tests.support_rows import T_A, T_B, as_tenant

pytestmark = pytest.mark.integration

INS = (
    "INSERT INTO ingestion.version_tombstone (document_version_id, tenant_id, status, event_time, "
    "event_id) VALUES ($1, $2, $3::ingestion.tombstone_status, now(), $4)"
)


async def test_deleted_and_restored_move_freely_but_purged_accepts_no_change(db: Db) -> None:
    c = await db.connect("ing_app_login")
    vid = uuid.uuid4()
    try:
        async with as_tenant(c, T_A):
            await c.execute(INS, vid, T_A, "deleted", uuid.uuid4())
            for st in ("restored", "deleted", "purged"):
                tag = await c.execute(
                    "UPDATE ingestion.version_tombstone SET status=$2::ingestion.tombstone_status "
                    "WHERE document_version_id=$1", vid, st,
                )  # fmt: skip
                assert tag == "UPDATE 1"
        for st in ("deleted", "restored"):
            with pytest.raises(asyncpg.IntegrityConstraintViolationError, match="purged"):
                async with as_tenant(c, T_A):
                    await c.execute(
                        "UPDATE ingestion.version_tombstone "
                        "SET status=$2::ingestion.tombstone_status WHERE document_version_id=$1",
                        vid, st,
                    )  # fmt: skip
    finally:
        await c.close()


async def test_the_identity_of_a_tombstone_is_immutable(db: Db) -> None:
    c = await db.connect("ing_app_login")
    vid = uuid.uuid4()
    try:
        async with as_tenant(c, T_A):
            await c.execute(INS, vid, T_A, "deleted", uuid.uuid4())
        with pytest.raises(asyncpg.IntegrityConstraintViolationError, match="immutable"):
            async with as_tenant(c, T_A):
                await c.execute(
                    "UPDATE ingestion.version_tombstone SET document_version_id=$2 "
                    "WHERE document_version_id=$1", vid, uuid.uuid4(),
                )  # fmt: skip
    finally:
        await c.close()


async def test_a_tombstone_is_invisible_and_unwritable_across_tenants(db: Db) -> None:
    c = await db.connect("ing_app_login")
    vid = uuid.uuid4()
    try:
        async with as_tenant(c, T_A):
            await c.execute(INS, vid, T_A, "deleted", uuid.uuid4())
        async with as_tenant(c, T_B):
            n = await c.fetchval("SELECT count(*) FROM ingestion.version_tombstone")
            assert n == 0
            with pytest.raises(asyncpg.PostgresError):  # WITH CHECK refuses another tenant's row
                await c.execute(INS, uuid.uuid4(), T_A, "deleted", uuid.uuid4())
    finally:
        await c.close()
