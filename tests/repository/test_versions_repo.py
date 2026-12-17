"""A1.6: compare-and-set, S-01 and P-1 against real Postgres through the repository."""

from __future__ import annotations

import uuid

import pytest

from ingestion.domain.lifecycle import IllegalTransition, State
from ingestion.infrastructure.postgres import versions
from ingestion.infrastructure.postgres.versions import Placement, PlacementValues
from tests.support_db import Db
from tests.support_rows import T_A, T_B, add_version, as_tenant

pytestmark = pytest.mark.integration


def _p(**kw: object) -> PlacementValues:
    base = dict(collection_id=uuid.uuid4(), physical_collection="pc", shard_key="sk",
                knowledge_level="TENDER", index_generation=1)  # fmt: skip
    return PlacementValues(**(base | kw))  # type: ignore[arg-type]


async def test_a_move_changes_the_row_once_and_a_repeat_changes_nothing(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            assert await versions.move(c, vid, State.RECEIVED, State.QUARANTINED) is True
            assert await versions.move(c, vid, State.RECEIVED, State.QUARANTINED) is False
            assert await versions.current_state(c, vid) is State.QUARANTINED
    finally:
        await c.close()


async def test_a_stale_from_state_loses_the_race(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A, state="quarantined")
            assert await versions.move(c, vid, State.RECEIVED, State.QUARANTINED) is False
            assert await versions.current_state(c, vid) is State.QUARANTINED
    finally:
        await c.close()


async def test_an_illegal_move_is_refused_before_the_database(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            with pytest.raises(IllegalTransition):
                await versions.move(c, vid, State.RECEIVED, State.INDEXED)
            assert await versions.current_state(c, vid) is State.RECEIVED
    finally:
        await c.close()


async def test_another_tenant_cannot_move_the_row(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
        async with as_tenant(c, T_B):
            assert await versions.move(c, vid, State.RECEIVED, State.QUARANTINED) is False
            assert await versions.current_state(c, vid) is None
        async with as_tenant(c, T_A):
            assert await versions.current_state(c, vid) is State.RECEIVED
    finally:
        await c.close()


async def test_placement_is_stored_once_and_a_different_value_is_a_conflict(db: Db) -> None:
    c = await db.connect("ing_app_login")
    try:
        async with as_tenant(c, T_A):
            vid = await add_version(c, T_A)
            p = _p()
            assert await versions.store_placement(c, vid, p) is Placement.STORED
            assert await versions.store_placement(c, vid, p) is Placement.UNCHANGED
            assert await versions.store_placement(c, vid, _p()) is Placement.CONFLICT
            row = await c.fetchrow(
                "SELECT collection_id, shard_key FROM ingestion.document_version WHERE document_version_id=$1",
                vid,
            )
            assert row["collection_id"] == p.collection_id
    finally:
        await c.close()


async def test_two_concurrent_movers_one_wins(db: Db) -> None:
    import asyncio

    a, b = await db.connect("ing_app_login"), await db.connect("ing_app_login")
    try:
        async with as_tenant(a, T_A):
            vid = await add_version(a, T_A)

        async def mover(conn, to: State) -> bool:  # type: ignore[no-untyped-def]
            async with as_tenant(conn, T_A):
                return await versions.move(conn, vid, State.RECEIVED, to)

        r = await asyncio.gather(mover(a, State.QUARANTINED), mover(b, State.SUPERSEDED))
        assert sorted(r) == [False, True]
    finally:
        await a.close()
        await b.close()
