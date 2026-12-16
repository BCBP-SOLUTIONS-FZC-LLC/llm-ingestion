"""A6.3 and ISO-4 (second half): erase a tender per collection and generation, on real stores.

Placement comes from R&G's real C-I2; the scope tokens are built by the vendored ``corpusscope``.
The erase runs as the erase worker's login (``ing_activity_login``) through PgBouncer.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest

from ingestion.application.erase_tender import PlacementUnavailable, erase_tender
from ingestion.domain.collections import CollectionRef
from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.pools import create_pool
from ingestion.infrastructure.postgres.erase import PgTenderErase
from ingestion.infrastructure.postgres.tx import PgTxRunner
from tests.support_rows import add_chunk, as_tenant
from tests.support_stack import (
    BOUNCER,
    DIM,
    Doc,
    Env,
    add_ver,
    chunks_of,
    new_doc,
    ref_of,
    row_flags,
    set_rg_status,
    state_of,
    store,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def activity(env: Env) -> AsyncIterator[PgTxRunner]:
    s = Settings(_env_file=None, environment="test")  # type: ignore[call-arg]
    pool = await create_pool(
        env.db.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/"), "t", s
    )
    yield PgTxRunner(pool)
    await pool.drain_and_close()


async def counts(env: Env, d: Doc) -> tuple[int, int, int]:
    """(chunk rows, version rows, points at the active generation) of one tender, as its tenant."""
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            rows = await c.fetchval(
                "SELECT count(*) FROM ingestion.chunk WHERE tender_id=$1", d.tender
            )
            vers = await c.fetchval(
                "SELECT count(*) FROM ingestion.document_version WHERE tender_id=$1", d.tender
            )
    finally:
        await c.close()
    return rows, vers, await env.index.count_generation(ref_of(d))


async def test_a_tender_is_erased_per_collection_and_generation_and_neighbours_survive(
    env: Env,
    activity: PgTxRunner,
) -> None:
    a = await new_doc(env)
    b = await new_doc(env)  # another tenant
    a2 = await new_doc(env, a.tenant)  # another tender of the same tenant
    for d in (a, b, a2):
        v = await add_ver(env, d, 1)
        await store(env, d, v, 3)
    va2 = await add_ver(env, a, 2)  # a second version of A's document
    await store(env, a, va2, 2, 2)
    # a build at another generation that a row names (a later re-index), rows and points both
    nxt = a.generation + 1
    stray = [type(c)(**{**c.__dict__, "index_generation": nxt}) for c in chunks_of(a, va2, 4, 2)]
    c = await env.db.connect("ing_activity_login")
    try:
        async with as_tenant(c, a.tenant):
            for k in range(4):
                await add_chunk(
                    c, a.tenant, va2, k + 10, index_generation=nxt, collection_id=a.collection,
                    tender_id=a.tender, document_id=a.document, document_version=2,
                )  # fmt: skip
    finally:
        await c.close()
    await env.index.upsert(a.physical, a.shard, stray, is_current=False)
    nxt_ref = CollectionRef(a.tenant, a.tender, a.collection, a.physical, a.shard, nxt)
    assert await env.index.count_generation(nxt_ref) == 4
    assert (await counts(env, a))[:2] == (9, 2)

    res = await erase_tender(activity, PgTenderErase(), env.index, env.rg, a.tenant, a.tender)

    assert res.points_before == {(a.collection, a.generation): 5, (a.collection, nxt): 4}
    assert res.chunk_rows == 9 and res.versions == 2
    assert await counts(env, a) == (0, 0, 0)
    assert await env.index.count_generation(nxt_ref) == 0, "the second generation went too"
    # neighbours: another tenant's tender and the same tenant's other tender
    assert await counts(env, b) == (3, 1, 3)
    assert await counts(env, a2) == (3, 1, 3)
    # a repeat is a no-op
    again = await erase_tender(
        activity,
        PgTenderErase(),
        env.index,
        env.rg,
        a.tenant,
        a.tender,
        extra_collections=(a.collection,),
    )
    assert again.chunk_rows == 0 and again.versions == 0


async def test_another_tenants_erase_for_the_same_tender_id_deletes_nothing(
    env: Env,
    activity: PgTxRunner,
) -> None:
    a = await new_doc(env)
    v = await add_ver(env, a, 1)
    await store(env, a, v, 3)
    with pytest.raises(PlacementUnavailable):  # R&G answers 404 for another tenant's collection
        await erase_tender(
            activity,
            PgTenderErase(),
            env.index,
            env.rg,
            uuid.uuid4(),
            a.tender,
            extra_collections=(a.collection,),
        )
    assert await counts(env, a) == (3, 1, 3)
    assert await state_of(env, a, v) == "indexed" and await row_flags(env, a, v) == [True] * 3


async def test_a_collection_r_and_g_no_longer_has_uses_the_saved_placement(
    env: Env,
    activity: PgTxRunner,
) -> None:
    d = await new_doc(env)
    ghost = uuid.uuid4()  # R&G answers 404 for it
    ref = CollectionRef(d.tenant, d.tender, ghost, d.physical, d.shard, 1)
    pts = [type(c)(**{**c.__dict__, "collection_id": ghost}) for c in chunks_of(d, uuid.uuid4(), 3)]
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    await env.index.upsert(d.physical, d.shard, pts, is_current=True)
    assert await env.index.count_generation(ref) == 3
    with pytest.raises(PlacementUnavailable):
        await erase_tender(
            activity,
            PgTenderErase(),
            env.index,
            env.rg,
            d.tenant,
            d.tender,
            extra_collections=(ghost,),
        )
    res = await erase_tender(
        activity, PgTenderErase(), env.index, env.rg, d.tenant, d.tender, saved={ghost: ref}
    )
    assert res.placement_from_saved == (ghost,) and res.points_before == {(ghost, 1): 3}
    assert await env.index.count_generation(ref) == 0


@pytest.mark.parametrize("status", ["purging", "frozen"])
async def test_the_erase_reads_the_placement_of_a_purging_or_frozen_collection(
    env: Env, activity: PgTxRunner, status: str
) -> None:
    """R&G moves the collection to `purging` on the same TenderPurged; C-I2 still answers."""
    a = await new_doc(env)
    v = await add_ver(env, a, 1)
    await store(env, a, v, 3)
    await set_rg_status(a.tenant, a.collection, status)
    res = await erase_tender(activity, PgTenderErase(), env.index, env.rg, a.tenant, a.tender)
    assert res.points_before == {(a.collection, a.generation): 3} and res.chunk_rows == 3
    assert await counts(env, a) == (0, 0, 0)
