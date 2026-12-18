"""`read_placement` against R&G's real C-I2. NEEDS R&G's service (:28080): it is the owner's, so
the agent that wrote this did not run it. Run it with `make test-integration` after `make rg-up`."""

from __future__ import annotations

import dataclasses
import json

import pytest

from ingestion.engine import Hold, read_placement
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.engine_repo import PgEngineQueries
from ingestion.infrastructure.rg_client import RgClient
from tests.integration.test_engine_control import ctx as control_ctx
from tests.support_stack import Env, add_ver, new_doc, store

pytestmark = pytest.mark.integration


async def test_read_placement_saves_r_and_g_s_placement_in_the_ledger_and_keeps_it(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)
    ctx = dataclasses.replace(control_ctx(env), queries=PgEngineQueries(), chunks=PgChunks())
    read = await read_placement(ctx, d.tenant, "document_version", v)
    assert (read.collections, read.generations, read.from_saved) == (1, 1, 0)
    conn = await env.db.connect()
    try:
        row = await conn.fetchrow(
            "SELECT placement::text AS p FROM ingestion.erasure_ledger WHERE target_id = $1", v
        )
    finally:
        await conn.close()
    saved = json.loads(row["p"])["collections"][0]
    assert (saved["collection_id"], saved["physical_collection"], saved["shard_key"]) == (
        str(d.collection), d.physical, d.shard,
    )  # fmt: skip

    dead = RgClient("http://127.0.0.1:1", 1.0)  # R&G unreachable: a hold, never a guess
    try:
        with pytest.raises(Hold):
            await read_placement(
                dataclasses.replace(ctx, resolver=dead), d.tenant, "document_version", v
            )
    finally:
        await dead.aclose()
