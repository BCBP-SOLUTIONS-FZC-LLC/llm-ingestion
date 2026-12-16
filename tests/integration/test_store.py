"""A4.3 (steps 1 to 11), A4.5, A5.1, ISO-7: the store stage on real Postgres, Qdrant and R&G.

Needs the stack (`make stack-up`) and R&G's service (`make rg-up`). Helpers: ``tests/support_stack.py``.
"""

from __future__ import annotations

import asyncio
import json
import uuid

import pytest

from ingestion.application.store import (
    InvalidChunkSet,
    NotParsing,
    PlacementMoved,
    RoleVersionChanged,
)
from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import CollectionRef
from ingestion.domain.lifecycle import State
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.versions import PgVersions
from tests.support_rows import as_tenant
from tests.support_stack import (
    DIM,
    Env,
    add_ver,
    chunks_of,
    found_in_search,
    indexed_events,
    new_doc,
    ref_of,
    row_flags,
    sql,
    state_of,
    store,
    tombstone,
)

pytestmark = pytest.mark.integration


async def test_a_first_version_is_stored_verified_indexed_and_visible(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    res = await store(env, d, v, 3)
    assert res.committed and res.visibility.winner_id == v
    assert await state_of(env, d, v) == "indexed"
    assert await row_flags(env, d, v) == [True, True, True]
    assert await found_in_search(env, d) == {f"{v}:{i}" for i in range(3)}
    assert res.activation is not None and res.activation.outcome.value == "done"
    found = await env.rg.placement(d.tenant, d.collection)
    assert found.placement.status == "active"  # type: ignore[union-attr]


async def test_a_repeat_changes_nothing(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 3)
    again = await store(env, d, v, 3)
    assert again.committed is False
    assert await row_flags(env, d, v) == [True, True, True]
    assert len(await found_in_search(env, d)) == 3


async def test_a_crash_after_the_writes_is_repaired_by_the_retry(env: Env) -> None:
    """Crash after steps 4 and 5: rows and points hidden, state parsing. The retry verifies and commits."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    cs = chunks_of(d, v, 4)
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    await env.stage._write(
        d.tenant,
        v,
        CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation),
        cs,
        None,
    )  # noqa: SLF001
    assert await state_of(env, d, v) == "parsing" and await found_in_search(env, d) == set()
    res = await store(env, d, v, 4)
    assert res.committed and await state_of(env, d, v) == "indexed"
    assert len(await found_in_search(env, d)) == 4


async def test_a_missing_point_is_caught_by_verify_and_repaired(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    cs = chunks_of(d, v, 5)
    ref = CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation)
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    await env.stage._write(d.tenant, v, ref, cs, None)  # noqa: SLF001
    await env.index.delete_ids(ref, [cs[2].point_id])  # a point is lost
    assert await env.stage._verified(d.tenant, v, ref, cs) is False  # noqa: SLF001
    res = await store(env, d, v, 5)  # the retry's write restores it, verify passes
    assert res.committed and len(await found_in_search(env, d)) == 5


async def test_the_tail_of_an_earlier_longer_run_is_trimmed(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    ref = CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation)
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    await env.stage._write(d.tenant, v, ref, chunks_of(d, v, 5), None)  # noqa: SLF001 earlier run: 5
    res = await store(env, d, v, 3)  # this run: 3
    assert res.committed
    assert await env.index.count_version(ref, v) == 3
    assert len(await row_flags(env, d, v)) == 3
    assert await found_in_search(env, d) == {f"{v}:{i}" for i in range(3)}


async def test_a_successor_hides_and_supersedes_its_predecessor(env: Env) -> None:
    d = await new_doc(env)
    v1, v2 = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, v1, 2, 1)
    assert await found_in_search(env, d) == {f"{v1}:0", f"{v1}:1"}
    res = await store(env, d, v2, 3, 2)
    assert res.visibility.winner_id == v2
    assert await state_of(env, d, v1) == "superseded" and await state_of(env, d, v2) == "indexed"
    assert await found_in_search(env, d) == {f"{v2}:{i}" for i in range(3)}
    assert await row_flags(env, d, v1) == [False, False], "the predecessor's data is kept, hidden"
    assert (
        await env.index.count_version(
            CollectionRef(d.tenant, d.tender, d.collection, d.physical, d.shard, d.generation),
            v1,
        )
        == 2
    )


async def test_a_late_lower_version_ends_superseded_and_stays_hidden(env: Env) -> None:
    d = await new_doc(env)
    v1, v2 = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, v2, 2, 2)
    res = await store(env, d, v1, 2, 1)  # v1 finishes after v2 is indexed
    assert res.committed
    assert await state_of(env, d, v1) == "superseded" and await state_of(env, d, v2) == "indexed"
    assert await found_in_search(env, d) == {f"{v2}:0", f"{v2}:1"}


async def test_two_versions_stored_at_once_leave_exactly_one_visible(env: Env) -> None:
    """ISO-7 on both stores: two concurrent versions of one logical document."""
    d = await new_doc(env)
    v1, v2 = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await asyncio.gather(store(env, d, v1, 2, 1), store(env, d, v2, 2, 2))
    states = {await state_of(env, d, v1), await state_of(env, d, v2)}
    assert states == {"indexed", "superseded"}
    visible = await found_in_search(env, d)
    assert visible == {f"{v2}:0", f"{v2}:1"}
    flags = await row_flags(env, d, v1) + await row_flags(env, d, v2)
    assert sorted(flags) == [False, False, True, True]


@pytest.mark.parametrize("state", ["received", "quarantined", "purged"])
async def test_a_version_that_is_not_parsing_writes_nothing(env: Env, state: str) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1, state=state)
    with pytest.raises(NotParsing):
        await store(env, d, v, 2)
    assert await row_flags(env, d, v) == []


async def test_a_moved_placement_is_refused_before_any_write(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    other = chunks_of(d, v, 2)
    elsewhere = uuid.uuid4()  # chunks name another collection than R&G answers
    wrong = [Chunk(**{**c.__dict__, "collection_id": elsewhere}) for c in other]
    with pytest.raises(PlacementMoved):
        await env.stage.run(d.tenant, v, wrong, dimension=DIM, role_version=1)
    assert await row_flags(env, d, v) == []


async def test_invalid_chunk_sets_are_refused(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    good = chunks_of(d, v, 3)
    bad_sets = {
        "empty": [],
        "gap": [good[0], good[2]],
        "wrong dimension": [Chunk(**{**good[0].__dict__, "vector": (1.0,)}), *good[1:]],
        "two models": [Chunk(**{**good[0].__dict__, "embedding_model_version": "m2"}), *good[1:]],
    }
    for name, cs in bad_sets.items():
        with pytest.raises(InvalidChunkSet):
            await env.stage.run(d.tenant, v, cs, dimension=DIM, role_version=1)
        assert await row_flags(env, d, v) == [], name
    assert await state_of(env, d, v) == State.PARSING.value


async def test_a_retry_with_a_different_chunk_set_leaves_rows_and_points_in_agreement(
    env: Env,
) -> None:
    """An earlier attempt wrote other text at the same ordinals (a re-run after a parser fix)."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    ref = ref_of(d)
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    await env.stage._write(d.tenant, v, ref, chunks_of(d, v, 4), None)  # noqa: SLF001
    newer = [
        Chunk(**{**c.__dict__, "text": f"fixed {c.chunk_ordinal}"}) for c in chunks_of(d, v, 3)
    ]
    res = await env.stage.run(d.tenant, v, newer, dimension=DIM, role_version=1)
    assert res.committed
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            rows = {
                r["chunk_ordinal"]: r["text"]
                for r in await c.fetch(
                    "SELECT chunk_ordinal, text FROM ingestion.chunk WHERE document_version_id=$1",
                    v,
                )
            }
    finally:
        await c.close()
    assert rows == {0: "fixed 0", 1: "fixed 1", 2: "fixed 2"}
    pts = await env.qdrant.retrieve(
        d.physical, ids=[x.point_id for x in newer], with_payload=True, shard_key_selector=d.shard
    )
    got = {p.payload["chunk_id"]: p.payload["text"] for p in pts}  # type: ignore[index]
    assert got == {f"{v}:{o}": t for o, t in rows.items()}


async def test_the_fence_stops_a_late_writer_after_the_version_left_parsing(env: Env) -> None:
    """Step 4 fence: the early state check passed, then a quarantine landed; nothing is written."""
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await sql(
        env, d,
        "UPDATE ingestion.document_version SET state='quarantined' WHERE document_version_id=$1", v,
    )  # fmt: skip
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    with pytest.raises(NotParsing):
        await env.stage._write(d.tenant, v, ref_of(d), chunks_of(d, v, 3), None)  # noqa: SLF001
    assert await row_flags(env, d, v) == []
    assert await env.index.count_version(ref_of(d), v) == 0


async def test_a_role_change_after_enrich_stops_the_commit(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    ref = ref_of(d)
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    cs = chunks_of(d, v, 2)
    await env.stage._write(d.tenant, v, ref, cs, None)  # noqa: SLF001
    await sql(
        env, d,
        "UPDATE ingestion.document_version SET role_version = role_version + 1 "
        "WHERE document_version_id=$1", v,
    )  # fmt: skip
    with pytest.raises(RoleVersionChanged):
        await env.stage._commit(d.tenant, d.document, v, ref, 1, None, "1")  # noqa: SLF001
    assert await state_of(env, d, v) == "parsing"


async def test_deleting_the_replacement_revives_the_predecessor_and_restoring_swaps_back(
    env: Env,
) -> None:
    """LLD 6.4 on real stores (S-07, S-09): v2 deleted, v1 shows again; v2 restored, v2 wins."""
    from ingestion.application import visibility

    d = await new_doc(env)
    v1, v2 = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, v1, 2, 1)
    await store(env, d, v2, 2, 2)
    assert await state_of(env, d, v1) == "superseded"

    async def settle() -> visibility.VisibilityResult:
        return await visibility.run(
            env.runner, PgVersions(), PgChunks(), env.index, d.tenant, d.tender, d.document
        )

    await tombstone(env, d, v2, "deleted")
    r = await settle()
    assert r.winner_id == v1
    assert await state_of(env, d, v1) == "indexed" and await state_of(env, d, v2) == "indexed"
    assert await found_in_search(env, d) == {f"{v1}:0", f"{v1}:1"}
    assert await row_flags(env, d, v2) == [False, False]

    await tombstone(env, d, v2, "restored")
    r = await settle()
    assert r.winner_id == v2
    assert await state_of(env, d, v1) == "superseded" and await state_of(env, d, v2) == "indexed"
    assert await found_in_search(env, d) == {f"{v2}:0", f"{v2}:1"}
    assert (await settle()).changed == (), "a settled document changes nothing"


async def test_a_new_lower_version_beside_a_deleted_higher_one_commits_once_as_indexed(
    env: Env,
) -> None:
    d = await new_doc(env)
    v2 = await add_ver(env, d, 2)
    await store(env, d, v2, 2, 2)
    await tombstone(env, d, v2, "deleted")
    v1 = await add_ver(env, d, 1)
    res = await store(env, d, v1, 2, 1)
    assert res.committed and await state_of(env, d, v1) == "indexed"
    assert await found_in_search(env, d) == {f"{v1}:0", f"{v1}:1"}


@pytest.mark.parametrize("final", ["deleted", "restored"])
async def test_adv7_a_delete_racing_a_restore_ends_equal_on_rows_and_points(
    env: Env, final: str
) -> None:
    """ADV-7: concurrent visibility steps and tombstone flips; rows equal points, deleted is hidden."""
    from ingestion.application import visibility

    d = await new_doc(env)
    v1, v2 = await add_ver(env, d, 1), await add_ver(env, d, 2)
    await store(env, d, v1, 2, 1)
    await store(env, d, v2, 2, 2)

    async def settle() -> None:
        await visibility.run(
            env.runner, PgVersions(), PgChunks(), env.index, d.tenant, d.tender, d.document
        )

    other = "restored" if final == "deleted" else "deleted"
    for _ in range(4):
        await asyncio.gather(
            settle(), tombstone(env, d, v2, other), settle(), tombstone(env, d, v2, final), settle()
        )
    await tombstone(env, d, v2, final)  # the last writer wins, then one more step settles it
    await settle()
    winner, loser = (v1, v2) if final == "deleted" else (v2, v1)
    assert await found_in_search(env, d) == {f"{winner}:0", f"{winner}:1"}
    assert await row_flags(env, d, winner) == [True, True]
    assert await row_flags(env, d, loser) == [False, False]


async def test_document_indexed_is_written_once_in_the_stores_own_transaction(env: Env) -> None:
    """A4.3 step 11: one envelope, right payload, none on a repeat, none for a hidden version."""

    d = await new_doc(env)
    v1 = await add_ver(env, d, 1)
    res = await store(env, d, v1, 3, 1)
    assert res.notified
    ev = await indexed_events(env, v1)
    assert [e["event_type"] for e in ev] == ["DocumentIndexed"]
    assert ev[0]["tenant_id"] == str(d.tenant)
    env_json = ev[0]["payload"]
    env_json = json.loads(env_json) if isinstance(env_json, str) else env_json
    body = env_json["data"]  # type: ignore[index]
    assert body == {
        "tenant_id": str(d.tenant), "tender_id": str(d.tender), "document_id": str(d.document),
        "document_version_id": str(v1), "collection_id": str(d.collection),
        "role_version": 1, "chunk_count": 3,
    }  # fmt: skip
    assert env_json["subject"] == str(v1) and env_json["source"] == "llm-ingestion"  # type: ignore[index]
    again = await store(env, d, v1, 3, 1)
    assert not again.notified and len(await indexed_events(env, v1)) == 1
    # a late lower version is never visible: no event
    v0 = await add_ver(env, d, 0)  # version_number 0 sits below the live one
    await store(env, d, v0, 2, 0)
    assert await indexed_events(env, v0) == []
    # a successor writes its own
    v2 = await add_ver(env, d, 2)
    assert (await store(env, d, v2, 2, 2)).notified
    assert len(await indexed_events(env, v2)) == 1


async def test_a_language_without_a_lexical_configuration_is_refused_before_any_write(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    arabic = [Chunk(**{**c.__dict__, "language": "ar"}) for c in chunks_of(d, v, 2)]
    with pytest.raises(InvalidChunkSet, match="language"):
        await env.stage.run(d.tenant, v, arabic, dimension=DIM, role_version=1)
    assert await row_flags(env, d, v) == []
