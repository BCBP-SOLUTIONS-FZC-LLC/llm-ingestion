"""A4.8: a fault test per crash row of LLD 7.7, on real Postgres, real Qdrant and R&G's real C-I1.

The injector wraps a real port and raises after the Nth call of one method; nothing is replaced.
Each test crashes the store at one point, checks what the crash table says is left behind, then
runs the store again and checks it finished and wrote exactly one ``DocumentIndexed``.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from ingestion.application import store as store_mod
from ingestion.application.store import StoreStage
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.roles import PgRoles
from ingestion.infrastructure.postgres.versions import PgVersions
from tests.support_stack import (
    Env,
    add_ver,
    chunks_of,
    events,
    found_in_search,
    new_doc,
    ref_of,
    row_flags,
    state_of,
)

pytestmark = pytest.mark.integration


class Crash(RuntimeError):
    """The injected failure: the process died here."""


class Faulty:
    """Delegates to a real port and raises ``Crash`` on the Nth call of ``method`` (once)."""

    def __init__(self, real: Any, method: str, nth: int = 1) -> None:
        self._real, self._method, self._left = real, method, nth

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._real, name)
        if name != self._method:
            return target

        async def call(*a: Any, **k: Any) -> Any:
            self._left -= 1
            if self._left == 0:
                raise Crash(name)
            return await target(*a, **k)

        return call


def stage_with(e: Env, **over: Any) -> StoreStage:
    parts = {"versions": PgVersions(), "chunks": PgChunks(), "index": e.index, "rg": e.rg,
             "outbox": PgOutbox()}  # fmt: skip
    parts.update(over)
    return StoreStage(e.runner, parts["versions"], parts["chunks"], parts["index"], parts["rg"],
                      parts["outbox"], PgIntents(), PgRoles())  # fmt: skip


async def run(stage: StoreStage, e: Env, d: Any, v: Any, n: int = 3) -> Any:
    return await stage.run(d.tenant, v, chunks_of(d, v, n), dimension=8, role_version=1)


async def count_indexed(e: Env, v: Any) -> int:
    return len([x for x in await events(e, v) if x["event_type"] == "DocumentIndexed"])


async def finished(e: Env, d: Any, v: Any, n: int) -> None:
    """After the retry: indexed, visible on both stores, one event."""
    assert await state_of(e, d, v) == "indexed"
    assert await row_flags(e, d, v) == [True] * n
    assert await found_in_search(e, d) == {f"{v}:{i}" for i in range(n)}
    assert await count_indexed(e, v) == 1
    assert (await e.rg.placement(d.tenant, d.collection)).placement.status == "active"  # type: ignore[union-attr]


async def points(e: Env, d: Any, v: Any) -> int:
    await e.index.ensure_collection(d.physical, d.shard, 8)
    return await e.index.count_version(ref_of(d), v)


async def test_crash_after_4_leaves_hidden_rows_and_no_points(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):
        await run(stage_with(env, index=Faulty(env.index, "upsert")), env, d, v)
    assert await row_flags(env, d, v) == [False] * 3 and await points(env, d, v) == 0
    assert await state_of(env, d, v) == "parsing"
    await run(stage_with(env), env, d, v)
    await finished(env, d, v, 3)


async def test_crash_during_5_leaves_some_points_and_the_retry_overwrites_by_id(
    env: Env,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(store_mod, "QDRANT_BATCH", 2)
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):
        await run(stage_with(env, index=Faulty(env.index, "upsert", 2)), env, d, v, 5)
    assert await points(env, d, v) == 2 and await state_of(env, d, v) == "parsing"
    assert await found_in_search(env, d) == set()
    await run(stage_with(env), env, d, v, 5)
    await finished(env, d, v, 5)


async def test_crash_after_7_before_8_leaves_everything_hidden_in_parsing(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):
        await run(stage_with(env, versions=Faulty(PgVersions(), "stamp")), env, d, v)
    assert await state_of(env, d, v) == "parsing"
    assert await row_flags(env, d, v) == [False] * 3 and await points(env, d, v) == 3
    await run(stage_with(env), env, d, v)
    await finished(env, d, v, 3)


async def test_crash_after_8_before_9_leaves_indexed_and_hidden_and_the_retry_shows_it(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):
        await run(stage_with(env, index=Faulty(env.index, "set_current")), env, d, v)
    assert await state_of(env, d, v) == "indexed"
    assert await row_flags(env, d, v) == [False] * 3 and await found_in_search(env, d) == set()
    assert await count_indexed(env, v) == 0
    await run(stage_with(env), env, d, v)  # step 1 sees `indexed` and jumps to step 9
    await finished(env, d, v, 3)


async def test_crash_after_9_before_10_leaves_it_visible_in_a_provisioning_collection(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):
        await run(stage_with(env, rg=Faulty(env.rg, "activate")), env, d, v)
    assert await row_flags(env, d, v) == [True] * 3
    assert (await env.rg.placement(d.tenant, d.collection)).placement.status == "provisioning"  # type: ignore[union-attr]
    assert await count_indexed(env, v) == 0
    await run(stage_with(env), env, d, v)
    await finished(env, d, v, 3)


async def test_crash_after_10_before_11_leaves_it_active_and_the_retry_writes_the_event_once(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):  # publish #1 is the visibility event of step 9, #2 is step 11
        await run(stage_with(env, outbox=Faulty(PgOutbox(), "publish", 2)), env, d, v)
    assert (await env.rg.placement(d.tenant, d.collection)).placement.status == "active"  # type: ignore[union-attr]
    assert await count_indexed(env, v) == 0, "the notify transaction rolled back as one"
    await run(stage_with(env), env, d, v)
    await finished(env, d, v, 3)
    body = [x for x in await events(env, v) if x["event_type"] == "DocumentIndexed"][0]["payload"]
    body = json.loads(body) if isinstance(body, str) else body
    assert body["data"]["chunk_count"] == 3


async def test_j5_repairs_every_crash_that_left_an_indexed_version_without_its_event(
    env: Env,
) -> None:
    """A4.7: crash between the commit and the event is repaired by the sweep, not by a rerun."""
    from ingestion.application.sweeps import j5_visibility_activation_notify

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    with pytest.raises(Crash):  # crash after 8, before 9: indexed, hidden, no events
        await run(stage_with(env, index=Faulty(env.index, "set_current")), env, d, v)
    assert await state_of(env, d, v) == "indexed" and await count_indexed(env, v) == 0
    r = await j5_visibility_activation_notify(env.runner, PgVersions(), stage_with(env), d.tenant)
    assert (r.unnotified, r.notified) == (1, 1)
    await finished(env, d, v, 3)
    again = await j5_visibility_activation_notify(
        env.runner, PgVersions(), stage_with(env), d.tenant
    )
    assert (again.unnotified, again.notified) == (0, 0), "nothing left, nothing written twice"
    assert await count_indexed(env, v) == 1
