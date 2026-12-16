"""A6.7 and the non-S3 part of A6.2: one version erased from both stores, once, with its event.

Real Postgres (as the worker role), real Qdrant, R&G's real C-I2. The S3 objects are not built.
"""

from __future__ import annotations

import uuid

import pytest

from ingestion.application import visibility
from ingestion.application.erase_version import erase_version
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.erase import PgVersionErase
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.ledger import PgLedger
from ingestion.infrastructure.postgres.versions import PgVersions
from tests.support_stack import Env, add_ver, events, found_in_search, new_doc, state_of, store

pytestmark = pytest.mark.integration


async def _erase(env: Env, d, v):  # type: ignore[no-untyped-def]
    async def settle(tenant, tender, doc):  # type: ignore[no-untyped-def]
        return await visibility.run(
            env.runner, PgVersions(), PgChunks(), env.index, tenant, tender, doc,
            outbox=PgOutbox(), intents=PgIntents(),
        )  # fmt: skip

    return await erase_version(
        env.runner, PgVersions(), PgVersionErase(), PgLedger(), env.index, env.rg, PgOutbox(),
        settle, d.tenant, v,
    )  # fmt: skip


async def _purged_events(env: Env, v: uuid.UUID) -> list[dict[str, object]]:
    return [e for e in await events(env, v) if e["event_type"] == "DocumentPurged"]


async def _rows(env: Env, d, v) -> int:  # type: ignore[no-untyped-def]
    c = await env.db.connect()
    try:
        return int(
            await c.fetchval("SELECT count(*) FROM ingestion.chunk WHERE document_version_id=$1", v)
        )
    finally:
        await c.close()


async def test_erase_removes_both_stores_and_sends_documentpurged_once(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 3)
    assert await found_in_search(env, d) and await _rows(env, d, v) == 3
    r = await _erase(env, d, v)
    assert (r.outcome, r.points, r.chunk_rows, r.events) == ("erased", 3, 3, 1)
    assert await state_of(env, d, v) == "purged"
    assert await found_in_search(env, d) == set() and await _rows(env, d, v) == 0
    assert len(await _purged_events(env, v)) == 1  # schema-checked by events()
    again = await _erase(env, d, v)  # a redelivery re-runs the idempotent erase (LLD 8.2)
    assert (again.outcome, again.events) == ("already_complete", 0)
    assert len(await _purged_events(env, v)) == 1


async def test_a_lower_version_revives_when_the_winner_is_purged(env: Env) -> None:
    d = await new_doc(env)
    v1 = await add_ver(env, d, 1)
    await store(env, d, v1, 2)
    v2 = await add_ver(env, d, 2)
    await store(env, d, v2, 2)
    await _erase(env, d, v2)
    assert await found_in_search(env, d) == {f"{v1}:0", f"{v1}:1"}, "S-09: v1 is shown again"


async def test_a_purge_for_a_version_never_received_sends_no_event(env: Env) -> None:
    d = await new_doc(env)
    v = uuid.uuid4()
    r = await _erase(env, d, v)
    assert (r.outcome, r.events) == ("never_received", 0)
    assert await _purged_events(env, v) == []


async def test_a_failed_verify_never_completes_the_erase(env: Env) -> None:
    from ingestion.application.erase_tender import VerifyFailed

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)

    class Leaky:
        """Fault injection around the real index: deletes nothing, so the verify must fail."""

        def __init__(self, inner):  # type: ignore[no-untyped-def]
            self._i = inner

        def __getattr__(self, n):  # type: ignore[no-untyped-def]
            return getattr(self._i, n)

        async def delete_version(self, *a, **k):  # type: ignore[no-untyped-def]
            return None

    env.index = Leaky(env.index)  # type: ignore[assignment]
    with pytest.raises(VerifyFailed):
        await _erase(env, d, v)
    assert await _purged_events(env, v) == [], "no DocumentPurged until the verify is clean"
