"""A5.7: admission on real Postgres as the worker role: the cap holds, tenants are independent,
a freed slot admits a waiter, and concurrent calls cannot take the last slot twice (ID-23)."""

from __future__ import annotations

import asyncio
import uuid

import pytest

from ingestion.application.admission import admit_version
from ingestion.infrastructure.postgres.holds import PgHolds
from tests.support_rows import as_tenant
from tests.support_stack import Env, add_ver, new_doc, sql

pytestmark = pytest.mark.integration


async def admit(env: Env, d, v, cap: int = 3):  # type: ignore[no-untyped-def]
    return await admit_version(env.runner, PgHolds(), d.tenant, v, cap)


async def hold_of(env: Env, d, v):  # type: ignore[no-untyped-def]
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return await c.fetchrow(
                "SELECT hold_reason, held_since, hold_seconds, admitted_at "
                "FROM ingestion.document_version WHERE document_version_id=$1",
                v,
            )
    finally:
        await c.close()


async def test_the_cap_holds_per_tenant_and_a_freed_slot_admits_a_waiter(env: Env) -> None:
    a, b = await new_doc(env), await new_doc(env)
    va = [await add_ver(env, a, n, "received") for n in range(1, 6)]
    got = [await admit(env, a, v) for v in va]
    assert [g.admitted for g in got] == [True, True, True, False, False]
    assert got[3].wait_s > 0
    h = await hold_of(env, a, va[3])
    assert h["hold_reason"] == "admission" and h["held_since"] is not None
    vb = await add_ver(env, b, 1, "received")
    assert (await admit(env, b, vb)).admitted, "another tenant is not starved by A's burst"
    await sql(
        env,
        a,
        "UPDATE ingestion.document_version SET state='quarantined' WHERE document_version_id=$1",
        va[0],
    )  # a slot frees
    assert (await admit(env, a, va[3])).admitted
    h = await hold_of(env, a, va[3])
    assert h["hold_reason"] is None and h["held_since"] is None and h["hold_seconds"] >= 0
    assert not (await admit(env, a, va[4])).admitted, "the cap is three again"


async def test_a_repeat_call_for_an_admitted_version_stays_admitted(env: Env) -> None:
    a = await new_doc(env)
    vs = [await add_ver(env, a, n, "received") for n in range(1, 4)]
    for v in vs:
        assert (await admit(env, a, v)).admitted
    for v in vs:  # a retry of EA-4 must not count the version against itself
        assert (await admit(env, a, v)).admitted


async def test_concurrent_calls_cannot_take_the_last_slot_twice(env: Env) -> None:
    a = await new_doc(env)
    vs = [await add_ver(env, a, n, "received") for n in range(1, 9)]
    got = await asyncio.gather(*(admit(env, a, v) for v in vs))
    assert sum(g.admitted for g in got) == 3, [g.admitted for g in got]
    assert uuid.UUID(int=0) != a.tenant


async def test_admit_gates_only_received_versions_and_releases_only_its_own_hold(
    env: Env,
) -> None:
    d = await new_doc(env)
    running = [await add_ver(env, d, n, "parsing") for n in (1, 2, 3)]  # the tenant is at its cap
    assert all([(await admit(env, d, v)).admitted for v in running]), "`parsing` is not gated"
    assert (await hold_of(env, d, running[0]))["hold_reason"] is None, "no admission hold on it"

    other = await add_ver(env, d, 4, "received")
    await sql(
        env,
        d,
        "UPDATE ingestion.document_version SET hold_reason='collection_frozen', "
        "held_since=now() WHERE document_version_id=$1",
        other,
    )
    await sql(
        env,
        d,
        "UPDATE ingestion.document_version SET state='quarantined' WHERE document_version_id=$1",
        running[0],
    )  # one slot frees
    assert (await admit(env, d, other)).admitted
    h = await hold_of(env, d, other)
    assert h["hold_reason"] == "collection_frozen" and h["held_since"] is not None, (
        "a dependency hold is not admission's to clear: its clock keeps running (ST-2)"
    )
