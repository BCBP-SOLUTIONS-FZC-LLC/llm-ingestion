"""LLD 4.3.3, TRG-4: the SQL that decides which tombstone event wins is the pure rule.

``domain.tombstone.applies`` is the specification; ``PgTombstones.apply`` is one statement that
enforces it under concurrency. This runs every case of the rule through the real statement.
"""

from __future__ import annotations

import itertools
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from ingestion.domain.tombstone import Tombstone, TombstoneStatus, applies
from ingestion.infrastructure.postgres.tombstones import PgTombstones
from tests.support_stack import Env

pytestmark = pytest.mark.integration

D, R, P = TombstoneStatus.DELETED, TombstoneStatus.RESTORED, TombstoneStatus.PURGED
T0 = datetime(2026, 12, 1, tzinfo=UTC)
E_MID, E_HIGH, E_LOW = uuid.UUID(int=5), uuid.UUID(int=9), uuid.UUID(int=1)
WHEN = {
    "older": (T0 - timedelta(seconds=1), E_MID),
    "same time, higher id": (T0, E_HIGH),
    "same time, lower id": (T0, E_LOW),
    "newer": (T0 + timedelta(seconds=1), E_MID),
}


@pytest.mark.parametrize(
    ("stored", "status", "when"),
    list(itertools.product((None, D, R, P), (D, R, P), WHEN)),
)
async def test_the_statement_agrees_with_the_rule(
    env: Env, stored: TombstoneStatus | None, status: TombstoneStatus, when: str
) -> None:
    tenant, version = uuid.uuid4(), uuid.uuid4()
    at, event_id = WHEN[when]
    tombs = PgTombstones()

    async def work(tx):  # type: ignore[no-untyped-def]
        if stored is not None:
            assert await tombs.apply(tx, tenant, version, stored, T0, E_MID)
        before = await tombs.get(tx, version)
        expected = applies(before, status, at, event_id)
        won = await tombs.apply(tx, tenant, version, status, at, event_id)
        return before, expected, won, await tombs.get(tx, version)

    before, expected, won, after = await env.app.run(tenant, work)
    assert (before is None) == (stored is None)
    assert won is expected
    want = (
        (status, at, event_id)
        if expected
        else ((before.status, before.event_time, before.event_id) if before else None)
    )
    assert after is not None and want is not None
    assert (after.status, after.event_time, after.event_id) == want
    assert isinstance(after, Tombstone)
