"""LLD 4.3.3, TRG-4: which tombstone event wins. The pure rule; the SQL that enforces it is checked
against this table on real Postgres in ``tests/integration/test_tombstone_rule.py``."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from ingestion.domain.tombstone import Tombstone, TombstoneStatus, applies

D, R, P = TombstoneStatus.DELETED, TombstoneStatus.RESTORED, TombstoneStatus.PURGED
T0 = datetime(2026, 12, 1, tzinfo=UTC)
E0 = uuid.UUID(int=5)


def stored(status: TombstoneStatus) -> Tombstone:
    return Tombstone(status, T0, E0)


@pytest.mark.parametrize(
    ("existing", "status", "when", "event_id", "wins"),
    [
        (None, D, T0, E0, True),
        (stored(P), D, T0 + timedelta(days=1), E0, False),  # a purged row accepts nothing
        (stored(P), P, T0 + timedelta(days=1), E0, False),  # a repeat purge is a no-op
        (stored(D), P, T0 - timedelta(days=1), E0, True),  # a purge wins over an older event
        (stored(D), R, T0 + timedelta(seconds=1), E0, True),
        (stored(D), R, T0 - timedelta(seconds=1), E0, False),  # an older event is dropped
        (stored(D), R, T0, uuid.UUID(int=9), True),  # the same time: the higher event id wins
        (stored(D), R, T0, uuid.UUID(int=1), False),
    ],
)
def test_the_newer_event_wins_and_a_purge_is_final(
    existing: Tombstone | None,
    status: TombstoneStatus,
    when: datetime,
    event_id: uuid.UUID,
    wins: bool,
) -> None:
    assert applies(existing, status, when, event_id) is wins
