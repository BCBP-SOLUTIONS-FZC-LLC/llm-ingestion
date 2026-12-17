"""A5.7: the fairness rule (LLD 17.3, ID-23)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

from ingestion.domain.admission import Waiting, may_run, pick

T0 = datetime(2026, 12, 1, tzinfo=UTC)
A, B, C = UUID(int=1), UUID(int=2), UUID(int=3)


def w(n: int, tenant: UUID, sec: int) -> Waiting:
    return Waiting(UUID(int=1000 + n), tenant, T0 + timedelta(seconds=sec))


def ids(*ns: int) -> list[UUID]:
    return [UUID(int=1000 + n) for n in ns]


def test_the_cap_is_a_limit_on_running_versions() -> None:
    assert may_run(2) and not may_run(3) and may_run(0, cap=1) and not may_run(1, cap=1)


def test_one_tenants_burst_does_not_take_every_slot() -> None:
    burst = [w(n, A, n) for n in range(10)]  # A arrived first, ten of them
    late = [w(100, B, 50)]  # B arrives after the whole burst
    out = pick([*burst, *late], {}, free_slots=4, cap=3)
    assert ids(100)[0] in out, "B is served although A is ahead of it"
    assert out.count(UUID(int=1000)) == 1 and len([x for x in out if x != UUID(int=1100)]) == 3


def test_round_robin_across_tenants_and_arrival_order_inside_one() -> None:
    q = [w(1, A, 1), w(2, A, 2), w(3, B, 3), w(4, B, 4), w(5, C, 5)]
    assert pick(q, {}, free_slots=5, cap=3) == ids(1, 3, 5, 2, 4)


def test_a_tenant_at_its_cap_waits_and_does_not_hold_back_others() -> None:
    q = [w(1, A, 1), w(2, A, 2), w(3, B, 3)]
    assert pick(q, {A: 3}, free_slots=3, cap=3) == ids(3)
    assert pick(q, {A: 2}, free_slots=3, cap=3) == ids(1, 3)


def test_no_free_slot_starts_nothing_and_it_is_deterministic() -> None:
    q = [w(1, A, 1), w(2, B, 2)]
    assert pick(q, {}, free_slots=0) == []
    assert pick(q, {}, free_slots=2) == pick(list(reversed(q)), {}, free_slots=2)
