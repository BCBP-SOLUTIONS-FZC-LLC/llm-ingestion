"""Admission control and fairness (LLD 17.3, ID-23). Pure rules.

A tenant may have ``cap`` versions running (``parsing``, or admitted and not yet ``parsing``).
Waiting versions start in arrival order within a tenant and round-robin across tenants, so one
tenant's burst does not take every slot.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

DEFAULT_TENANT_PARSING_MAX = 3
"""``admit.tenant_parsing_max``, a design default: 3 of the 10 workers (LLD 16)."""
RETRY_AFTER_S = 30
"""The ``wait(seconds)`` an over-limit version is told. A design default, not measured."""


@dataclass(frozen=True)
class Waiting:
    """A version waiting for a slot."""

    version_id: UUID
    tenant_id: UUID
    arrived: datetime


def may_run(running: int, cap: int = DEFAULT_TENANT_PARSING_MAX) -> bool:
    """True when the tenant has a free slot."""
    return running < cap


def pick(
    waiting: Sequence[Waiting],
    running: Mapping[UUID, int],
    free_slots: int,
    cap: int = DEFAULT_TENANT_PARSING_MAX,
) -> list[UUID]:
    """Which waiting versions to start: round-robin on tenant, arrival order inside a tenant."""
    queues: dict[UUID, deque[Waiting]] = {}
    for w in sorted(waiting, key=lambda w: (w.arrived, str(w.version_id))):
        queues.setdefault(w.tenant_id, deque()).append(w)
    order = sorted(queues, key=lambda t: (queues[t][0].arrived, str(t)))  # earliest head first
    started = {t: running.get(t, 0) for t in queues}
    out: list[UUID] = []
    while free_slots > 0 and order:
        for t in list(order):
            if free_slots == 0:
                break
            if not may_run(started[t], cap) or not queues[t]:
                order.remove(t)
                continue
            out.append(queues[t].popleft().version_id)
            started[t] += 1
            free_slots -= 1
    return out
