"""Which tombstone write wins (LLD 6.5, 11.4).

The platform gives no order, so events apply by ``(event_time, event_id)`` and a restore older
than a delete is dropped. A purge always wins.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID


class TombstoneStatus(StrEnum):
    """``version_tombstone.status``."""

    DELETED = "deleted"
    RESTORED = "restored"
    PURGED = "purged"


@dataclass(frozen=True)
class Tombstone:
    """The stored tombstone of one version."""

    status: TombstoneStatus
    event_time: datetime
    event_id: UUID


def applies(
    existing: Tombstone | None, status: TombstoneStatus, when: datetime, event_id: UUID
) -> bool:
    """True when the new event should replace what is stored."""
    if existing is None:
        return True
    if existing.status is TombstoneStatus.PURGED:
        return False  # a purged row accepts no other status (TRG-4); a repeat purge is a no-op
    if status is TombstoneStatus.PURGED:
        return True
    return (when, event_id) > (existing.event_time, existing.event_id)
