"""``version_tombstone`` access (LLD 4.3.3, 6.5). Written first, even before the version exists."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from ingestion.application.ports import Tx
from ingestion.domain.tombstone import Tombstone, TombstoneStatus


async def get(tx: Tx, version_id: UUID) -> Tombstone | None:
    """The stored tombstone, if any."""
    r = await tx.fetchrow(
        "SELECT status::text AS status, event_time, event_id FROM ingestion.version_tombstone "
        "WHERE document_version_id = $1",
        version_id,
    )
    return (
        None
        if r is None
        else Tombstone(TombstoneStatus(r["status"]), r["event_time"], r["event_id"])
    )


async def apply(
    tx: Tx,
    tenant_id: UUID,
    version_id: UUID,
    status: TombstoneStatus,
    when: datetime,
    event_id: UUID,
) -> bool:
    """Write the tombstone if the new event wins; False when it was dropped.

    One statement, so two racing events cannot both pass a check and the later one lose: the
    ``WHERE`` of the conflict arm is the same rule as ``domain.tombstone.applies``.
    """
    tag = await tx.execute(
        "INSERT INTO ingestion.version_tombstone AS t "
        "(document_version_id, tenant_id, status, event_time, event_id) "
        "VALUES ($1, $2, $3::ingestion.tombstone_status, $4, $5) "
        "ON CONFLICT (document_version_id) DO UPDATE SET status = EXCLUDED.status, "
        "event_time = EXCLUDED.event_time, event_id = EXCLUDED.event_id "
        "WHERE t.status <> 'purged' AND (EXCLUDED.status = 'purged' "
        "OR (EXCLUDED.event_time, EXCLUDED.event_id) > (t.event_time, t.event_id))",
        version_id, tenant_id, status.value, when, event_id,
    )  # fmt: skip
    return tag == "INSERT 0 1"


class PgTombstones:
    """The ``Tombstones`` port over this module."""

    get = staticmethod(get)
    apply = staticmethod(apply)
