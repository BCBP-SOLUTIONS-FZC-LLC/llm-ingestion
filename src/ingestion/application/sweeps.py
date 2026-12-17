"""Sweeps that repair what a crash left behind (LLD 13.4). One bound tenant per call."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from ingestion.application.ports import TxRunner, Versions
from ingestion.application.store import StoreStage


@dataclass(frozen=True)
class J5Result:
    """How many `indexed` versions had no notification, and how many this pass notified."""

    unnotified: int
    notified: int


async def j5_visibility_activation_notify(
    runner: TxRunner, versions: Versions, stage: StoreStage, tenant_id: UUID
) -> J5Result:
    """Finish steps 9 to 11 for every `indexed` version of the tenant that has no event yet."""
    ids = await runner.run(tenant_id, lambda tx: versions.unnotified(tx))
    done = 0
    for v in ids:
        res = await stage.resume(tenant_id, v)
        done += int(res is not None and res.notified)
    return J5Result(len(ids), done)
