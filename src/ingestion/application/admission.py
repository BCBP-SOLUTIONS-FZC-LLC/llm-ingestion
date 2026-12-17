"""``admit_version`` (EA-4, LLD 9.2, 17.3): admitted, or told to wait with an admission hold."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from ingestion.application.ports import Holds, Tx, TxRunner
from ingestion.domain.admission import DEFAULT_TENANT_PARSING_MAX, RETRY_AFTER_S, may_run
from ingestion.domain.reasons import HoldReason


@dataclass(frozen=True)
class Admission:
    """``admitted`` is True, or ``wait_s`` says when to ask again; the hold is already recorded."""

    admitted: bool
    wait_s: int = 0


async def admit_version(
    runner: TxRunner,
    holds: Holds,
    tenant_id: UUID,
    version_id: UUID,
    cap: int = DEFAULT_TENANT_PARSING_MAX,
) -> Admission:
    """Decide under the tenant's admission lock, so two calls cannot both take the last slot."""

    async def work(tx: Tx) -> Admission:
        await holds.lock_tenant_admission(tx, tenant_id)
        if await holds.state(tx, version_id) != "received":
            return Admission(True)  # only a `received` version is gated (it is already running)
        if not may_run(await holds.running(tx, version_id), cap):
            await holds.record_hold(tx, version_id, HoldReason.ADMISSION.value)
            return Admission(False, RETRY_AFTER_S)
        if await holds.hold_reason(tx, version_id) == HoldReason.ADMISSION.value:
            await holds.release_hold(tx, version_id)  # only its own wait ends here (ST-2)
        await holds.admit(tx, version_id)
        return Admission(True)

    return await runner.run(tenant_id, work)
