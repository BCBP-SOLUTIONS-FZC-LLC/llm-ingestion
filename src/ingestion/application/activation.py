"""First activation of a collection through R&G's C-I4 (LLD 7.7 step 10)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from ingestion.application.ports import CollectionResolver
from ingestion.domain.collections import (
    Activated,
    Hold,
    NotApplicable,
    PlacementFound,
    Reread,
    Retry,
)

ATTEMPTS = 3  # LLD 17: C-I4 retries 3, re-reading C-I2 on an optimistic-lock conflict


class Activation(StrEnum):
    """How one call ended."""

    DONE = "done"  # active now, or already active, or a promotion target (C-I8's job)
    RETRY = "retry"  # R&G not reachable or the lock kept conflicting: try again later (J5)
    HOLD = "hold"  # a defect or a profile mismatch: alert, a person looks


@dataclass(frozen=True)
class ActivationResult:
    """The outcome and, for a hold, the closed reason."""

    outcome: Activation
    detail: str | None = None


async def activate_first(
    rg: CollectionResolver,
    tenant_id: UUID,
    collection_id: UUID,
    generation: int,
    observed_embedding_model: str | None = None,
) -> ActivationResult:
    """Read the placement fresh, skip if active, else C-I4 with its ``record_version``."""
    for _ in range(ATTEMPTS):
        found = await rg.placement(tenant_id, collection_id)
        if not isinstance(found, PlacementFound):
            kind = Activation.HOLD if isinstance(found, Hold) else Activation.RETRY
            return ActivationResult(kind, type(found).__name__)
        p = found.placement
        if p.status == "active":
            return ActivationResult(Activation.DONE, "already active")
        if p.status != "provisioning":  # frozen, purging, superseded, ...: C-I4 is not for it
            return ActivationResult(Activation.HOLD, f"collection is {p.status}")
        out = await rg.activate(
            tenant_id, collection_id, generation, p.record_version, observed_embedding_model
        )
        if isinstance(out, Activated):
            return ActivationResult(Activation.DONE)
        if isinstance(out, NotApplicable):
            return ActivationResult(Activation.DONE, "promotion target")
        if isinstance(out, Hold):
            return ActivationResult(Activation.HOLD, out.reason.value)
        if isinstance(out, Retry):
            return ActivationResult(Activation.RETRY, "r&g unavailable")
        assert isinstance(out, Reread)
    return ActivationResult(Activation.RETRY, "optimistic lock kept conflicting")
