"""What the engine functions run against: ports only, built once by ``bootstrap``."""

from __future__ import annotations

from dataclasses import dataclass

from ingestion.application.engine_queries import EngineQueries, TenantStatus
from ingestion.application.ports import (
    Chunks,
    CollectionResolver,
    EventOutbox,
    Holds,
    IntakeRepo,
    Intents,
    NullObserver,
    Observer,
    TenderErase,
    TxRunner,
    VectorIndex,
    VersionErase,
    Versions,
)


@dataclass(frozen=True)
class EngineContext:
    """The worker role's runner and the stores' ports (LLD 3.3: ``ing_activity``)."""

    runner: TxRunner
    versions: Versions
    holds: Holds
    intake: IntakeRepo
    erase: VersionErase
    index: VectorIndex
    outbox: EventOutbox
    resolver: CollectionResolver
    observer: Observer = NullObserver()
    queries: EngineQueries | None = None  # the functions that need it say so when it is missing
    iam: TenantStatus | None = None  # IAM's I-17; unset means a tenant erase refuses
    chunks: Chunks | None = None  # the visibility step of `fence_and_hide`
    intents: Intents | None = None  # same
    tender_erase: TenderErase | None = None  # `delete_rows` of a tender


def need_queries(ctx: EngineContext) -> EngineQueries:
    """The context's queries, or a clear refusal for a context built without them."""
    if ctx.queries is None:
        raise ValueError("this function needs EngineContext.queries (bootstrap.build sets it)")
    return ctx.queries
