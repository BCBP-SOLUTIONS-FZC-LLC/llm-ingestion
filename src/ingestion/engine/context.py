"""What the engine functions run against: ports only, built once by ``bootstrap``."""

from __future__ import annotations

from dataclasses import dataclass

from ingestion.application.ports import (
    CollectionResolver,
    EventOutbox,
    Holds,
    IntakeRepo,
    NullObserver,
    Observer,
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
