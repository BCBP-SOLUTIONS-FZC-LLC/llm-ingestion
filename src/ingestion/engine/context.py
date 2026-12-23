"""What the engine functions run against: ports only, built once by ``bootstrap``."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from ingestion.application.engine_queries import EngineQueries, SweepQueries, TenantStatus
from ingestion.application.parse import ParseSettings
from ingestion.application.ports import (
    Caches,
    Chunks,
    CollectionResolver,
    DeadLetters,
    DocumentParser,
    DurableLedger,
    Embedder,
    EventOutbox,
    Holds,
    IntakeRepo,
    Intents,
    NullObserver,
    Observer,
    OcrReader,
    ProfileCatalogue,
    Roles,
    TenderErase,
    TxRunner,
    VectorIndex,
    VersionErase,
    Versions,
    WorkflowStarter,
    WorkingStore,
)
from ingestion.application.source import ObjectStore, SourceDecryptor


@dataclass(frozen=True)
class Limits:
    """The numbers the sweeps and the erase read (LLD 16): design defaults, none measured."""

    workflow_bound_s: int = 14_400  # `workflow.bound_s`: also the J4 bound for a running request
    hold_liveness_bound_s: int = 86_400  # `hold.liveness_bound_s`
    cancel_ack_s: float = 60.0  # `cancel.ack_timeout_s`
    j2_min_age_s: int = 60  # `sweep.j2.interval_s`: a version younger than this is not orphaned yet
    dr_mode: bool = False  # ID-24: J1, J2, J3, J6 and the tenant erase are off
    tenant_purge_soak_s: int = (
        259_200  # `tenant.purge_soak_days` (3) in seconds; the gate counts it
    )


@dataclass(frozen=True)
class StageConfig:
    """The numbers parse, chunk and embed_store read (LLD 16): provisional design defaults."""

    parse: ParseSettings
    embed_batch_size: int | None = None  # no limit is stated (OQ-129): required to embed
    embed_attempts: int = 3
    payer: str = "tenant"  # CD-40: an ingest a tenant's upload starts is the tenant's
    residency_mode: str | None = None
    chunk_max_tokens: int | None = None  # unset means the profile's cap (CH-4)
    max_source_bytes: int = 1_073_741_824  # a source over this is `limit_exceeded` before any read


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
    objects: WorkingStore | None = None  # `delete_objects`, `verify`: our working bucket
    caches: Caches | None = None  # `delete_caches`, `verify`: Valkey
    durable: DurableLedger | None = None  # the S3 ledger under Object Lock (LLD 8.6)
    starter: WorkflowStarter | None = None  # J1, J2, J3, J8: start, ask, cancel
    sweeps: SweepQueries | None = None  # the sweeps and the tenant erase
    dead_letters: DeadLetters | None = None  # J3
    roles: Roles | None = None  # J5 applies a role kept while the version was parsing
    limits: Limits = Limits()
    # The ingest stages (parse, chunk, embed_store). Each function names what it lacks.
    sources: ObjectStore | None = None  # Tender's source objects, read by version only
    source_bucket: str | None = None  # SOURCE_BUCKET, or S3_BUCKET when unset
    decryptor: SourceDecryptor | None = None  # `PlatformDecryptor` (infrastructure.decrypt)
    parser: DocumentParser | None = None  # the parser sandbox
    ocr: OcrReader | None = None  # the Gateway `ocr` route; lane B holds without it
    embedder: Embedder | None = None  # the Gateway `embed` route
    profiles: ProfileCatalogue | None = None
    count_tokens: Callable[[str], int] | None = None  # the profile's tokenizer (CH-4)
    stages: StageConfig | None = None


def need_queries(ctx: EngineContext) -> EngineQueries:
    """The context's queries, or a clear refusal for a context built without them."""
    if ctx.queries is None:
        raise ValueError("this function needs EngineContext.queries (bootstrap.build sets it)")
    return ctx.queries


def need_sweeps(ctx: EngineContext) -> SweepQueries:
    """The context's sweep queries, or a clear refusal for a context built without them."""
    if ctx.sweeps is None:
        raise ValueError("this function needs EngineContext.sweeps (bootstrap.build sets it)")
    return ctx.sweeps
