"""Ports the application layer depends on (LLD 3.1). Implemented in ``infrastructure``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import (
    ActivateOutcome,
    CollectionRef,
    PlacementOutcome,
    ResolveOutcome,
)
from ingestion.domain.embedding import EmbedOutcome
from ingestion.domain.embedding_profile import EmbeddingProfile
from ingestion.domain.intake import Existing, VersionReceived
from ingestion.domain.ir import IrPage
from ingestion.domain.lifecycle import State
from ingestion.domain.ocr import OcrOutcome
from ingestion.domain.tombstone import Tombstone, TombstoneStatus
from ingestion.domain.versions import Placement, PlacementValues, VersionRow


class Tx(Protocol):
    """A database transaction handle with the tenant already bound (RLS-1)."""

    async def execute(self, query: str, *args: Any) -> str:
        """Run a statement; returns the command tag."""
        ...

    async def executemany(self, query: str, args: Sequence[Sequence[Any]]) -> None:
        """Run one statement for each row of arguments."""
        ...

    async def fetch(self, query: str, *args: Any) -> list[Any]:
        """All rows."""
        ...

    async def fetchrow(self, query: str, *args: Any) -> Any:
        """First row or None."""
        ...

    async def fetchval(self, query: str, *args: Any) -> Any:
        """First column of the first row, or None."""
        ...


type Once[T] = Callable[[Callable[[Tx], Awaitable[T]]], Awaitable[T | None]]
"""Run a function exactly once per event, in one transaction with the event's tenant bound, that
also records the event for its consumer. A duplicate delivery runs nothing and answers ``None``.
Implemented over ``eventcommon.inbox.Store.process`` for the message in hand (DEP-9): the
application never sees the envelope."""


class TxRunner(Protocol):
    """Runs a unit of work in one transaction with ``tenant_id`` bound for row security."""

    async def run[T](self, tenant_id: UUID, fn: Callable[[Tx], Awaitable[T]]) -> T:
        """Commit when ``fn`` returns, roll back when it raises."""
        ...


class CollectionResolver(Protocol):
    """R&G's C-I1 (LLD 7.2)."""

    async def resolve(
        self, tenant_id: UUID, tender_id: UUID, tender_restricted: bool | None = None
    ) -> ResolveOutcome:
        """Resolve or create the tender's collection."""
        ...

    async def placement(self, tenant_id: UUID, collection_id: UUID) -> PlacementOutcome:
        """C-I2: read a placement."""
        ...

    async def activate(
        self,
        tenant_id: UUID,
        collection_id: UUID,
        generation: int,
        record_version: int,
        observed_embedding_model: str | None = None,
    ) -> ActivateOutcome:
        """C-I4: activate a verified generation."""
        ...


class Embedder(Protocol):
    """The Gateway ``embed`` route (LLD 7.6)."""

    async def embed(
        self,
        tenant_id: UUID,
        texts: Sequence[str],
        *,
        payer: str,
        residency_mode: str | None = None,
        correlation_id: str = "",
    ) -> EmbedOutcome:
        """One request (EM-5).

        Sends ``x-tenant-id``, ``x-payer`` (``tenant`` or ``platform``; no default, so every caller
        decides, Commercial CD-40), the residency mode and a correlation id.
        """
        ...


class VectorIndex(Protocol):
    """The Qdrant writer for one collection at one generation (LLD 4.5, 7.7)."""

    async def upsert(
        self, physical_collection: str, shard_key: str, chunks: Sequence[Chunk], *, is_current: bool
    ) -> None:
        """Batched write with the shard key."""
        ...

    async def ensure_collection(
        self, physical_collection: str, shard_key: str, dimension: int
    ) -> bool:
        """Create the collection and shard key if missing."""
        ...

    async def count_version(self, ref: CollectionRef, document_version_id: UUID) -> int:
        """Exact count of a version's points at the collection's generation."""
        ...

    async def retrieve_ids(self, ref: CollectionRef, point_ids: Sequence[str]) -> set[str]:
        """The ids among ``point_ids`` that exist."""
        ...

    async def delete_version(self, ref: CollectionRef, document_version_id: UUID) -> None:
        """Delete every point of one version at the generation, under the mandatory filter."""
        ...

    async def delete_ids(self, ref: CollectionRef, point_ids: Sequence[str]) -> None:
        """Delete points by id inside the collection."""
        ...

    async def count_generation(self, ref: CollectionRef) -> int:
        """Exact count of the collection's points at the generation."""
        ...

    async def set_role(self, ref: CollectionRef, document_version_id: UUID, role: str) -> None:
        """Set ``document_role`` on a version's points."""
        ...

    async def generation_point_ids(self, ref: CollectionRef) -> set[str]:
        """Every point id of the collection at the generation, under the scoped filter (J6)."""
        ...

    async def delete_generation(self, ref: CollectionRef) -> None:
        """Delete the collection's points at the generation."""
        ...

    async def set_current(
        self, ref: CollectionRef, document_version_id: UUID, is_current: bool
    ) -> None:
        """Flip ``is_current`` on a version's points."""
        ...


class Versions(Protocol):
    """``document_version`` access (LLD 4.3.1)."""

    async def get(self, tx: Tx, version_id: UUID, *, lock: str = "") -> VersionRow | None:
        """One version with its tombstone; ``lock`` is ``FOR SHARE`` or ``FOR UPDATE``."""
        ...

    async def siblings(self, tx: Tx, tender_id: UUID | None, document_id: UUID) -> list[VersionRow]:
        """Every version of one logical document."""
        ...

    async def lock_document(
        self, tx: Tx, tenant_id: UUID, tender_id: UUID | None, document_id: UUID
    ) -> None:
        """Take the transaction-scoped document lock."""
        ...

    async def move(self, tx: Tx, version_id: UUID, frm: State, to: State) -> bool:
        """Compare-and-set a state; False when nothing changed."""
        ...

    async def store_placement(self, tx: Tx, version_id: UUID, p: PlacementValues) -> Placement:
        """P-1: write the placement once; says whether it was stored, repeated or in conflict."""
        ...

    async def tender_restricted(self, tx: Tx, version_id: UUID) -> bool | None:
        """The handover's ``tender_restricted`` flag (sent on C-I1), or None without a row."""
        ...

    async def object_key(self, tx: Tx, version_id: UUID) -> str | None:
        """The handover's ``object_key`` (intake check 1, LLD 7.1.4), or None without a row."""
        ...

    async def unnotified(self, tx: Tx) -> list[UUID]:
        """Ids of `indexed` versions with ``indexed_notified_at`` null."""
        ...

    async def mark_notified(self, tx: Tx, version_id: UUID) -> bool:
        """Set ``indexed_notified_at`` from null; True only for the transaction that set it."""
        ...

    async def stamp(
        self,
        tx: Tx,
        version_id: UUID,
        *,
        index_generation: int,
        embedding_profile: str | None,
        language_config_version: str | None,
    ) -> None:
        """Record the generation and versions the data was written with (LLD 7.7 step 8)."""
        ...


class Chunks(Protocol):
    """``chunk`` access (LLD 4.3.2)."""

    async def replace_hidden(self, tx: Tx, chunks: Sequence[Chunk]) -> None:
        """Write rows with ``is_current = false``, replacing an earlier attempt's."""
        ...

    async def count_rows(self, tx: Tx, version: UUID, generation: int, collection: UUID) -> int:
        """Rows of the version at the generation."""
        ...

    async def ordinals_from(
        self, tx: Tx, version: UUID, generation: int, collection: UUID, n: int
    ) -> list[int]:
        """Ordinals at or above ``n``."""
        ...

    async def delete_ordinals_from(
        self, tx: Tx, version: UUID, generation: int, collection: UUID, n: int
    ) -> int:
        """Delete rows at or above ``n``."""
        ...

    async def set_current(
        self, tx: Tx, version: UUID, generation: int, collection: UUID, is_current: bool
    ) -> None:
        """Flip ``is_current`` on the rows."""
        ...


class EventOutbox(Protocol):
    """Writes an event in the caller's transaction (INT-1)."""

    async def publish(
        self,
        tx: Tx,
        event_type: str,
        tenant_id: UUID,
        document_version_id: UUID,
        payload: dict[str, Any],
        trace_id: str = "",
    ) -> None:
        """Enqueue one envelope; the version id is subject and ordering key (LLD 11.2)."""
        ...


class TenderErase(Protocol):
    """The rows an erase reads and deletes for one tender (LLD 8.3)."""

    async def known(self, tx: Tx, tender_id: UUID) -> tuple[list[UUID], dict[UUID, set[int]]]:
        """Collection ids and generations the tender's rows name."""
        ...

    async def delete_rows(self, tx: Tx, tender_id: UUID) -> tuple[int, int, int, int]:
        """Delete chunks, tombstones, versions; returns their counts and the rows left."""
        ...


class IntakeRepo(Protocol):
    """What the intake consumer reads and writes in its transaction (LLD 7.1)."""

    async def tenant_status(self, tx: Tx, tenant_id: UUID) -> str | None:
        """Registry status; inserts ``active`` on the tenant's first event."""
        ...

    async def peek_tenant(self, tx: Tx, tenant_id: UUID) -> str | None:
        """Registry status without inserting (the gate for every other consumer)."""
        ...

    async def tombstone_status(self, tx: Tx, version_id: UUID) -> str | None:
        """Tombstone status or None."""
        ...

    async def existing(self, tx: Tx, version_id: UUID) -> Existing | None:
        """The stored row's state, hash and object version."""
        ...

    async def live_key_conflict(self, tx: Tx, m: VersionReceived) -> bool:
        """Another live row has the message's logical key."""
        ...

    async def higher_indexed(self, tx: Tx, m: VersionReceived) -> UUID | None:
        """The `indexed` higher version of the document, if any."""
        ...

    async def insert_version(self, tx: Tx, m: VersionReceived, state: str) -> None:
        """Insert the version row in ``state``."""
        ...

    async def last_quarantine(
        self, tx: Tx, version_id: UUID
    ) -> tuple[str, str, str, str | None, int] | None:
        """(reason, class, stage, cause, count) of the newest quarantine row, or None."""
        ...

    async def insert_quarantine(
        self,
        tx: Tx,
        tenant_id: UUID,
        version_id: UUID,
        reason: str,
        klass: str,
        stage: str,
        cause: str | None,
        details: dict[str, Any] | None = None,
    ) -> int:
        """Append a quarantine row; returns the version's failure count."""
        ...


class Intents(Protocol):
    """``c_i6_intent`` rows, written with a visibility change until the switch from C-I6 (§6.5)."""

    async def insert_intent(
        self, tx: Tx, tenant_id: UUID, collection_id: UUID, reason: str
    ) -> None:
        """Record that R&G must be told this collection changed."""
        ...


class Tombstones(Protocol):
    """``version_tombstone`` access (LLD 6.5)."""

    async def get(self, tx: Tx, version_id: UUID) -> Tombstone | None:
        """The stored tombstone."""
        ...

    async def apply(
        self,
        tx: Tx,
        tenant_id: UUID,
        version_id: UUID,
        status: TombstoneStatus,
        when: datetime,
        event_id: UUID,
    ) -> bool:
        """Write it if the event wins; False when dropped."""
        ...


class Roles(Protocol):
    """Role correction data (LLD 10.2)."""

    async def store_pending(
        self, tx: Tx, tenant_id: UUID, version_id: UUID, role: str, role_version: int
    ) -> bool:
        """Keep the highest number per version; False when not newer."""
        ...

    async def take_pending(self, tx: Tx, version_id: UUID) -> tuple[str, int] | None:
        """The stored role and number, if any."""
        ...

    async def delete_pending(self, tx: Tx, version_id: UUID) -> None:
        """Drop the pending role."""
        ...

    async def set_version_role(
        self, tx: Tx, version_id: UUID, role: str, role_version: int
    ) -> bool:
        """Compare-and-set on ``role_version``."""
        ...

    async def set_chunk_role(self, tx: Tx, version_id: UUID, role: str) -> int:
        """Update ``document_role`` on the version's chunk rows."""
        ...

    async def record_request(
        self, tx: Tx, tenant_id: UUID, version_id: UUID, role_version: int, status: str
    ) -> None:
        """Insert a ``reindex_request`` for a role correction."""
        ...


@dataclass(frozen=True)
class LedgerEntry:
    """One ``erasure_ledger`` row: what a starter needs (ids and a time, never content)."""

    ledger_id: UUID
    status: str  # intent, running or completed
    started_at: datetime
    placement: str = "{}"  # JSON, the saved placement
    counts: str = "{}"  # JSON


class WorkflowStarter(Protocol):
    """Starts the Ingestion Workers' workflows by name (LLD 9.1, ST-4); imports none of their code.

    Both calls are idempotent: a start of an id that is already running (or, for an ingest, ended)
    is success and answers ``False``; ``True`` means this call started it. A Temporal that cannot
    be reached raises, and the caller does not acknowledge its message.
    """

    async def start_ingest(
        self, tenant_id: UUID, version_id: UUID, attempt: int, trace_id: str, correlation_id: str
    ) -> bool:
        """``IngestVersionWorkflow`` with id ``ingest:{version_id}:{attempt}``."""
        ...

    async def is_open(self, workflow_id: str) -> bool:
        """Whether a run under this id is still open (J1 and J3 never act on a live workflow)."""
        ...

    async def cancel(self, workflow_id: str, ack_timeout_s: float) -> bool:
        """Ask the run to cancel and wait for it to close; True when it is closed (ST-4).

        A workflow id that does not exist is closed. False means no acknowledgement in time.
        """
        ...

    async def start_erase(
        self,
        tenant_id: UUID,
        scope: str,
        target_id: UUID,
        ledger_id: UUID,
        trace_id: str,
        not_before: int,
    ) -> bool:
        """``EraseScopeWorkflow``, id ``erase:{scope}:{target_id}``.

        ``not_before`` is epoch seconds, zero except for a tenant (the end of its soak).
        """
        ...


class Ledger(Protocol):
    """The erasure ledger's working copy and the registry flip (LLD 8)."""

    async def entry(self, tx: Tx, scope: str, target_id: UUID) -> LedgerEntry | None:
        """The ledger row of the scope and target, or None."""
        ...

    async def write_intent(
        self, tx: Tx, tenant_id: UUID, scope: str, target_id: UUID
    ) -> tuple[bool, str]:
        """Insert once per scope and target; returns (created, status)."""
        ...

    async def mark_tenant_purging(self, tx: Tx, tenant_id: UUID) -> None:
        """Set the tenant to ``purging`` unless it is already ``purged``."""
        ...

    async def complete(self, tx: Tx, scope: str, target_id: UUID, counts: str) -> bool:
        """Close the ledger row; True only for the call that closed it (JSON counts)."""
        ...


class VersionErase(Protocol):
    """The rows a single-version erase reads and deletes (LLD 8.2)."""

    async def scope(self, tx: Tx, version_id: UUID) -> tuple[set[UUID], dict[UUID, set[int]]]:
        """Collections (own and promoted-from) and the generations the chunk rows name."""
        ...

    async def delete_chunks(self, tx: Tx, version_id: UUID) -> int:
        """Delete the version's chunk rows; returns how many."""
        ...

    async def rows_left(self, tx: Tx, version_id: UUID) -> int:
        """Chunk rows still present for the version."""
        ...


class StatusRepo(Protocol):
    """Reads behind routes I-1 to I-5 (LLD 5.3). Row security gives the tenant's rows only."""

    async def status(self, tx: Tx, version_id: UUID) -> dict[str, Any] | None:
        """The I-2 body, or None."""
        ...

    async def by_state(
        self,
        tx: Tx,
        states: tuple[str, ...],
        updated_after: datetime | None,
        after: tuple[datetime, UUID] | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        """I-3 rows, each with its ``_at`` for the cursor."""
        ...

    async def counts(self, tx: Tx, collection_id: UUID) -> dict[str, int]:
        """Versions by state for one collection."""
        ...

    async def quarantined(
        self, tx: Tx, collection_id: UUID | None, after: tuple[datetime, UUID] | None, limit: int
    ) -> list[dict[str, Any]]:
        """I-5 rows, newest first, with ``_at`` and ``_id`` for the cursor."""
        ...

    async def guard(self, tx: Tx, version_id: UUID) -> tuple[str, str | None] | None:
        """(state, tombstone status) of a version, locked, or None."""
        ...


class Reindex(Protocol):
    """``reindex_request`` rows (LLD 4.3.3)."""

    async def open_request(
        self,
        tx: Tx,
        tenant_id: UUID,
        version_id: UUID,
        reason: str,
        role_version: int | None,
        requested_by: str,
    ) -> bool:
        """Insert a ``pending`` request; False when one is already open."""
        ...


class Holds(Protocol):
    """Recorded holds and admission (LLD 13.4, 17.3)."""

    async def lock_tenant_admission(self, tx: Tx, tenant_id: UUID) -> None:
        """Serialise admission decisions of one tenant until the transaction ends."""
        ...

    async def running(self, tx: Tx, excluding: UUID) -> int:
        """Other `parsing` or admitted-and-`received` versions of the bound tenant."""
        ...

    async def record_hold(self, tx: Tx, version_id: UUID, reason: str) -> bool:
        """Set a hold if none is set."""
        ...

    async def release_hold(self, tx: Tx, version_id: UUID) -> bool:
        """Clear the hold and add its time to ``hold_seconds``."""
        ...

    async def admit(self, tx: Tx, version_id: UUID) -> bool:
        """Mark a `received` version admitted."""
        ...

    async def hold_reason(self, tx: Tx, version_id: UUID) -> str | None:
        """The recorded hold reason, if any."""
        ...

    async def state(self, tx: Tx, version_id: UUID) -> str | None:
        """The version's state, or None."""
        ...


class Observer(Protocol):
    """What the engine reports for metrics (LLD 15.2). The adapter is in ``infrastructure``."""

    def quarantined(self, reason: str, klass: str) -> None:
        """A version was quarantined and the transaction committed (never for a repeat).

        ``reason`` and ``klass`` come from the closed lists of LLD 22.2, never an id.
        """
        ...


class NullObserver:
    """Reports nothing: the default when metrics are off."""

    def quarantined(self, reason: str, klass: str) -> None:
        """No-op."""


class WorkingStore(Protocol):
    """Our working bucket (``S3_BUCKET``, LLD 4.6): the intermediates the erase deletes."""

    async def put(self, key: str, body: bytes) -> None:
        """Write one object (a new version of ``key`` when it exists: the bucket is versioned).

        Raises ``ObjectUnavailable`` or ``ObjectFailure`` from ``application.source``.
        """
        ...

    async def get(self, key: str) -> bytes | None:
        """The latest version of ``key``, or None when it is not there."""
        ...

    async def count(self, prefix: str) -> int:
        """Object versions and delete markers under ``prefix``."""
        ...

    async def delete_prefix(self, prefix: str) -> int:
        """Delete every version and marker under ``prefix``; how many went."""
        ...

    async def ingestion_version_ids(self, tenant_id: UUID) -> set[UUID]:
        """Version ids named by the keys under ``{tenant}/ingestion/`` (J6, report only)."""
        ...


class Caches(Protocol):
    """Valkey keys ``{tenant_id}:{cache}:{discriminator}`` (LLD 4.6)."""

    async def count(self, tenant_id: UUID, ids: Sequence[str] | None) -> int:
        """Keys of the scope; ``ids`` None is the whole tenant."""
        ...

    async def delete(self, tenant_id: UUID, ids: Sequence[str] | None) -> int:
        """Delete them; how many went."""
        ...


class DurableLedger(Protocol):
    """The erasure ledger in S3 under Object Lock (LLD 8.6): the copy a restore cannot undo."""

    async def put(self, ledger_id: UUID, entry: dict[str, Any]) -> str:
        """Write one locked version of ``ledger/{ledger_id}.json``; its version id."""
        ...

    async def entries(self) -> list[dict[str, Any]]:
        """The latest version of every entry, read from S3 and never from the database."""
        ...


@dataclass(frozen=True)
class DeadLetter:
    """One message of a dead-letter queue, as received."""

    receipt: str
    body: str
    attributes: dict[str, str]  # string attributes; ``DLQReason`` is set for a poison message


class DeadLetters(Protocol):
    """The dead-letter queue of ``tender-llm-ingestion-q`` (sweep J3)."""

    async def receive(self, max_messages: int = 10) -> list[DeadLetter]:
        """Messages, invisible to others for a while."""
        ...

    async def redrive(self, m: DeadLetter) -> None:
        """Send the body back to the source queue, then delete the dead letter."""
        ...

    async def delete(self, m: DeadLetter) -> None:
        """Remove the dead letter."""
        ...

    async def release(self, m: DeadLetter) -> None:
        """Leave it: visible again at once."""
        ...


@dataclass(frozen=True)
class ParsedDoc:
    """What one sandboxed parse returns (LLD 7.3): the pages read, and the pages left for OCR."""

    kind: str  # a ``domain.sniff.Kind`` value
    lane: str | None  # the lane the kind starts in; None for a refused kind
    count: int | None  # pages of a paginated source; None for Word, sheets, CSV, text
    pages: tuple[IrPage, ...]
    ocr: tuple[tuple[int, str], ...]  # (page number, why it goes to lane B), in page order
    mismatch: bool = False  # the declared type disagreed with the content: a warning


class ParseRefusal(Exception):
    """The sandboxed reader refused: ``code`` is a cause of LLD 22.2 (``corrupt_file``, ...)."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class DocumentParser(Protocol):
    """Parses and renders an untrusted document in the parser sandbox (SEC-18).

    Both calls raise ``ParseRefusal`` (a code), ``sandbox.LimitExceeded`` (a cap) or
    ``sandbox.ChildStopped`` (``stop`` turned true while the child ran). The caller never opens the
    bytes itself.
    """

    async def parse(
        self, data: bytes, media_type: str, extension: str | None,
        stop: Callable[[], bool] | None = None,
    ) -> ParsedDoc:  # fmt: skip
        """Sniff by content, route the lane, read every page the text layer can give."""
        ...

    async def render(self, data: bytes, page: int, stop: Callable[[], bool] | None = None) -> bytes:
        """Page ``page`` (from 1) as one JPEG flattened onto white, at the configured density."""
        ...


class OcrReader(Protocol):
    """The Gateway ``ocr`` route: one page image to its text (LLD 7.3 lane B)."""

    async def read(
        self, tenant_id: UUID, jpeg: bytes, *, payer: str, correlation_id: str = ""
    ) -> OcrOutcome:
        """One request; the answer, including no answer, is an outcome (hold, retry, refusal)."""
        ...


class ProfileCatalogue(Protocol):
    """The embedding profile records (ID-27): R&G's catalogue, read by profile id."""

    def get(self, profile_id: str) -> EmbeddingProfile | None:
        """The record, or None when the catalogue has no such profile."""
        ...
