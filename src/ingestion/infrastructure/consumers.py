"""The queue consumers (A1.1, LLD 7.1.1, 8.2 to 8.4, 11.4, 11.5): one handler per queue.

Each message runs through ``eventcommon`` (DEP-9): ``SQSConsumer`` parses and routes it,
``inbox.Store.process`` (behind the ``Once`` port) claims ``(event_id, consumer)`` and commits the
work in one transaction. **After the commit** the handler starts the workflow, and only when that
returns does the consumer acknowledge. Temporal unreachable raises, so the message stays on the
queue. A redelivery finds its claim already committed (``duplicate_event``), so it does not redo
the work but does repeat the start, which is idempotent: that is what makes "do not acknowledge"
mean something (without it the redelivery would be acknowledged with no workflow started, and for a
purge nothing else restarts the erase).

``DR_MODE`` (ID-24, LLD 17.8) changes one thing here: no erase workflow is started. The tombstone
and the ledger intent are still written, so the ledger replay finds them. Ingest starts, the
tombstones and the role events go on, as the LLD says.

Poison messages are dead-lettered with a reason (``decode_error`` and ``invalid_envelope`` by the
library, ``schema_violation`` and ``unknown_event_type`` here). Nothing here logs a payload, an id
or a tenant (INT-8).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID

from eventcommon import Envelope, source_message_from_context
from eventcommon.consumer import SQSDLQPublisher
from fastapicommon.logging import get_logger

from ingestion.application import visibility
from ingestion.application.intake import handle_version_received
from ingestion.application.lifecycle_events import (
    TombstoneResult,
    handle_tenant_purged,
    handle_tender_purged,
    handle_tombstone_event,
)
from ingestion.application.ports import Ledger, Once, TxRunner, VectorIndex, WorkflowStarter
from ingestion.application.role_events import RoleApplyFailed, apply_role, store_role_event
from ingestion.domain.intake import SchemaViolation
from ingestion.domain.lifecycle import State
from ingestion.domain.tombstone import TombstoneStatus
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.inbox import PgInbox
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.ledger import PgLedger
from ingestion.infrastructure.postgres.roles import PgRoles
from ingestion.infrastructure.postgres.starts import ingest_attempt
from ingestion.infrastructure.postgres.tombstones import PgTombstones
from ingestion.infrastructure.postgres.versions import PgVersions

log = get_logger(__name__)

TENDER_CONSUMER = "tender-llm-ingestion-q"  # the dedup key of Tender's queue (LLD 11.1)
IAM_CONSUMER = "tenant-purge"  # the dedup key of the purge queue (its name is open, LLD 11.1)
TOMBSTONES = {
    "TenderDocumentDeleted": TombstoneStatus.DELETED,
    "TenderDocumentRestored": TombstoneStatus.RESTORED,
    "TenderDocumentPurged": TombstoneStatus.PURGED,
}


def _uid(payload: Any, key: str) -> UUID:
    """A canonical uuid field of an object payload, else ``SchemaViolation``."""
    if not isinstance(payload, dict):
        raise SchemaViolation("payload is not an object")
    v = payload.get(key)
    try:
        u = UUID(str(v))
    except ValueError:
        raise SchemaViolation(f"{key} is not a uuid") from None
    if not isinstance(v, str) or str(u) != v:
        raise SchemaViolation(f"{key} is not a canonical uuid")
    return u


def _tenant_of(env: Envelope[Any]) -> UUID:
    try:
        u = UUID(env.tenant_id)
    except ValueError:
        raise SchemaViolation("the envelope tenant is not a uuid") from None
    if str(u) != env.tenant_id:
        raise SchemaViolation("the envelope tenant is not a canonical uuid")
    return u


class _Base:
    """What both handlers share: the pools, the starter, the dead-letter path and the starts."""

    consumer = ""

    def __init__(
        self,
        inbox: PgInbox,
        app: TxRunner,
        starter: WorkflowStarter,
        dlq: SQSDLQPublisher,
        *,
        dr_mode: bool,
        soak_days: int,
        ledger: Ledger | None = None,
    ) -> None:
        """``app`` is the service role's runner; ``dr_mode`` and ``soak_days`` are settings.

        ``ledger`` writes the intent (the database row, plus the S3 entry when wired).
        """
        self._inbox, self._app, self._starter, self._dlq = inbox, app, starter, dlq
        self._dr_mode, self._soak_days = dr_mode, soak_days
        self._ledger: Ledger = ledger or PgLedger()

    def _once(self, env: Envelope[Any], tenant: UUID) -> Once[Any]:
        return self._inbox.once(self.consumer, env, tenant)

    async def _dead_letter(self, env: Envelope[Any], reason: str) -> None:
        """Forward the raw message to the queue's DLQ with ``reason``, then return.

        The consumer then deletes it. A failed forward raises, so the message stays for a retry.
        """
        src = source_message_from_context()
        if src is None:  # not inside a consumer: nothing to forward, refuse loudly
            raise RuntimeError("no source message to dead-letter")
        await self._dlq.send_to_dlq(src.queue_url, src.body, src.attributes, reason)
        log.warning("dead_lettered", reason=reason)  # the type is the sender's text: not logged

    async def _ensure_erase(
        self, tenant: UUID, scope: str, target: UUID, trace_id: str, *, only_if_open: bool
    ) -> bool:
        """Start ``erase:{scope}:{target}`` from its ledger row; never under ``DR_MODE``.

        ``only_if_open`` is the redelivery of an event already handled: a closed ledger row is left
        alone. Returns whether this call started it.
        """
        if self._dr_mode:
            return False
        entry = await self._app.run(tenant, lambda tx: self._ledger.entry(tx, scope, target))
        if entry is None or (only_if_open and entry.status == "completed"):
            return False
        not_before = 0
        if scope == "tenant":  # a fixed time from the row, so a redelivery never moves the soak
            not_before = int((entry.started_at + timedelta(days=self._soak_days)).timestamp())
        return await self._starter.start_erase(
            tenant, scope, target, entry.ledger_id, trace_id, not_before
        )

    async def _after_purge(
        self, r: TombstoneResult, tenant: UUID, scope: str, target: UUID, env: Envelope[Any]
    ) -> None:
        if r.outcome == "duplicate_event":
            await self._ensure_erase(tenant, scope, target, env.trace_id, only_if_open=True)
        elif r.start_erase:
            await self._ensure_erase(tenant, scope, target, env.trace_id, only_if_open=False)


class TenderQueueHandler(_Base):
    """``tender-llm-ingestion-q``: the eight events of LLD 11.4 (LLD 11.1)."""

    consumer = TENDER_CONSUMER

    def __init__(
        self,
        inbox: PgInbox,
        app: TxRunner,
        activity: TxRunner,
        index: VectorIndex,
        starter: WorkflowStarter,
        dlq: SQSDLQPublisher,
        *,
        dr_mode: bool,
        soak_days: int,
        ledger: Ledger | None = None,
    ) -> None:
        """Build the handler; ``activity`` and ``index`` serve what ``ing_app`` cannot.

        That is the visibility step and the in-place role change (``chunk`` is read-only for the
        service role, LLD 3.3).
        """
        super().__init__(
            inbox, app, starter, dlq, dr_mode=dr_mode, soak_days=soak_days, ledger=ledger
        )
        self._activity, self._index = activity, index

    async def __call__(self, env: Envelope[Any]) -> None:
        """Handle one message; raising leaves it on the queue for redelivery."""
        try:
            tenant = _tenant_of(env)
            await self._route(env, tenant)
        except SchemaViolation:
            await self._dead_letter(env, "schema_violation")

    async def _route(self, env: Envelope[Any], tenant: UUID) -> None:
        data = env.data
        match env.type:
            case "TenderDocumentVersionReceived":
                await self._received(env, tenant)
            case "TenderDocumentClassified" | "TenderDocumentRoleCorrected":
                await self._role(env, tenant)
            case "TenderDocumentDeleted" | "TenderDocumentRestored" | "TenderDocumentPurged":
                await self._tombstone(env, tenant, _uid(data, "document_version_id"))
            case "TenderRestricted":
                _uid(data, "tender_id")  # recorded and acknowledged: R&G drives the copy (11.4)
                await self._once(env, tenant)(_noop)
            case "TenderPurged":
                tender = _uid(data, "tender_id")
                r = await handle_tender_purged(
                    self._once(env, tenant), PgIntake(), self._ledger, tenant, tender, self._dr_mode
                )
                await self._after_purge(r, tenant, "tender", tender, env)
            case _:
                await self._dead_letter(env, "unknown_event_type")

    async def _received(self, env: Envelope[Any], tenant: UUID) -> None:
        r = await handle_version_received(
            self._once(env, tenant), PgIntake(), PgOutbox(), tenant, env.data, env.trace_id
        )
        if r.outcome == "schema_violation":
            await self._dead_letter(env, "schema_violation")
            return
        if r.start_workflow or r.outcome == "duplicate_event":
            await self._ensure_ingest(env, tenant, _uid(env.data, "document_version_id"))

    async def _ensure_ingest(self, env: Envelope[Any], tenant: UUID, version: UUID) -> None:
        """Start the version's workflow when its row is still ``received``; idempotent (ST-4)."""

        async def look(tx: Any) -> tuple[State | None, int]:
            row = await PgVersions().get(tx, version)
            return (None if row is None else row.state), await ingest_attempt(tx, version)

        state, attempt = await self._app.run(tenant, look)
        if state is State.RECEIVED:
            await self._starter.start_ingest(
                tenant, version, attempt, env.trace_id, env.correlation_id
            )

    async def _role(self, env: Envelope[Any], tenant: UUID) -> None:
        version = _uid(env.data, "document_version_id")
        role, number = env.data.get("document_role"), env.data.get("role_version")
        if not isinstance(role, str) or not role or isinstance(number, bool):
            raise SchemaViolation("document_role and role_version are required")
        if not isinstance(number, int) or number < 0:
            raise SchemaViolation("role_version must be a non-negative integer")
        r = await store_role_event(
            self._once(env, tenant), PgIntake(), PgRoles(), PgVersions(), tenant, version, role,
            number,
        )  # fmt: skip
        if r.outcome != "stored_pending":
            return
        try:  # an indexed version takes it in place now; any other state keeps it pending
            await apply_role(
                self._activity, PgRoles(), PgVersions(), PgChunks(), self._index, PgOutbox(),
                PgIntents(), tenant, version, env.trace_id,
            )  # fmt: skip
        except RoleApplyFailed:  # a `failed` request is recorded and alerts (HLD 1120)
            log.error("role_apply_failed", event_type=env.type)

    async def _tombstone(self, env: Envelope[Any], tenant: UUID, version: UUID) -> None:
        async def settle(t: UUID, tender: UUID | None, document: UUID) -> object:
            return await visibility.run(
                self._activity, PgVersions(), PgChunks(), self._index, t, tender, document,
                outbox=PgOutbox(), intents=PgIntents(), trace_id=env.trace_id,
            )  # fmt: skip

        status = TOMBSTONES[env.type]
        r = await handle_tombstone_event(
            self._once(env, tenant), PgIntake(), PgTombstones(), PgVersions(), settle, tenant,
            UUID(env.id), version, status, env.time,
            self._ledger if status is TombstoneStatus.PURGED else None, self._dr_mode,
        )  # fmt: skip
        if status is TombstoneStatus.PURGED:
            await self._after_purge(r, tenant, "document_version", version, env)


class IamPurgeHandler(_Base):
    """The tenant-purge queue: ``TenantMembershipsPurged`` only (LLD 8.4, 11.4)."""

    consumer = IAM_CONSUMER

    async def __call__(self, env: Envelope[Any]) -> None:
        """Flip the registry, write the intent, start ``erase:tenant:{id}`` with the soak's end.

        The payload's tenant must be the envelope's: a message naming another tenant is refused
        and dead-lettered, never acted on (LLD 11.2).
        """
        try:
            tenant = _tenant_of(env)
            if env.type != "TenantMembershipsPurged":
                await self._dead_letter(env, "unknown_event_type")
                return
            if _uid(env.data, "tenant_id") != tenant:
                raise SchemaViolation("the payload tenant is not the envelope's")
        except SchemaViolation:
            await self._dead_letter(env, "schema_violation")
            return
        r = await handle_tenant_purged(
            self._once(env, tenant), PgIntake(), self._ledger, tenant, self._dr_mode
        )
        await self._after_purge(r, tenant, "tenant", tenant, env)


async def _noop(tx: Any) -> None:
    """The work of an event that is only recorded."""
