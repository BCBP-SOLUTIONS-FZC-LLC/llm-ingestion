"""Events through the platform outbox, in the caller's transaction (INT-1, LLD 11.2)."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from eventcommon import new_envelope
from eventcommon.outbox.enqueue import enqueue_ordered

from ingestion.application.ports import Tx

SOURCE = "llm-ingestion"  # envelope source and actor (OQ-50)


class PgOutbox:
    """Writes one envelope per event; the version id is the subject and the ordering key."""

    async def publish(
        self,
        tx: Tx,
        event_type: str,
        tenant_id: UUID,
        document_version_id: UUID,
        payload: dict[str, Any],
        trace_id: str = "",
    ) -> None:
        """Insert into ``outbox_events`` inside the open transaction; delivery is the runner's."""
        env = new_envelope(
            event_type,
            SOURCE,
            payload,
            tenant_id=str(tenant_id),
            subject=str(document_version_id),
            actor=SOURCE,
            trace_id=trace_id,
        )
        await enqueue_ordered(tx, env, str(document_version_id))
