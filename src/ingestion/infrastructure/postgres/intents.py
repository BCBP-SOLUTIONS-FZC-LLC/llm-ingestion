"""``c_i6_intent`` rows (LLD 4.3.3, 6.5): not content."""

from __future__ import annotations

from uuid import UUID, uuid4

from ingestion.application.ports import Tx


async def insert_intent(tx: Tx, tenant_id: UUID, collection_id: UUID, reason: str) -> None:
    """Record that R&G must be told this collection changed; retried until it acknowledges."""
    await tx.execute(
        "INSERT INTO ingestion.c_i6_intent (intent_id, tenant_id, collection_id, reason) "
        "VALUES ($1, $2, $3, $4)",
        uuid4(), tenant_id, collection_id, reason,
    )  # fmt: skip


class PgIntents:
    """The ``Intents`` port over this module."""

    insert_intent = staticmethod(insert_intent)
