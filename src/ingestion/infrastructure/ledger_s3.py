"""The ledger the consumers write: the database row and, in the same breath, the S3 entry (LLD 8.6).

The intent is written to S3 **inside the consumer's transaction, before it commits**, so a failed
PUT raises and rolls the row back (and the message is retried): there is never a database intent
the durable ledger does not have. The id is a pure function of ``(scope, target)``, so a
redelivery writes the same key. A restore that loses the row finds the entry in S3.
"""

from __future__ import annotations

from uuid import UUID

from ingestion.application.ports import DurableLedger, LedgerEntry, Tx
from ingestion.domain.ledger import ledger_id
from ingestion.infrastructure.postgres import ledger as pg


class DurableIntentLedger:
    """The ``Ledger`` port: ``PgLedger`` plus the S3 intent."""

    def __init__(self, durable: DurableLedger) -> None:
        """``durable`` is the S3 ledger (``LEDGER_BUCKET``)."""
        self._durable = durable

    async def entry(self, tx: Tx, scope: str, target_id: UUID) -> LedgerEntry | None:
        """The database row."""
        return await pg.entry(tx, scope, target_id)

    async def write_intent(
        self, tx: Tx, tenant_id: UUID, scope: str, target_id: UUID
    ) -> tuple[bool, str]:
        """Insert the row once, and PUT the intent to S3 when this call created it."""
        created, status = await pg.write_intent(tx, tenant_id, scope, target_id)
        if created:
            row = await pg.entry(tx, scope, target_id)
            assert row is not None
            await self._durable.put(
                ledger_id(scope, target_id),
                {
                    "scope": scope, "target_id": str(target_id), "tenant_id": str(tenant_id),
                    "status": "intent", "started_at": row.started_at.isoformat(),
                    "placement": {}, "counts": {},
                },
            )  # fmt: skip
        return created, status

    async def mark_tenant_purging(self, tx: Tx, tenant_id: UUID) -> None:
        """Flip the registry (database only)."""
        await pg.mark_tenant_purging(tx, tenant_id)

    async def complete(self, tx: Tx, scope: str, target_id: UUID, counts: str) -> bool:
        """Close the database row (the S3 completion is written by the engine)."""
        return await pg.complete(tx, scope, target_id, counts)
