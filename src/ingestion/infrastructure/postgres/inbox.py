"""Dedup of consumed events through ``eventcommon.inbox`` (LLD 11.5, DEP-9): no hand-written SQL.

``Store.process`` claims the envelope id for the consumer and runs the work in one transaction that
commits or rolls back together, and serialises concurrent copies on the claim. It opens that
transaction with ``pgcommon.run_in_tx`` on the pool, so the pool's tenant provider binds the tenant
set here (RLS-1) and the work sees only that tenant's rows.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

from eventcommon import Envelope
from eventcommon.inbox import Store
from pgcommon import GUCSet, Pool, with_guc_set

from ingestion.application.ports import Once, Tx


class PgInbox:
    """The ``processed_events`` ledger of ``ingestion`` (the service role's ``search_path``)."""

    def __init__(self, pool: Pool) -> None:
        """``pool`` comes from ``pools.create_pool`` (behind PgBouncer, probe passed)."""
        self._pool = pool

    def once(self, consumer: str, env: Envelope[Any], tenant_id: UUID) -> Once[Any]:
        """``once`` for the message in hand: ``env`` is the real envelope of ``tenant_id``."""
        store = Store(self._pool, consumer)

        async def once[T](fn: Callable[[Tx], Awaitable[T]]) -> T | None:
            box: list[T] = []

            async def run(conn: Any) -> None:
                box.append(await fn(conn))

            with with_guc_set(GUCSet(tenant_id=str(tenant_id))):
                await store.process(env, run)
            return box[0] if box else None

        return once
