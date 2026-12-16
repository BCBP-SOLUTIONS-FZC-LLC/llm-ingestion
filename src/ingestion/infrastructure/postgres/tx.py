"""``TxRunner`` over ``pgcommon.run_in_tx``: the tenant is bound inside the transaction (RLS-1)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from uuid import UUID

from pgcommon import GUCSet, Pool, run_in_tx, with_guc_set

from ingestion.application.ports import Tx


class PgTxRunner:
    """Runs units of work on one pool; each is one transaction with the tenant bound locally."""

    def __init__(self, pool: Pool) -> None:
        """``pool`` comes from ``pools.create_pool`` (behind PgBouncer, probe passed)."""
        self._pool = pool

    async def run[T](self, tenant_id: UUID, fn: Callable[[Tx], Awaitable[T]]) -> T:
        """Commit when ``fn`` returns, roll back when it raises."""
        with with_guc_set(GUCSet(tenant_id=str(tenant_id))):
            return await run_in_tx(self._pool, fn)
