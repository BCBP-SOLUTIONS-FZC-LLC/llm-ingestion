"""Valkey, only for the erase (LLD 4.6, 8.5): keys are ``{tenant_id}:{cache}:{discriminator}``.

Caches expire by TTL and are never the authority; the erase deletes the scope's keys anyway, so a
purged document leaves nothing a key scan finds. A key of the scope is one under the tenant's
prefix whose discriminator starts with one of the scope's ids (a version id or a tender id); a
tenant scope takes every key under ``{tenant_id}:``. **Not verified against a writer:** nothing in
this service writes a cache yet, so the discriminator shape is the LLD's convention, not a
checked one.
"""

from __future__ import annotations

from collections.abc import Sequence
from uuid import UUID

from valkey.asyncio import Valkey


def _owned(key: str, tenant_id: UUID, ids: Sequence[str] | None) -> bool:
    parts = key.split(":", 2)
    if len(parts) != 3 or parts[0] != str(tenant_id):
        return False
    return ids is None or any(parts[2].startswith(i) for i in ids)


class ValkeyCaches:
    """Counts and deletes a scope's keys with ``SCAN`` (never ``KEYS``)."""

    def __init__(self, client: Valkey) -> None:
        """``client`` is an asyncio client on ``VALKEY_URL``."""
        self._c = client

    async def _scan(self, tenant_id: UUID, ids: Sequence[str] | None) -> list[str]:
        found: list[str] = []
        async for raw in self._c.scan_iter(match=f"{tenant_id}:*", count=500):
            key = raw.decode(errors="replace") if isinstance(raw, bytes) else str(raw)
            if _owned(key, tenant_id, ids):
                found.append(key)
        return found

    async def count(self, tenant_id: UUID, ids: Sequence[str] | None) -> int:
        """Keys of the scope still there; ``ids`` None is the whole tenant."""
        return len(await self._scan(tenant_id, ids))

    async def delete(self, tenant_id: UUID, ids: Sequence[str] | None) -> int:
        """Delete the scope's keys; returns how many went."""
        keys = await self._scan(tenant_id, ids)
        return int(await self._c.delete(*keys)) if keys else 0

    async def aclose(self) -> None:
        """Close the connection pool."""
        await self._c.aclose()
