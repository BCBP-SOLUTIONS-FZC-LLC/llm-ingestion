"""The durable erasure ledger (LLD 8.6): immutable JSON objects under ``ledger/{ledger_id}/``.

The bucket has Object Lock (compliance mode, Platform's PE-OQ-18 answer: one bucket, entries kept 1
year by default; Ingestion may write and read, never delete). An erase writes an object when it
starts (intent), when its placement is saved and when it completes, each under its own key,
``ledger/{ledger_id}/{time}-{status}.json``, and the replay reads the latest of each entry. **One
object per write, never an overwrite of one key:** the LLD names ``ledger/{ledger_id}.json`` written
twice, but floci refuses any PUT over a key whose current version is locked (``AccessDenied``,
found by test), and an immutable log works on a store that behaves either way. The LLD §8.6 and
§4.6 say so. Ids, counts, times and the placement only: no content (ID-14).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from ingestion.infrastructure.storage.s3 import S3Store

PREFIX = "ledger/"
KEEP_DAYS = 365  # Platform's default retention for a ledger entry (PE-OQ-18)


class S3Ledger:
    """The ``DurableLedger`` port over the ledger bucket."""

    def __init__(
        self, store: S3Store, bucket: str, *, mode: str = "COMPLIANCE", keep_days: int = KEEP_DAYS
    ) -> None:
        """``bucket`` is ``LEDGER_BUCKET``; ``mode`` is the lock mode of each written object."""
        self._s, self._bucket, self._mode, self._days = store, bucket, mode, keep_days

    async def put(self, ledger_id: UUID, entry: dict[str, Any]) -> str:
        """Write one locked object of the entry; returns its key's version id."""
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        body = json.dumps({"ledger_id": str(ledger_id), **entry}, sort_keys=True).encode()
        key = f"{PREFIX}{ledger_id}/{stamp}-{entry.get('status', 'entry')}.json"
        return await self._s.put(
            self._bucket, key, body, lock_mode=self._mode, retain_days=self._days
        )

    async def entries(self) -> list[dict[str, Any]]:
        """The newest object of every entry: what the replay reads (never the database)."""
        newest: dict[str, tuple[str, str]] = {}
        for v in await self._s.list_versions(self._bucket, PREFIX):
            parts = v.key.split("/")
            if v.marker or len(parts) != 3:  # only ``ledger/{id}/{object}``
                continue
            entry_id = parts[1]
            if entry_id not in newest or v.key > newest[entry_id][0]:
                newest[entry_id] = (v.key, v.version_id)
        return [
            json.loads(await self._s.get_bytes(self._bucket, key, version))
            for key, version in (newest[k] for k in sorted(newest))
        ]
