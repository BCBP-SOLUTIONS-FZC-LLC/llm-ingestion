"""Our working bucket (``S3_BUCKET``, LLD 4.6): the intermediates under ``{tenant}/ingestion/``.

The erase deletes every object version and delete marker under a prefix and counts them again
(LLD 8.2, 8.5). Nothing here touches Tender's source bucket: the source is never ours to delete
(LLD 8.2), and no function takes a bucket argument.
"""

from __future__ import annotations

from uuid import UUID

from ingestion.application.source import ObjectGone
from ingestion.infrastructure.storage.s3 import S3Store


class WorkingBucket:
    """The ``WorkingStore`` port over one bucket."""

    def __init__(self, store: S3Store, bucket: str) -> None:
        """``bucket`` is ``S3_BUCKET``."""
        self._s, self._bucket = store, bucket

    async def put(self, key: str, body: bytes) -> None:
        """Write one object (the bucket is versioned: a repeat is a new version of the same key)."""
        await self._s.put(self._bucket, key, body)

    async def get(self, key: str) -> bytes | None:
        """The latest version of ``key``; None when it does not exist."""
        try:
            return await self._s.get_bytes(self._bucket, key)
        except ObjectGone:
            return None

    async def count(self, prefix: str) -> int:
        """Object versions and delete markers under ``prefix`` (zero is what verify wants)."""
        return len(await self._s.list_versions(self._bucket, prefix))

    async def delete_prefix(self, prefix: str) -> int:
        """Delete every version and marker under ``prefix``; returns how many went."""
        return await self._s.delete_versions(
            self._bucket, await self._s.list_versions(self._bucket, prefix)
        )

    async def ingestion_version_ids(self, tenant_id: UUID) -> set[UUID]:
        """Version ids named by the keys under ``{tenant}/ingestion/`` (sweep J6, report only)."""
        out: set[UUID] = set()
        for v in await self._s.list_versions(self._bucket, f"{tenant_id}/ingestion/"):
            try:
                out.add(UUID(v.key.split("/")[2]))
            except IndexError, ValueError:
                continue
        return out
