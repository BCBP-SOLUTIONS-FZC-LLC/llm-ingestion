"""``pending_role``, ``reindex_request`` and the in-place role update (LLD 10.2, 4.3.3)."""

from __future__ import annotations

from uuid import UUID, uuid4

from ingestion.application.ports import Tx


async def store_pending(
    tx: Tx, tenant_id: UUID, version_id: UUID, role: str, role_version: int
) -> bool:
    """Keep the highest ``role_version`` per version; False when an equal or newer one is stored."""
    tag = await tx.execute(
        "INSERT INTO ingestion.pending_role AS p (document_version_id, tenant_id, document_role, "
        "role_version) VALUES ($1, $2, $3, $4) ON CONFLICT (document_version_id) DO UPDATE SET "
        "document_role = EXCLUDED.document_role, role_version = EXCLUDED.role_version "
        "WHERE EXCLUDED.role_version > p.role_version",
        version_id, tenant_id, role, role_version,
    )  # fmt: skip
    return tag == "INSERT 0 1"


async def take_pending(tx: Tx, version_id: UUID) -> tuple[str, int] | None:
    """The stored role and number for a version, if any (read; the caller deletes when applied)."""
    r = await tx.fetchrow(
        "SELECT document_role, role_version FROM ingestion.pending_role "
        "WHERE document_version_id = $1",
        version_id,
    )
    return None if r is None else (str(r["document_role"]), int(r["role_version"]))


async def delete_pending(tx: Tx, version_id: UUID) -> None:
    """Drop the pending role once it is applied or known to be older."""
    await tx.execute(
        "DELETE FROM ingestion.pending_role WHERE document_version_id = $1", version_id
    )


async def set_version_role(tx: Tx, version_id: UUID, role: str, role_version: int) -> bool:
    """Compare-and-set on ``role_version``: only a higher number changes the row."""
    tag = await tx.execute(
        "UPDATE ingestion.document_version SET document_role = $2, role_version = $3 "
        "WHERE document_version_id = $1 AND role_version < $3",
        version_id, role, role_version,
    )  # fmt: skip
    return tag == "UPDATE 1"


async def set_chunk_role(tx: Tx, version_id: UUID, role: str) -> int:
    """``document_role`` is one of the two columns TRG-5 lets change."""
    tag = await tx.execute(
        "UPDATE ingestion.chunk SET document_role = $2 WHERE document_version_id = $1 "
        "AND document_role IS DISTINCT FROM $2",
        version_id, role,
    )  # fmt: skip
    return int(tag.split()[-1])


async def record_request(
    tx: Tx, tenant_id: UUID, version_id: UUID, role_version: int, status: str
) -> None:
    """One ``reindex_request`` row for a role correction, with its final status."""
    await tx.execute(
        "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id, "
        "reason, role_version, status, requested_by, completed_at) "
        "VALUES ($1, $2, $3, 'role_corrected', $4, $5::ingestion.reindex_status, 'tender', "
        "CASE WHEN $5 IN ('done', 'failed') THEN now() END)",
        uuid4(), tenant_id, version_id, role_version, status,
    )  # fmt: skip


class PgRoles:
    """The ``Roles`` port over this module."""

    store_pending = staticmethod(store_pending)
    take_pending = staticmethod(take_pending)
    delete_pending = staticmethod(delete_pending)
    set_version_role = staticmethod(set_version_role)
    set_chunk_role = staticmethod(set_chunk_role)
    record_request = staticmethod(record_request)
