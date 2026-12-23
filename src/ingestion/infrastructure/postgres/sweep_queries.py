"""The reads and writes of the sweeps and of the tenant erase, as the worker role.

Every function runs in a transaction with one tenant bound (RLS-1); ``tenants`` is the one that
needs none, because ``tenant_registry`` has no row security (ids and a status only, RLS-4).
"""

from __future__ import annotations

from datetime import timedelta
from uuid import UUID

from ingestion.application.engine_queries import StuckVersion, VersionData
from ingestion.application.ports import Tx
from ingestion.domain.collections import TENANT_WIDE_ID


async def tenants(tx: Tx) -> list[UUID]:
    """Every tenant that is not purged, from the registry (LLD 13.4)."""
    rows = await tx.fetch(
        "SELECT tenant_id FROM ingestion.tenant_registry WHERE status <> 'purged' "
        "ORDER BY tenant_id"
    )
    return [UUID(str(r[0])) for r in rows]


async def stuck_versions(tx: Tx, workflow_bound_s: int) -> list[StuckVersion]:
    """`received` and `parsing` versions with their active seconds and current hold (J1).

    Active time is time since receipt minus recorded hold time and minus the hold in progress
    (LLD 13.4): a held version's clock is stopped, and a hold has its own limit.
    """
    rows = await tx.fetch(
        "SELECT document_version_id, state::text, hold_reason, "
        "  extract(epoch FROM (now() - created_at))::bigint - hold_seconds "
        "    - COALESCE(extract(epoch FROM (now() - held_since))::bigint, 0) AS active_s, "
        "  COALESCE(extract(epoch FROM (now() - held_since))::bigint, 0) AS held_for_s, "
        "  (SELECT count(*) FROM ingestion.reindex_request r WHERE r.document_version_id = "
        "     v.document_version_id AND r.reason = 'manual_retry') AS attempt "
        "FROM ingestion.document_version v WHERE state IN ('received', 'parsing') "
        "AND (hold_reason IS NOT NULL OR "
        "  extract(epoch FROM (now() - created_at))::bigint - hold_seconds > $1) "
        "ORDER BY created_at",
        workflow_bound_s,
    )  # fmt: skip
    return [
        StuckVersion(UUID(str(r[0])), str(r[1]), r[2], int(r[3]), int(r[4]), int(r[5]))
        for r in rows
    ]


async def received_older_than(tx: Tx, min_age_s: int, limit: int) -> list[tuple[UUID, int]]:
    """`received` versions of the bound tenant older than ``min_age_s``, with their attempt (J2)."""
    rows = await tx.fetch(
        "SELECT document_version_id, (SELECT count(*) FROM ingestion.reindex_request r "
        "WHERE r.document_version_id = v.document_version_id AND r.reason = 'manual_retry') "
        "FROM ingestion.document_version v WHERE state = 'received' "
        "AND created_at < now() - make_interval(secs => $1) ORDER BY created_at LIMIT $2",
        min_age_s, limit,
    )  # fmt: skip
    return [(UUID(str(r[0])), int(r[1])) for r in rows]


async def close_stale_reindex(tx: Tx, bound: timedelta) -> int:
    """Set ``failed`` on requests stuck ``running`` for longer than ``bound`` (J4)."""
    tag = await tx.execute(
        "UPDATE ingestion.reindex_request SET status = 'failed', completed_at = now() "
        "WHERE status = 'running' AND updated_at < now() - $1::interval",
        bound,
    )
    return int(tag.split()[-1])


async def unfinished_indexed(tx: Tx) -> list[UUID]:
    """`indexed` versions J5 must finish: not yet notified, or hidden though not deleted."""
    rows = await tx.fetch(
        "SELECT v.document_version_id FROM ingestion.document_version v "
        "LEFT JOIN ingestion.version_tombstone t ON t.document_version_id = v.document_version_id "
        "WHERE v.state = 'indexed' AND (v.indexed_notified_at IS NULL OR "
        "  (COALESCE(t.status::text, '') <> 'deleted' AND NOT EXISTS ("
        "     SELECT 1 FROM ingestion.chunk c WHERE c.document_version_id = v.document_version_id "
        "     AND c.is_current))) ORDER BY v.created_at"
    )
    return [UUID(str(r[0])) for r in rows]


async def version_data(tx: Tx) -> list[VersionData]:
    """Every version's placement and state, and its chunk rows' key facts (J6)."""
    out: list[VersionData] = []
    for v in await tx.fetch(
        "SELECT document_version_id, state::text, tender_id, collection_id, physical_collection, "
        "shard_key, index_generation FROM ingestion.document_version"
    ):
        chunks = await tx.fetch(
            "SELECT chunk_ordinal, index_generation, (length(tsv) = 0) AS no_tsv "
            "FROM ingestion.chunk WHERE document_version_id = $1",
            v[0],
        )
        out.append(
            VersionData(
                UUID(str(v[0])), str(v[1]), v[2], v[3], v[4], v[5],
                None if v[6] is None else int(v[6]),
                tuple((int(c[0]), int(c[1]), bool(c[2])) for c in chunks),
            )
        )  # fmt: skip
    return out


async def tenant_collections(
    tx: Tx,
) -> tuple[list[tuple[UUID, UUID]], dict[UUID, set[int]]]:
    """``(collection_id, tender_id)`` pairs and generations the bound tenant's rows name.

    A tenant-level collection carries the sentinel as its tender id. Row security limits both
    reads to the bound tenant.
    """
    pairs: set[tuple[UUID, UUID]] = set()
    for r in await tx.fetch(
        "SELECT DISTINCT collection_id, tender_id FROM ingestion.document_version "
        "WHERE collection_id IS NOT NULL"
    ):
        pairs.add((r[0], r[1] or TENANT_WIDE_ID))
    gens: dict[UUID, set[int]] = {}
    for r in await tx.fetch(
        "SELECT DISTINCT collection_id, tender_id, index_generation FROM ingestion.chunk"
    ):
        pairs.add((r[0], r[1]))
        gens.setdefault(r[0], set()).add(int(r[2]))
    return sorted(pairs, key=lambda p: (str(p[0]), str(p[1]))), gens


async def tender_version_ids(tx: Tx, tender_id: UUID) -> list[UUID]:
    """Version ids of a tender, saved at ``read_placement`` for the S3 prefixes (LLD 8.3)."""
    rows = await tx.fetch(
        "SELECT document_version_id FROM ingestion.document_version WHERE tender_id = $1 "
        "ORDER BY document_version_id",
        tender_id,
    )
    return [UUID(str(r[0])) for r in rows]


def _n(tag: str) -> int:
    return int(tag.split()[-1])


async def delete_tenant_rows(tx: Tx) -> tuple[int, int, int, int]:
    """Delete the bound tenant's rows, children first (LLD 8.4 step 4, 8.5).

    ``tenant_registry`` and ``erasure_ledger`` stay. Row security limits every statement to the
    bound tenant: none names a tenant, so none can reach another's rows.
    Returns (chunks, tombstones, versions, rows left).
    """
    chunks = _n(await tx.execute("DELETE FROM ingestion.chunk"))
    for table in ("quarantine", "reindex_request", "pending_role", "c_i6_intent"):
        await tx.execute(f"DELETE FROM ingestion.{table}")  # noqa: S608 - a fixed list
    tombs = _n(await tx.execute("DELETE FROM ingestion.version_tombstone"))
    vers = _n(await tx.execute("DELETE FROM ingestion.document_version"))
    return chunks, tombs, vers, await tenant_rows_left(tx)


async def tenant_rows_left(tx: Tx) -> int:
    """Rows of the bound tenant in every table the erase empties."""
    return int(
        await tx.fetchval(
            "SELECT (SELECT count(*) FROM ingestion.chunk) "
            "+ (SELECT count(*) FROM ingestion.document_version) "
            "+ (SELECT count(*) FROM ingestion.version_tombstone) "
            "+ (SELECT count(*) FROM ingestion.quarantine) "
            "+ (SELECT count(*) FROM ingestion.reindex_request) "
            "+ (SELECT count(*) FROM ingestion.pending_role) "
            "+ (SELECT count(*) FROM ingestion.c_i6_intent)"
        )
    )


async def mark_tenant_purged(tx: Tx, tenant_id: UUID) -> bool:
    """``purging`` to ``purged`` for the bound tenant, through the migration's function."""
    return bool(await tx.fetchval("SELECT ingestion.mark_tenant_purged($1)", tenant_id))
