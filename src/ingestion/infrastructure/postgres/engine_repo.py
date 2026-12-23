"""The engine's own queries (``application.engine_queries``) over the worker role's transaction."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from ingestion.application.engine_queries import StageInputs
from ingestion.application.ports import Tx
from ingestion.domain.ledger import ledger_id
from ingestion.infrastructure.postgres import sweep_queries as sq
from ingestion.infrastructure.postgres.erase import known as tender_known
from ingestion.infrastructure.postgres.ledger import entry as ledger_entry
from ingestion.infrastructure.postgres.starts import ingest_attempt


async def start_reindex(tx: Tx, version_id: UUID, request_id: UUID) -> int | None:
    """Set the request ``running`` (a repeat stays ``running``); the version's retry count."""
    row = await tx.fetchrow(
        "UPDATE ingestion.reindex_request SET status = 'running' "
        "WHERE request_id = $1 AND document_version_id = $2 AND status IN ('pending', 'running') "
        "RETURNING (SELECT count(*) FROM ingestion.reindex_request r "
        "WHERE r.document_version_id = $2 AND r.reason = 'manual_retry') AS attempt",
        request_id, version_id,
    )  # fmt: skip
    return None if row is None else int(row["attempt"])


async def close_reindex(tx: Tx, request_id: UUID, status: str) -> None:
    """Set an open request to ``done`` or ``failed``; a closed one is left as it is."""
    await tx.execute(
        "UPDATE ingestion.reindex_request SET status = $2::ingestion.reindex_status, "
        "completed_at = now() WHERE request_id = $1 AND status IN ('pending', 'running')",
        request_id, status,
    )  # fmt: skip


async def chunk_points(tx: Tx, version_id: UUID) -> list[tuple[UUID, int, int]]:
    """Every chunk row's collection, generation and ordinal."""
    rows = await tx.fetch(
        "SELECT collection_id, index_generation, chunk_ordinal FROM ingestion.chunk "
        "WHERE document_version_id = $1 ORDER BY index_generation, chunk_ordinal",
        version_id,
    )
    return [(UUID(str(r[0])), int(r[1]), int(r[2])) for r in rows]


async def open_ingest(tx: Tx, scope: str, target_id: UUID) -> list[tuple[UUID, int]]:
    """Versions whose workflow can still be running, with the attempt of its id (ST-4).

    Only ``manual_retry`` requests start a workflow; a role correction is applied in place (10.2).
    """
    where = {
        "document_version": "AND dv.document_version_id = $1",
        "tender": "AND dv.tender_id = $1",
        "tenant": "AND $1::uuid IS NOT NULL",  # row security already limits it to the tenant
    }[scope]
    rows = await tx.fetch(
        "SELECT dv.document_version_id, (SELECT count(*) FROM ingestion.reindex_request r "
        "WHERE r.document_version_id = dv.document_version_id AND r.reason = 'manual_retry') "
        "FROM ingestion.document_version dv WHERE dv.state IN ('received', 'parsing') "
        + where
        + " ORDER BY dv.created_at, dv.document_version_id",
        target_id,
    )
    return [(UUID(str(r[0])), int(r[1])) for r in rows]


async def open_erases(tx: Tx) -> list[tuple[str, UUID]]:
    """The tenant's document and tender erases that have not completed."""
    rows = await tx.fetch(
        "SELECT scope::text, target_id FROM ingestion.erasure_ledger "
        "WHERE status <> 'completed' AND scope IN ('document_version', 'tender') "
        "ORDER BY started_at, target_id"
    )
    return [(str(r[0]), UUID(str(r[1]))) for r in rows]


async def save_placement(
    tx: Tx, tenant_id: UUID, scope: str, target_id: UUID, collection_ids: list[UUID],
    placement_json: str,
) -> None:  # fmt: skip
    """The erase's placement in its ledger row, created here when the intent is missing."""
    await tx.execute(
        "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, "
        "collection_ids, placement) "
        "VALUES ($1, $2, $3::ingestion.erasure_scope, $4, $5, $6::jsonb) "
        "ON CONFLICT (scope, target_id) DO UPDATE SET collection_ids = EXCLUDED.collection_ids, "
        "placement = EXCLUDED.placement WHERE ingestion.erasure_ledger.status <> 'completed'",
        ledger_id(scope, target_id), tenant_id, scope, target_id, collection_ids, placement_json,
    )  # fmt: skip


async def restore_intent(
    tx: Tx, tenant_id: UUID, scope: str, target_id: UUID, started_at: datetime
) -> None:
    """Recreate a lost ledger row from its S3 entry, keeping the entry's own ``started_at``.

    The tenant gate counts the soak from this row; an existing row is left as it is.
    """
    await tx.execute(
        "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, started_at) "
        "VALUES ($1, $2, $3::ingestion.erasure_scope, $4, $5) ON CONFLICT (scope, target_id) "
        "DO NOTHING",
        ledger_id(scope, target_id), tenant_id, scope, target_id, started_at,
    )  # fmt: skip


async def saved_placement(tx: Tx, scope: str, target_id: UUID) -> str | None:
    """The saved placement JSON; None when the ledger row is missing or holds none."""
    v = await tx.fetchval(
        "SELECT placement::text FROM ingestion.erasure_ledger "
        "WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
        scope, target_id,
    )  # fmt: skip
    return None if v is None or v == "{}" else str(v)


async def stage_inputs(tx: Tx, version_id: UUID) -> StageInputs | None:
    """The version's source columns, role and placement (``ing_activity`` may read them all)."""
    r = await tx.fetchrow(
        "SELECT state::text, object_key, object_version_id, wrapped_data_key, size_bytes, sha256, "
        "media_type, extension, document_id, version_number, tender_id, document_role, "
        "role_version, knowledge_level::text, collection_id, index_generation, embedding_profile "
        "FROM ingestion.document_version WHERE document_version_id = $1",
        version_id,
    )  # fmt: skip
    if r is None:
        return None
    return StageInputs(
        str(r["state"]), r["object_key"], str(r["object_version_id"]), r["wrapped_data_key"],
        int(r["size_bytes"]), str(r["sha256"]), str(r["media_type"]), r["extension"],
        UUID(str(r["document_id"])), int(r["version_number"]),
        None if r["tender_id"] is None else UUID(str(r["tender_id"])), r["document_role"],
        int(r["role_version"]), r["knowledge_level"],
        None if r["collection_id"] is None else UUID(str(r["collection_id"])),
        r["index_generation"], r["embedding_profile"],
    )  # fmt: skip


async def record_parse(
    tx: Tx, version_id: UUID, pages_parsed: int, ocr_pages: int, pages_needs_review: int,
    majority_language: str | None,
) -> None:  # fmt: skip
    """Counts and majority language of the parse, kept on the row (never a metric label)."""
    await tx.execute(
        "UPDATE ingestion.document_version SET pages_parsed = $2, ocr_pages = $3, "
        "pages_needs_review = $4, majority_language = $5 "
        "WHERE document_version_id = $1 AND state = 'parsing'",
        version_id, pages_parsed, ocr_pages, pages_needs_review, majority_language,
    )  # fmt: skip


async def merge_counts(tx: Tx, scope: str, target_id: UUID, counts_json: str) -> None:
    """Add keys to the ledger row's counts; a repeat that finds nothing keeps the larger number."""
    await tx.execute(
        "UPDATE ingestion.erasure_ledger SET counts = COALESCE((SELECT jsonb_object_agg(k, m) "
        "FROM (SELECT key AS k, max((value)::text::numeric) AS m FROM (SELECT * FROM "
        "jsonb_each(counts) UNION ALL SELECT * FROM jsonb_each($3::jsonb)) s GROUP BY key) t), "
        "'{}'::jsonb) WHERE scope = $1::ingestion.erasure_scope AND target_id = $2",
        scope, target_id, counts_json,
    )  # fmt: skip


async def close_ledger(tx: Tx, tenant_id: UUID, scope: str, target_id: UUID) -> tuple[bool, str]:
    """Complete the row once (a missing one is created completed); a repeat changes nothing."""
    row = await tx.fetchrow(
        "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, status, "
        "completed_at) VALUES ($1, $2, $3::ingestion.erasure_scope, $4, 'completed', now()) "
        "ON CONFLICT (scope, target_id) DO UPDATE SET status = 'completed', completed_at = now() "
        "WHERE ingestion.erasure_ledger.status <> 'completed' RETURNING counts::text",
        ledger_id(scope, target_id), tenant_id, scope, target_id,
    )  # fmt: skip
    if row is not None:
        return True, str(row[0])
    return False, "{}"


async def erase_rows_left(tx: Tx, scope: str, target_id: UUID) -> int:
    """Chunk rows of the version, or chunk and version rows of the tender."""
    if scope == "tenant":
        return await sq.tenant_rows_left(tx)
    if scope == "document_version":
        return int(
            await tx.fetchval(
                "SELECT count(*) FROM ingestion.chunk WHERE document_version_id = $1", target_id
            )
        )
    return int(
        await tx.fetchval(
            "SELECT (SELECT count(*) FROM ingestion.chunk WHERE tender_id = $1) "
            "+ (SELECT count(*) FROM ingestion.document_version WHERE tender_id = $1)",
            target_id,
        )
    )


async def null_source_keys(tx: Tx, version_id: UUID) -> None:
    """No key material outlives the erase (LLD 8.5)."""
    await tx.execute(
        "UPDATE ingestion.document_version SET object_key = NULL, wrapped_data_key = NULL "
        "WHERE document_version_id = $1",
        version_id,
    )


class PgEngineQueries:
    """The ``EngineQueries`` port over this module."""

    start_reindex = staticmethod(start_reindex)
    close_reindex = staticmethod(close_reindex)
    chunk_points = staticmethod(chunk_points)
    open_ingest = staticmethod(open_ingest)
    open_erases = staticmethod(open_erases)
    save_placement = staticmethod(save_placement)
    saved_placement = staticmethod(saved_placement)
    restore_intent = staticmethod(restore_intent)
    stage_inputs = staticmethod(stage_inputs)
    record_parse = staticmethod(record_parse)
    merge_counts = staticmethod(merge_counts)
    close_ledger = staticmethod(close_ledger)
    erase_rows_left = staticmethod(erase_rows_left)
    tender_collections = staticmethod(tender_known)
    null_source_keys = staticmethod(null_source_keys)
    ledger_entry = staticmethod(ledger_entry)


class PgSweepQueries:
    """The ``SweepQueries`` port over ``sweep_queries``."""

    tenants = staticmethod(sq.tenants)
    ingest_attempt = staticmethod(ingest_attempt)
    stuck_versions = staticmethod(sq.stuck_versions)
    received_older_than = staticmethod(sq.received_older_than)
    close_stale_reindex = staticmethod(sq.close_stale_reindex)
    unfinished_indexed = staticmethod(sq.unfinished_indexed)
    version_data = staticmethod(sq.version_data)
    tenant_collections = staticmethod(sq.tenant_collections)
    tender_version_ids = staticmethod(sq.tender_version_ids)
    delete_tenant_rows = staticmethod(sq.delete_tenant_rows)
    tenant_rows_left = staticmethod(sq.tenant_rows_left)
    mark_tenant_purged = staticmethod(sq.mark_tenant_purged)
