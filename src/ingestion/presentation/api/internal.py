"""Routes I-1 to I-5 (LLD 5.2). Every route declares ``require_tenant`` (LLD 5.1, API-11)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response

from ingestion.application import queries
from ingestion.application.ports import Reindex, StatusRepo, TxRunner
from ingestion.presentation.identity import require_tenant

router = APIRouter()
Tenant = Annotated[UUID, Depends(require_tenant)]


def _deps(request: Request) -> tuple[TxRunner, StatusRepo, Reindex]:
    s = request.app.state
    return s.runner, s.status_repo, s.reindex


@router.post("/internal/reindex/{document_version_id}", status_code=202)
async def reindex(document_version_id: UUID, tenant: Tenant, request: Request) -> Response:
    """I-1: retry a quarantined version. Tender's exact path (Tender LLD 13107); empty body."""
    runner, repo, rx = _deps(request)
    await queries.request_reindex(runner, repo, rx, tenant, document_version_id)
    return Response(status_code=202)


@router.get("/api/v1/internal/documents/{document_version_id}")
async def get_version(
    document_version_id: UUID, tenant: Tenant, request: Request
) -> dict[str, Any]:
    """I-2: one version's status."""
    runner, repo, _ = _deps(request)
    return await queries.version_status(runner, repo, tenant, document_version_id)


@router.get("/api/v1/internal/documents")
async def list_versions(
    tenant: Tenant,
    request: Request,
    state: Annotated[list[str] | None, Query()] = None,
    updated_after: datetime | None = None,
    cursor: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """I-3: versions by state, resumable."""
    runner, repo, _ = _deps(request)
    page = await queries.list_versions(
        runner, repo, tenant, tuple(state or ()), updated_after, cursor, limit
    )
    return {"items": page.items, "next_cursor": page.next_cursor}


@router.get("/api/v1/internal/collections/{collection_id}/status")
async def collection_status(
    collection_id: UUID, tenant: Tenant, request: Request
) -> dict[str, Any]:
    """I-4: counts of versions by state for one collection."""
    runner, repo, _ = _deps(request)
    return await queries.collection_counts(runner, repo, tenant, collection_id)


@router.get("/api/v1/internal/quarantine")
async def quarantine(
    tenant: Tenant,
    request: Request,
    collection_id: UUID | None = None,
    cursor: str | None = None,
    limit: int = 100,
) -> dict[str, Any]:
    """I-5: quarantined versions with reasons, newest first."""
    runner, repo, _ = _deps(request)
    page = await queries.quarantine_list(runner, repo, tenant, collection_id, cursor, limit)
    return {"items": page.items, "next_cursor": page.next_cursor}
