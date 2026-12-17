"""Application errors as RFC 9457 problems with the upper-snake codes of LLD 22.1."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapicommon.exceptions import problem_response
from fastapicommon.problem import TYPE_NOT_FOUND, TYPE_VALIDATION_FAILED, problem_type

from ingestion.application.queries import BadRequest, NotFound, Refused

DOMAIN = "llm-ingestion"
CONFLICTS = {
    "VERSION_NOT_QUARANTINED": problem_type(
        DOMAIN, "version-not-quarantined", "Version is not quarantined", 409,
        "VERSION_NOT_QUARANTINED",
    ),
    "REINDEX_IN_PROGRESS": problem_type(
        DOMAIN, "reindex-in-progress", "A re-index is already open", 409, "REINDEX_IN_PROGRESS"
    ),
    "DOCUMENT_DELETED": problem_type(
        DOMAIN, "document-deleted", "Document is deleted or purged", 409, "DOCUMENT_DELETED"
    ),
}  # fmt: skip


def register_error_handlers(app: FastAPI) -> None:
    """Install the three handlers of the routes' errors."""

    async def not_found(request: Request, exc: Exception) -> JSONResponse:
        return problem_response(request, TYPE_NOT_FOUND)

    async def bad(request: Request, exc: Exception) -> JSONResponse:
        return problem_response(request, TYPE_VALIDATION_FAILED, detail=str(exc))

    async def refused(request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, Refused)
        return problem_response(request, CONFLICTS[exc.code])

    app.add_exception_handler(NotFound, not_found)
    app.add_exception_handler(BadRequest, bad)
    app.add_exception_handler(Refused, refused)
