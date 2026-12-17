"""App factory (LLD 5.1): the platform app plus this service's internal routes."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from fastapi import FastAPI
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from fastapicommon import create_platform_app

from ingestion.application.ports import Reindex, StatusRepo, TxRunner
from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.presentation.api import internal
from ingestion.presentation.errors import register_error_handlers
from ingestion.presentation.identity import require_tenant

PLATFORM_ROUTES = frozenset({"/health", "/live", "/ready", "/metrics"})
"""The library's own routes: no caller identity by design."""


def _calls(dependant: Dependant) -> Iterator[object]:
    for dep in dependant.dependencies:
        yield dep.call
        yield from _calls(dep)


def _api_routes(app: FastAPI) -> Iterator[tuple[str, Dependant]]:
    """Every API route, including those mounted by ``include_router``.

    FastAPI keeps an included router as one opaque entry in ``app.routes``, so a plain scan for
    ``APIRoute`` would see none of them and the check would pass vacuously.
    """
    for r in app.routes:
        if isinstance(r, APIRoute):
            yield r.path, r.dependant
        elif hasattr(r, "effective_route_contexts"):
            for ctx in r.effective_route_contexts():
                if isinstance(ctx.original_route, APIRoute):
                    yield ctx.path, ctx.original_route.dependant


def anonymous_routes(app: FastAPI) -> list[str]:
    """API-11 (LLD 5.1): routes, other than the library's own, with no ``require_tenant``."""
    return [
        path
        for path, dependant in _api_routes(app)
        if path not in PLATFORM_ROUTES and require_tenant not in set(_calls(dependant))
    ]


def create_app(
    settings: Settings,
    runner: TxRunner,
    status_repo: StatusRepo,
    reindex: Reindex,
    lifespan: Any = None,
) -> FastAPI:
    """Build the app over a tenant-binding runner (the service role's pool, LLD 3.3).

    ``lifespan`` is for the process entrypoint (``serve.py``), which opens the pool the runner uses.
    """
    app = create_platform_app(settings.app_name, settings, lifespan=lifespan)
    app.state.runner, app.state.status_repo, app.state.reindex = runner, status_repo, reindex
    register_error_handlers(app)
    app.include_router(internal.router)
    if open_routes := anonymous_routes(app):
        raise ConfigError(
            "routes without an authentication dependency (LLD 5.1): " + ", ".join(open_routes)
        )
    return app
