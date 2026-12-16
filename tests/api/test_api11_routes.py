"""A0.1 (CI, LLD 5.1, API-11): every route declares its authentication; a route without one stops
the app at start. R&G's ``anonymous_routes`` is the pattern."""

from __future__ import annotations

import pytest
from fastapi import APIRouter

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.presentation import main
from ingestion.presentation.api import internal

SETTINGS = Settings(_env_file=None, environment="test", enable_metrics=False)  # type: ignore[call-arg]


def test_the_built_app_has_no_anonymous_route_and_the_scan_is_not_vacuous() -> None:
    app = main.create_app(SETTINGS, None, None, None)  # type: ignore[arg-type]
    paths = [p for p, _ in main._api_routes(app)]  # noqa: SLF001
    assert len(paths) >= 8, paths  # five of ours plus the library's own
    assert main.anonymous_routes(app) == []


def test_a_route_without_require_tenant_is_found_and_refused_at_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bad = APIRouter()

    @bad.get("/api/v1/internal/open")
    async def open_route() -> dict[str, str]:
        return {}

    for r in internal.router.routes:
        bad.routes.append(r)
    monkeypatch.setattr(internal, "router", bad)
    with pytest.raises(ConfigError, match="/api/v1/internal/open"):
        main.create_app(SETTINGS, None, None, None)  # type: ignore[arg-type]
