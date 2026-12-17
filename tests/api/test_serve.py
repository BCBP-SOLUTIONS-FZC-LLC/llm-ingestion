"""LLD 17.1: the API process refuses to start on a bad setting, and serves the platform's probes."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.presentation.serve import PoolRunner, build_app

SETTINGS = Settings(_env_file=None, environment="test", enable_metrics=False)  # type: ignore[call-arg]


def test_it_refuses_to_start_unless_pg_bouncer_mode_is_exactly_true() -> None:
    bad = Settings(_env_file=None, environment="test", pg_bouncer_mode="false")  # type: ignore[call-arg]
    with pytest.raises(ConfigError, match="PG_BOUNCER_MODE"):
        build_app(bad)


def test_outside_a_local_environment_a_missing_address_stops_the_settings() -> None:
    with pytest.raises(ValueError, match="DATABASE_URL"):
        Settings(_env_file=None, environment="prod")  # type: ignore[call-arg]


def test_it_will_not_serve_without_a_database_address() -> None:
    with pytest.raises(ConfigError, match="DATABASE_URL"), TestClient(build_app(SETTINGS)):
        pass


def test_the_key_service_probe_accepts_a_standby_node() -> None:
    from ingestion.infrastructure.probes import KEY_SERVICE_HEALTH

    assert "standbyok=true" in KEY_SERVICE_HEALTH and "perfstandbyok=true" in KEY_SERVICE_HEALTH


def test_the_probe_routes_answer_and_ready_is_ours_not_the_librarys() -> None:
    app = build_app(Settings(_env_file=None, environment="test", enable_metrics=True))  # type: ignore[call-arg]
    c = TestClient(app)  # no ``with``: the lifespan has not run, so the pool is not open
    assert c.get("/health").status_code == 200
    assert c.get("/live").status_code == 200
    assert c.get("/metrics").status_code == 200
    r = c.get("/ready")
    assert r.status_code == 503, "the library's own /ready has no checks and would say 200"
    assert r.json() == {"status": "not_ready"}


async def test_the_runner_refuses_before_the_pool_is_open() -> None:
    import uuid

    with pytest.raises(RuntimeError, match="not open"):
        await PoolRunner().run(uuid.uuid4(), lambda tx: tx)  # type: ignore[arg-type,return-value]
