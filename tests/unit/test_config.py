"""A0.3: the settings loader refuses to start with a key missing, outside local, dev and test."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from ingestion.infrastructure.config import (
    REQUIRED_OUTSIDE_LOCAL,
    ConfigError,
    Settings,
    assert_isolation_config,
)

FULL = {k.upper(): f"value-{k}" for k in REQUIRED_OUTSIDE_LOCAL}


def _settings(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> Settings:
    for k in [*FULL, "APP_ENV", "ENVIRONMENT", "PG_BOUNCER_MODE", "WORKER_ROLE"]:
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return Settings(_env_file=None)  # type: ignore[call-arg]


@pytest.mark.parametrize("env", ["staging", "prod", "production", "anything-else", ""])
def test_every_missing_key_is_named_outside_local(
    monkeypatch: pytest.MonkeyPatch, env: str
) -> None:
    with pytest.raises(ValidationError) as exc:
        _settings(monkeypatch, {"APP_ENV": env} if env else {})
    for key in FULL:
        assert key in str(exc.value)


@pytest.mark.parametrize("missing", sorted(FULL))
def test_one_missing_key_stops_the_start(monkeypatch: pytest.MonkeyPatch, missing: str) -> None:
    env = {k: v for k, v in FULL.items() if k != missing} | {"APP_ENV": "prod"}
    with pytest.raises(ValidationError) as exc:
        _settings(monkeypatch, env)
    assert missing in str(exc.value)


def test_a_full_deployed_environment_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    s = _settings(monkeypatch, FULL | {"APP_ENV": "prod"})
    assert s.database_url == "value-database_url"


@pytest.mark.parametrize("env", ["local", "dev", "test"])
def test_local_environments_may_leave_addresses_unset(
    monkeypatch: pytest.MonkeyPatch, env: str
) -> None:
    assert _settings(monkeypatch, {"APP_ENV": env}).database_url is None


def test_the_pool_mode_must_be_exactly_true(monkeypatch: pytest.MonkeyPatch) -> None:
    assert_isolation_config(_settings(monkeypatch, {"APP_ENV": "test"}))
    for bad in ("True", "1", "false", "yes", ""):
        with pytest.raises(ConfigError):
            assert_isolation_config(
                _settings(monkeypatch, {"APP_ENV": "test", "PG_BOUNCER_MODE": bad})
            )


def test_the_parse_budget_must_be_below_the_workflow_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """A3.7, ID-39: 3 attempts of 7,200 s is 21,600 s, over the 14,400 s bound; a budget covers all."""
    s = _settings(monkeypatch, {"APP_ENV": "test"})
    assert s.parse_attempts * s.parse_start_to_close_s > s.workflow_bound_s, "the problem is real"
    assert s.parse_schedule_to_close_s is None, "the number is the owner's; none is invented"
    ok = _settings(monkeypatch, {"APP_ENV": "test", "PARSE_SCHEDULE_TO_CLOSE_S": "14399"})
    assert ok.parse_schedule_to_close_s == 14_399
    for bad in ("14400", "21600"):
        with pytest.raises(ValidationError, match="below workflow_bound_s"):
            _settings(monkeypatch, {"APP_ENV": "test", "PARSE_SCHEDULE_TO_CLOSE_S": bad})


WORKER_NEEDS = {
    "ingest": set(FULL) - {"TENDER_QUEUE_URL", "IAM_PURGE_QUEUE_URL", "MIGRATION_DATABASE_URL"},
    "erase": set(FULL)
    - {"TENDER_QUEUE_URL", "IAM_PURGE_QUEUE_URL", "MIGRATION_DATABASE_URL", "OPENBAO_ADDR"},
}


@pytest.mark.parametrize("role", sorted(WORKER_NEEDS))
def test_a_worker_pod_starts_with_only_what_its_role_needs(
    monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    env = {k: v for k, v in FULL.items() if k in WORKER_NEEDS[role]}
    s = _settings(monkeypatch, env | {"APP_ENV": "prod", "WORKER_ROLE": role})
    assert s.worker_role == role


@pytest.mark.parametrize("role", sorted(WORKER_NEEDS))
def test_a_worker_missing_a_value_its_role_needs_still_stops(
    monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    for missing in sorted(WORKER_NEEDS[role]):
        env = {k: v for k, v in FULL.items() if k in WORKER_NEEDS[role] and k != missing}
        with pytest.raises(ValidationError, match=missing):
            _settings(monkeypatch, env | {"APP_ENV": "prod", "WORKER_ROLE": role})


def test_the_key_service_address_is_still_required_of_the_ingest_role(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = {k: v for k, v in FULL.items() if k != "OPENBAO_ADDR"}
    with pytest.raises(ValidationError, match="OPENBAO_ADDR"):
        _settings(monkeypatch, env | {"APP_ENV": "prod", "WORKER_ROLE": "ingest"})


def test_no_role_still_needs_every_address(monkeypatch: pytest.MonkeyPatch) -> None:
    env = {k: v for k, v in FULL.items() if k != "TENDER_QUEUE_URL"}
    with pytest.raises(ValidationError, match="TENDER_QUEUE_URL"):
        _settings(monkeypatch, env | {"APP_ENV": "prod"})


def test_an_unknown_worker_role_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError, match="worker_role"):
        _settings(monkeypatch, FULL | {"APP_ENV": "prod", "WORKER_ROLE": "promote"})


@pytest.mark.parametrize("name", ["S3_ENDPOINT_URL", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_SQS"])
@pytest.mark.parametrize("env", ["staging", "prod", ""])
def test_an_emulator_address_is_refused_outside_local(
    monkeypatch: pytest.MonkeyPatch, name: str, env: str
) -> None:
    """The SDK reads ``AWS_ENDPOINT_URL*`` by itself, so the check reads the environment too."""
    base = FULL | {name: "http://localhost:24566"} | ({"APP_ENV": env} if env else {})
    with pytest.raises(ValidationError, match=name):
        _settings(monkeypatch, base)


@pytest.mark.parametrize("env", ["local", "dev", "test"])
def test_an_emulator_address_is_allowed_in_a_local_run(
    monkeypatch: pytest.MonkeyPatch, env: str
) -> None:
    s = _settings(
        monkeypatch,
        {"APP_ENV": env, "S3_ENDPOINT_URL": "http://localhost:24566", "SOURCE_BUCKET": "src"},
    )
    assert (s.s3_endpoint_url, s.source_bucket) == ("http://localhost:24566", "src")


def test_the_new_addresses_do_not_stop_a_worker_or_the_api_from_starting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TEMPORAL_ADDRESS``, ``SOURCE_BUCKET`` and the topic are not required outside local: the
    workers build ``Settings`` too and need none of them; the process that uses one checks it."""
    s = _settings(monkeypatch, FULL | {"APP_ENV": "prod"})
    assert (s.temporal_address, s.source_bucket, s.document_events_topic_arn) == (None,) * 3
