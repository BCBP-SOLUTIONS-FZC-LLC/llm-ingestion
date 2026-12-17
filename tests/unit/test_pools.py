"""LLD 17.1: the pool tuning comes from pgcommon's environment reader; a bad value is warned once."""

from __future__ import annotations

import pytest
from structlog.testing import capture_logs

from ingestion.infrastructure import pools
from ingestion.infrastructure.config import Settings

SETTINGS = Settings(_env_file=None, environment="test")  # type: ignore[call-arg]


def test_a_bad_tuning_value_is_warned_once_and_replaced_by_a_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PG_STATEMENT_TIMEOUT", "not-a-duration")
    pools._warned.clear()  # noqa: SLF001
    with capture_logs() as logs:
        first = pools.pool_config("postgresql://u:p@h/d", "a", SETTINGS)
        pools.pool_config("postgresql://u:p@h/d", "b", SETTINGS)
    warned = [e for e in logs if e["event"] == "pgcommon_config_warning"]
    assert [e["key"] for e in warned] == ["PG_STATEMENT_TIMEOUT"], "once, not once per pool"
    assert first.dsn == "postgresql://u:p@h/d" and first.pool_name == "a"  # ours, not the env's


def test_the_dsn_variables_the_library_also_reads_are_not_warned_about(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PG_PORT", "not-a-port")
    pools._warned.clear()  # noqa: SLF001
    with capture_logs() as logs:
        pools.pool_config("postgresql://u:p@h/d", "a", SETTINGS)
    assert not [e for e in logs if e["event"] == "pgcommon_config_warning"]
