"""A5.10: while ``DR_MODE`` is on, sweeps J1, J2, J3, J6 and every erase start stop; J8 runs (ID-24).
Not proven on a restore drill, and R&G's side during a restore is open (OQ-48)."""

from __future__ import annotations

import pytest

from ingestion.application.dr_mode import (
    DISABLED_SWEEPS,
    DrModeOn,
    erase_start_allowed,
    require_sweep_allowed,
    sweep_allowed,
)
from ingestion.infrastructure.config import Settings


@pytest.mark.parametrize("name", ["J1", "J2", "J3", "J6"])
def test_the_four_destructive_sweeps_stop_in_dr_mode_and_run_otherwise(name: str) -> None:
    assert not sweep_allowed(name, True) and sweep_allowed(name, False)
    with pytest.raises(DrModeOn, match=name):
        require_sweep_allowed(name, True)
    require_sweep_allowed(name, False)


def test_the_ledger_replay_runs_in_dr_mode_and_so_do_the_sweeps_the_lld_does_not_name() -> None:
    assert sweep_allowed("J8", True)
    for name in ("J4", "J5", "J7"):
        assert name not in DISABLED_SWEEPS and sweep_allowed(name, True), name


def test_every_erase_start_stops_in_dr_mode() -> None:
    assert erase_start_allowed(False) and not erase_start_allowed(True)


def test_dr_mode_is_off_by_default_and_read_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DR_MODE", raising=False)
    assert Settings(_env_file=None, environment="test").dr_mode is False  # type: ignore[call-arg]
    monkeypatch.setenv("DR_MODE", "true")
    assert Settings(_env_file=None, environment="test").dr_mode is True  # type: ignore[call-arg]
