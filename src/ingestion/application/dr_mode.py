"""Restore mode (``DR_MODE``, ID-24, LLD 17.8).

A restored database can be older than Qdrant and Temporal, so sweeps J1, J2, J3 and J6 and every
erase start are destructive or duplicating and stop; only the ledger replay (J8) runs. A purge
event still writes its tombstone and ledger intent, so the replay finds it: only the workflow
start waits.
"""

from __future__ import annotations

DISABLED_SWEEPS = frozenset({"J1", "J2", "J3", "J6"})
RUNS_IN_DR = frozenset({"J8"})


class DrModeOn(RuntimeError):
    """A job that must not run while ``DR_MODE`` is on was asked to."""


def sweep_allowed(name: str, dr_mode: bool) -> bool:
    """Whether sweep ``name`` (``J1`` to ``J8``) may run now."""
    return not dr_mode or name in RUNS_IN_DR or name not in DISABLED_SWEEPS


def require_sweep_allowed(name: str, dr_mode: bool) -> None:
    """Raise ``DrModeOn`` when the sweep is disabled, so the Job exits loudly, not quietly."""
    if not sweep_allowed(name, dr_mode):
        raise DrModeOn(f"sweep {name} is disabled while DR_MODE is on (ID-24)")


def erase_start_allowed(dr_mode: bool) -> bool:
    """Every erase start is disabled while ``DR_MODE`` is on."""
    return not dr_mode
