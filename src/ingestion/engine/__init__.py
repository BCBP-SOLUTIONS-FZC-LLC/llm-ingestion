"""The versioned engine API the workers import. No temporalio (LLD 9.2, WD-4).

``ENGINE_API_VERSION`` moves with the shape: ``tests/unit/test_engine_contract.py`` compares the
public functions and models with ``api_snapshot.json`` and fails when they differ without a bump.
Regenerate with ``make engine-snapshot`` after bumping the version.
"""

from __future__ import annotations

from ingestion.engine.context import EngineContext
from ingestion.engine.control import (
    admit_version,
    quarantine_version,
    record_hold,
    release_hold,
    resolve_collection,
    version_state,
)
from ingestion.engine.errors import Cancelled, Gone, Hold, Quarantine
from ingestion.engine.models import (
    Admitted,
    CollectionPlacement,
    HoldRecorded,
    HoldReleased,
    Quarantined,
    VersionState,
)

ENGINE_API_VERSION = "0.2.0"

__all__ = [
    "ENGINE_API_VERSION",
    "Admitted",
    "Cancelled",
    "CollectionPlacement",
    "EngineContext",
    "Gone",
    "Hold",
    "HoldRecorded",
    "HoldReleased",
    "Quarantine",
    "Quarantined",
    "VersionState",
    "admit_version",
    "quarantine_version",
    "record_hold",
    "release_hold",
    "resolve_collection",
    "version_state",
]
