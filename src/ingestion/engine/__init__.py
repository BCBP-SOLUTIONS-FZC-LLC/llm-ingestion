"""The versioned engine API the workers import. No temporalio (LLD 9.2, WD-4).

``ENGINE_API_VERSION`` moves with the shape: ``tests/unit/test_engine_contract.py`` compares the
public functions and models with ``api_snapshot.json`` and fails when they differ without a bump.
Regenerate with ``make engine-snapshot`` after bumping the version.
"""

from __future__ import annotations

from ingestion.engine.context import EngineContext
from ingestion.engine.control import (
    admit_version,
    prepare_reindex,
    quarantine_version,
    record_hold,
    release_hold,
    resolve_collection,
    supersede_after_cancel,
    version_state,
)
from ingestion.engine.erase import (
    delete_points,
    delete_rows,
    erase_should_proceed,
    fence_and_hide,
    ledger_and_publish,
    list_open_work,
    read_placement,
    verify,
)
from ingestion.engine.errors import Cancelled, Gone, Hold, Interrupted, Quarantine
from ingestion.engine.models import (
    Admitted,
    CollectionPlacement,
    Deleted,
    EraseDecision,
    Fenced,
    HoldRecorded,
    HoldReleased,
    OpenWork,
    PlacementRead,
    Published,
    Quarantined,
    ReindexPlan,
    Superseded,
    Verified,
    VersionState,
)

ENGINE_API_VERSION = "0.3.0"

__all__ = [
    "ENGINE_API_VERSION",
    "Admitted",
    "Cancelled",
    "CollectionPlacement",
    "Deleted",
    "EngineContext",
    "EraseDecision",
    "Fenced",
    "Gone",
    "Hold",
    "HoldRecorded",
    "HoldReleased",
    "Interrupted",
    "OpenWork",
    "PlacementRead",
    "Published",
    "Quarantine",
    "Quarantined",
    "ReindexPlan",
    "Superseded",
    "Verified",
    "VersionState",
    "admit_version",
    "delete_points",
    "delete_rows",
    "erase_should_proceed",
    "fence_and_hide",
    "ledger_and_publish",
    "list_open_work",
    "read_placement",
    "prepare_reindex",
    "quarantine_version",
    "record_hold",
    "release_hold",
    "resolve_collection",
    "supersede_after_cancel",
    "verify",
    "version_state",
]
