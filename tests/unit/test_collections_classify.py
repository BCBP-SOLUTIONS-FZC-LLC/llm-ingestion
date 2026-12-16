"""A2.1: every row of the C-I1 answer table (LLD 7.2) classifies as written."""

from __future__ import annotations

import uuid

import pytest

from ingestion.domain.collections import (
    Hold,
    HoldReason,
    Placed,
    Quarantine,
    QuarantineReason,
    classify_resolve,
)

CV = QuarantineReason.COLLECTION_CONTRACT_VIOLATION


def _body(**over: object) -> dict[str, object]:
    base = {
        "collection_id": str(uuid.uuid4()), "physical_collection": "pc", "shard_key": "sk",
        "knowledge_level": "TENDER", "status": "active", "active_index_generation": 1,
        "embedding_profile": None, "embedding_dimension": None, "record_version": 1,
    }  # fmt: skip
    return base | over


def _err(code: str) -> dict[str, str]:
    return {"errorCode": code}


@pytest.mark.parametrize(("status", "created"), [(200, False), (201, True)])
@pytest.mark.parametrize("pstatus", ["active", "provisioning"])
def test_success_stores_the_placement(status: int, created: bool, pstatus: str) -> None:
    out = classify_resolve(status, _body(status=pstatus))
    assert isinstance(out, Placed) and out.placement.created is created


@pytest.mark.parametrize("pstatus", ["frozen", "purging", "superseded", "migration_failed", ""])
def test_any_other_status_in_a_success_body_is_a_defect_of_rg(pstatus: str) -> None:
    assert classify_resolve(200, _body(status=pstatus)) == Quarantine(CV, "unexpected_status", True)


@pytest.mark.parametrize("body", [None, {}, [], "x", _body(collection_id="not-a-uuid")])
def test_a_malformed_success_body_is_a_contract_violation(body: object) -> None:
    assert classify_resolve(200, body) == Quarantine(CV, "malformed_placement", True)


def test_frozen_holds_and_purging_stops() -> None:
    assert classify_resolve(409, _err("COLLECTION_FROZEN")) == Hold(HoldReason.COLLECTION_FROZEN)
    assert classify_resolve(410, _err("COLLECTION_PURGING")) == Quarantine(
        QuarantineReason.COLLECTION_PURGING, None, alert=False
    )


@pytest.mark.parametrize(
    ("code", "cause"),
    [
        ("COLLECTION_SLOT_UNAVAILABLE", "collection_slot_unavailable"),
        ("COLLECTION_NOT_PROVISIONED", "collection_not_provisioned"),
        ("SOMETHING_NEW", "unknown_409_code"),
        ("lower_case", "unknown_409_code"),
        (None, "unknown_409_code"),
    ],
)
def test_other_409_codes_quarantine(code: str | None, cause: str) -> None:
    body = _err(code) if code else {}
    assert classify_resolve(409, body) == Quarantine(CV, cause, alert=True)


def test_scope_store_unavailable_is_its_own_hold() -> None:
    assert classify_resolve(503, _err("SCOPE_STORE_UNAVAILABLE")) == Hold(
        HoldReason.SCOPE_STORE_UNAVAILABLE
    )


@pytest.mark.parametrize("status", [None, 429, 500, 502, 503, 504])
def test_systemic_failures_hold(status: int | None) -> None:
    assert classify_resolve(status, None) == Hold(HoldReason.RG_UNAVAILABLE)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_other_4xx_quarantine_with_an_alert(status: int) -> None:
    assert classify_resolve(status, _err("X")) == Quarantine(CV, "http_4xx", True)


def test_an_unknown_non_error_status_quarantines() -> None:
    assert classify_resolve(302, None) == Quarantine(CV, "unknown_status", True)


def test_activate_answers() -> None:
    from ingestion.domain.collections import (
        Activated,
        Hold,
        NotApplicable,
        Reread,
        Retry,
        classify_activate,
    )

    ok = {"active_index_generation": 1, "previous": None, "record_version": 4}
    assert classify_activate(200, ok) == Activated(1, None, 4)
    assert isinstance(classify_activate(409, _err("OPTIMISTIC_LOCK_CONFLICT")), Reread)
    assert isinstance(classify_activate(409, _err("MIGRATION_INCOMPLETE")), NotApplicable)
    for st in (None, 404, 429, 500, 503):
        assert isinstance(classify_activate(st, None), Retry)
    for st, b in ((409, _err("GENERATION_NOT_VERIFIED")), (409, _err("EMBEDDING_PROFILE_MISMATCH")),
                  (422, None), (200, {"x": 1})):  # fmt: skip
        assert isinstance(classify_activate(st, b), Hold)


@pytest.mark.parametrize("pstatus", ["active", "provisioning", "frozen", "purging", "superseded"])
def test_a_placement_is_found_in_every_status(pstatus: str) -> None:
    from ingestion.domain.collections import PlacementFound, classify_placement

    out = classify_placement(200, _body(status=pstatus))
    assert isinstance(out, PlacementFound) and out.placement.status == pstatus


def test_placement_failures() -> None:
    from ingestion.domain.collections import PlacementGone, classify_placement

    assert isinstance(classify_placement(404, _err("NOT_FOUND")), PlacementGone)
    for st in (None, 429, 500, 503):
        assert classify_placement(st, None) == Hold(HoldReason.RG_UNAVAILABLE)
    for st, b in ((200, {"x": 1}), (400, None), (401, None)):
        assert classify_placement(st, b) == Hold(HoldReason.UNCLASSIFIED)
