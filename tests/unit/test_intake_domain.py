"""A1.2 (validation) and the decision table of LLD 7.1.3, with a hostile case for each rule."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from ingestion.domain.intake import (
    Action,
    Existing,
    Facts,
    SchemaViolation,
    VersionReceived,
    decide,
    parse_version_received,
)

T = uuid.uuid4()
HI = uuid.uuid4()


def payload(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "tenant_id": str(T), "tender_id": str(uuid.uuid4()), "document_id": str(uuid.uuid4()),
        "document_version_id": str(uuid.uuid4()), "version_number": 1,
        "object_key": f"tenants/{T}/a/b", "object_version_id": "ov1", "wrapped_data_key": "d3Jh",
        "data_key_version": 1, "media_type": "application/pdf", "extension": "pdf",
        "size_bytes": 10, "sha256": "a" * 64, "claimed_role": "specification",
        "role_confidence": 0.8, "role_set_by_person": False, "role_version": 1,
        "tender_restricted": False, "is_replacement": False,
    }  # fmt: skip
    base.update(over)
    return {k: v for k, v in base.items() if v is not ...}


def msg(**over: Any) -> VersionReceived:
    return parse_version_received(payload(**over), T)


def test_a_valid_handover_parses_and_a_tenant_level_one_has_no_tender() -> None:
    m = msg()
    assert m.tenant_id == T and m.claimed_role == "specification" and m.tender_id is not None
    assert msg(tender_id=...).tender_id is None, "a tenant-level version is valid"
    assert msg(claimed_role=...).claimed_role is None, "absent role is decided later, not malformed"
    assert msg(data_key_version="3").data_key_version == 3


@pytest.mark.parametrize(
    "bad",
    [
        {"tenant_id": str(uuid.uuid4())},  # another tenant than the envelope's
        {"tenant_id": ...}, {"document_id": ...}, {"document_version_id": ...},
        {"document_version_id": "not-a-uuid"},
        {"document_version_id": str(uuid.uuid4()).upper()},  # not canonical lower case
        {"version_number": 0}, {"version_number": "1"}, {"version_number": True},
        {"size_bytes": -1}, {"size_bytes": 1.5},
        {"sha256": "A" * 64}, {"sha256": "a" * 63}, {"sha256": ...},
        {"object_key": ""}, {"object_key": ...}, {"object_key": "a\x00b"},
        {"object_version_id": ...}, {"wrapped_data_key": ...},
        {"data_key_version": -1}, {"data_key_version": "x"}, {"data_key_version": ...},
        {"media_type": ...}, {"is_replacement": ...}, {"is_replacement": "yes"},
        {"role_confidence": 2}, {"role_confidence": "high"},
        {"claimed_role": ""}, {"claimed_role": 5},
        {"duplicate_of_version_id": "x"},
    ],
)  # fmt: skip
def test_malformed_handovers_are_refused(bad: dict[str, Any]) -> None:
    with pytest.raises(SchemaViolation):
        parse_version_received(payload(**bad), T)


@pytest.mark.parametrize("not_an_object", [None, [], "x", 5])
def test_a_payload_that_is_not_an_object_is_refused(not_an_object: Any) -> None:
    with pytest.raises(SchemaViolation):
        parse_version_received(not_an_object, T)


def facts(**over: Any) -> Facts:
    base: dict[str, Any] = {
        "tenant_status": "active", "tombstone": None, "existing": None,
        "live_key_conflict": False, "higher_indexed": None,
    }  # fmt: skip
    base.update(over)
    return Facts(**base)


def test_the_table_decides_in_order_and_the_first_match_wins() -> None:
    m = msg()
    assert decide(m, facts()) is Action.RECEIVE
    assert decide(m, facts(tenant_status=None)) is Action.RECEIVE  # a first event registers it
    for st in ("purging", "purged"):
        assert decide(m, facts(tenant_status=st)) is Action.IGNORE_TENANT_ENDING
    assert decide(m, facts(tombstone="purged")) is Action.IGNORE_PURGED
    assert decide(m, facts(tombstone="deleted")) is Action.RECEIVE, "deleted does not stop it"
    # check 1 beats 2, 3, 4, 5, 6
    every = facts(
        tenant_status="purging", tombstone="purged", live_key_conflict=True, higher_indexed=HI
    )
    assert decide(msg(claimed_role=...), every) is Action.IGNORE_TENANT_ENDING
    assert decide(msg(claimed_role=...), facts(tombstone="purged")) is Action.IGNORE_PURGED


def test_a_redelivery_is_decided_by_bytes_then_state() -> None:
    m = msg()
    same = {"sha256": m.sha256, "object_version_id": m.object_version_id}
    assert decide(m, facts(existing=Existing("received", **same))) is Action.RESTART_RECEIVED
    for st in ("parsing", "indexed", "quarantined", "superseded", "purged"):
        assert decide(m, facts(existing=Existing(st, **same))) is Action.DO_NOTHING
    other = Existing("received", sha256="b" * 64, object_version_id=m.object_version_id)
    assert decide(m, facts(existing=other)) is Action.CONTRACT_VIOLATION
    other = Existing("received", sha256=m.sha256, object_version_id="other")
    assert decide(m, facts(existing=other)) is Action.CONTRACT_VIOLATION


def test_role_absent_then_key_conflict_then_supersede() -> None:
    assert decide(msg(claimed_role=...), facts()) is Action.QUARANTINE_ROLE_ABSENT
    assert decide(msg(), facts(live_key_conflict=True)) is Action.QUARANTINE_KEY_CONFLICT
    assert decide(msg(), facts(higher_indexed=HI)) is Action.SUPERSEDE
    both = facts(live_key_conflict=True, higher_indexed=HI)
    assert decide(msg(), both) is Action.QUARANTINE_KEY_CONFLICT, "5 comes before 6"
    assert decide(msg(claimed_role=...), both) is Action.QUARANTINE_ROLE_ABSENT, "4 before 5"
