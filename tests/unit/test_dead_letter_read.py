"""J3 reads the event type of a dead letter before anything else (LLD 13.4)."""

from __future__ import annotations

import json
import uuid

import pytest

from ingestion.engine.sweeps import _read_dead_letter

TENANT = uuid.uuid4()


def body(type_: str, data: object, tenant: object = TENANT) -> str:
    return json.dumps({"type": type_, "tenant_id": str(tenant), "data": data})


@pytest.mark.parametrize("type_", ["TenderPurged", "TenderRestricted", "TenantMembershipsPurged"])
def test_an_event_without_a_version_id_keeps_its_type_so_an_erase_event_is_paged(
    type_: str,
) -> None:
    assert _read_dead_letter(body(type_, {"tender_id": str(uuid.uuid4())})) == (type_, TENANT, None)


def test_a_handover_keeps_its_version_id() -> None:
    v = uuid.uuid4()
    got = _read_dead_letter(body("TenderDocumentVersionReceived", {"document_version_id": str(v)}))
    assert got == ("TenderDocumentVersionReceived", TENANT, v)


def test_a_malformed_version_id_keeps_the_type_and_has_no_version() -> None:
    got = _read_dead_letter(body("TenderDocumentPurged", {"document_version_id": "not-an-id"}))
    assert got == ("TenderDocumentPurged", TENANT, None)


def test_a_payload_tenant_that_is_not_the_envelopes_is_left_alone_but_keeps_its_type() -> None:
    got = _read_dead_letter(body("TenderDocumentPurged", {"tenant_id": str(uuid.uuid4())}))
    assert got == ("TenderDocumentPurged", None, None)


@pytest.mark.parametrize("raw", ["", "not json", "[]", json.dumps({"type": "X"})])
def test_an_unreadable_body_has_no_type_and_no_tenant(raw: str) -> None:
    assert _read_dead_letter(raw) == ("", None, None)
