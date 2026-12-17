"""A2.4: each intake check of LLD 7.1.4 that needs no bytes has a test, and the order is fixed."""

from __future__ import annotations

from uuid import UUID, uuid4

import pytest

from ingestion.domain import intake_checks as ic
from ingestion.domain.reasons import QuarantineReason as R

T = UUID("11111111-1111-4111-8111-111111111111")
KEY = f"tenants/{T}/documents/abc/v1"
GIB = 1024**3
GOOD_PLACEMENT = {
    "collection_id": "22222222-2222-4222-8222-222222222222", "physical_collection": "c",
    "shard_key": "s", "knowledge_level": "TENDER", "status": "active",
    "active_index_generation": 1, "record_version": 1,
}  # fmt: skip


def reason(c: ic.Check) -> tuple[str, str | None]:
    assert c.failure is not None
    return c.failure.reason.value, c.failure.cause


def test_a_key_under_the_tenants_own_prefix_passes() -> None:
    assert ic.check_object_key(T, KEY).ok


@pytest.mark.parametrize(
    "key",
    [
        f"tenants/{uuid4()}/documents/abc",  # another tenant's prefix
        f"tenants/{T}x/documents/abc",  # the prefix must end at the slash (tenantA/ vs tenantAB/)
        f"tenants/{T}",  # no slash after the tenant
        f"tenants/{T}/../{uuid4()}/doc",  # traversal
        f"tenants/{T}/./doc",
        f"tenants/{T}//doc",  # empty segment
        f"tenants/{T}/doc/",  # trailing empty segment
        f"tenants/{T}/%2e%2e/{uuid4()}/doc",  # encoded dots
        f"tenants/{T}/%2E%2E/doc",
        f"tenants/{T}/a%2fb",  # encoded slash
        f"tenants/{T}/a%5cb",
        f"tenants/{T}/a%00b",
        f"tenants/{T}/a\\b",  # backslash
        f"tenants/{T}/a\x00b",
        f"tenants/{T}/a%41",  # any other escape is not canonical
        f"/tenants/{T}/doc",
        f"TENANTS/{T}/doc",
        "",
    ],
)
def test_a_key_outside_the_tenants_prefix_or_not_canonical_is_refused(key: str) -> None:
    assert reason(ic.check_object_key(T, key)) == ("input_contract_violation", "tenant_mismatch")


def test_size_zero_passes_negative_is_a_contract_violation_over_the_limit_is_size_exceeded() -> (
    None
):
    assert ic.check_size(0, GIB).ok and ic.check_size(1, GIB).ok and ic.check_size(GIB, GIB).ok
    assert reason(ic.check_size(-5, GIB)) == ("input_contract_violation", "size_mismatch")
    assert reason(ic.check_size(GIB + 1, GIB)) == ("size_exceeded", "over_limit")


def test_the_head_length_is_size_plus_sixteen_bytes_per_sealed_part() -> None:
    p = ic.PART_BYTES
    assert (
        ic.sealed_length(0) == 16 and ic.check_head_length(0, 16).ok
    )  # Tender B2: empty = one tag
    assert reason(ic.check_head_length(0, 0)) == ("input_contract_violation", "size_mismatch")
    assert ic.sealed_length(1) == 17
    assert ic.sealed_length(p) == p + 16 and ic.sealed_length(p + 1) == p + 1 + 32
    assert ic.sealed_length(2 * p) == 2 * p + 32 and p + 16 == 8_388_624  # the LLD's sealed part
    assert ic.check_head_length(p + 1, p + 1 + 32).ok
    for wrong in (p + 1 + 16, p + 1, p + 1 + 33):
        assert reason(ic.check_head_length(p + 1, wrong)) == (
            "input_contract_violation", "size_mismatch"
        )  # fmt: skip


@pytest.mark.parametrize("mt", sorted(ic.LANES))
def test_every_allowlisted_format_passes_with_its_lane(mt: str) -> None:
    assert ic.check_format(mt).ok and ic.LANES[mt] in "ABC"


def test_the_lanes_are_those_of_the_lld() -> None:
    by_lane = {lane: {m for m, ln in ic.LANES.items() if ln == lane} for lane in "ABC"}
    assert len(by_lane["A"]) == 5 and len(by_lane["B"]) == 3 and len(by_lane["C"]) == 2


@pytest.mark.parametrize("mt", sorted(ic.LEGACY))
def test_legacy_office_formats_ask_for_a_modern_format(mt: str) -> None:
    assert reason(ic.check_format(mt)) == ("unsupported_format", "legacy_format")


@pytest.mark.parametrize(
    "mt",
    ["message/rfc822", "application/octet-stream", "image/vnd.dwg", "audio/mpeg", "", "TEXT/PLAIN"],
)
def test_everything_else_has_no_lane(mt: str) -> None:
    assert reason(ic.check_format(mt)) == ("unsupported_format", "no_lane")


def test_role_must_be_in_the_taxonomy_and_unknown_is_always_accepted() -> None:
    tax = {"specification", "boq"}
    assert ic.check_role("boq", tax).ok and ic.check_role("unknown", tax).ok
    assert ic.check_role("unknown", set()).ok
    assert reason(ic.check_role("drawing", tax)) == ("out_of_taxonomy", None)


def test_the_first_failure_wins_in_the_order_1_3_4_5() -> None:
    base = dict(
        tenant_id=T, object_key=KEY, size_bytes=10, size_limit_bytes=GIB,
        media_type="application/pdf", role="boq", taxonomy={"boq"},
    )  # fmt: skip
    assert ic.run(**base).ok  # type: ignore[arg-type]
    bad = dict(base, object_key="x", size_bytes=0, media_type="x", role="x")
    assert reason(ic.run(**bad))[1] == "tenant_mismatch"  # type: ignore[arg-type]
    bad = dict(base, size_bytes=-1, media_type="x", role="x")
    assert reason(ic.run(**bad))[1] == "size_mismatch"  # type: ignore[arg-type]
    assert reason(ic.run(**dict(base, size_bytes=0, media_type="x", role="x")))[1] == "no_lane"  # type: ignore[arg-type]
    bad = dict(base, media_type="x", role="x")
    assert reason(ic.run(**bad))[1] == "no_lane"  # type: ignore[arg-type]
    bad = dict(base, role="x")
    assert reason(ic.run(**bad))[0] == R.OUT_OF_TAXONOMY.value  # type: ignore[arg-type]


def test_every_cause_used_here_is_in_the_registry_so_none_becomes_unclassified() -> None:
    for c in (
        ic.check_object_key(T, "x"), ic.check_size(-1, 1), ic.check_size(2, 1),
        ic.check_format("x"), ic.check_format("application/msword"), ic.check_role("z", set()),
    ):  # fmt: skip
        assert c.failure is not None and c.failure.cause != "unclassified"
        assert c.failure.reason is not R.STAGE_FAILURE


def test_every_quarantine_c_i1_can_raise_survives_the_registry_unchanged() -> None:
    """`resolve_collection` raises these; `quarantine_version` classifies them again. A reason or
    cause the registry does not know would silently become `stage_failure` (it did once)."""
    from ingestion.domain.collections import Quarantine, classify_resolve

    seen: list[Quarantine] = []
    for status, body in [
        (410, None), (400, None), (401, None), (404, None), (418, None), (302, None),
        (409, {"errorCode": "COLLECTION_SLOT_UNAVAILABLE"}),
        (409, {"errorCode": "COLLECTION_NOT_PROVISIONED"}),
        (409, {"errorCode": "SOMETHING_NEW"}),
        (200, {"unexpected": "shape"}),
        (200, {**GOOD_PLACEMENT, "status": "frozen"}),  # R&G sent a status an upload must not see
    ]:  # fmt: skip
        out = classify_resolve(status, body)
        if isinstance(out, Quarantine):
            seen.append(out)
    assert {q.cause for q in seen} >= {
        None, "http_4xx", "collection_slot_unavailable", "collection_not_provisioned",
        "unknown_409_code", "malformed_placement", "unexpected_status",
    }  # fmt: skip
    from ingestion.domain.reasons import classify

    for q in seen:
        c = classify(q.reason.value, "intake", q.cause)
        assert (c.reason, c.cause) == (q.reason, q.cause), q
