"""Tender's key context and the unwrap outcomes (Tender B1; LLD 7.1.4 check 6)."""

import base64
from uuid import UUID, uuid4

import pytest

from ingestion.domain.key_context import (
    KEY_ROW_ID_CAUSE,
    KeyContextError,
    Unwrapped,
    UnwrapRefused,
    UnwrapUnavailable,
    classify_unwrap,
    key_row_id,
    key_version_of,
    unwrap_context,
)
from tests import support_tender_object as t


@pytest.mark.parametrize("o", [t.A, t.B, t.C])
def test_the_context_is_tenders_known_answer_for_a_tender_and_a_tenant_level_key(o: t.Obj) -> None:
    assert unwrap_context(t.TENANT, t.object_key(o)) == o.context_b64
    assert unwrap_context(t.TENANT, t.object_key(o, uuid4())) == o.context_b64  # tenant-level
    text = base64.b64decode(o.context_b64).decode()
    assert text == f"{t.TENANT}/document_version/{o.row_id}"


def test_the_row_id_is_the_last_segment_and_must_be_a_canonical_uuid() -> None:
    row = uuid4()
    assert key_row_id(f"tenants/{uuid4()}/documents/{row}") == row
    for bad in ("tenants/x/documents/not-a-uuid", f"tenants/x/documents/{str(row).upper()}",
                f"tenants/x/documents/{row.hex}", "tenants/x/documents/"):  # fmt: skip
        with pytest.raises(KeyContextError, match=KEY_ROW_ID_CAUSE):
            key_row_id(bad)


def _ok(key: bytes) -> dict[str, object]:
    return {"data": {"plaintext": base64.b64encode(key).decode()}}


def test_a_200_with_a_32_byte_key_is_the_key_and_anything_else_is_a_refusal() -> None:
    key = bytes(range(32))
    out = classify_unwrap(200, _ok(key))
    assert isinstance(out, Unwrapped) and out.data_key == key
    assert key.hex() not in repr(out) and base64.b64encode(key).decode() not in repr(out)
    for body in (_ok(b"short"), {"data": {}}, {"data": {"plaintext": "!!not base64!!"}}, None, {}):
        assert classify_unwrap(200, body) == UnwrapRefused(200)  # type: ignore[arg-type]


def test_refusals_quarantine_and_our_own_access_or_the_service_holds() -> None:
    assert classify_unwrap(400, None) == UnwrapRefused(400)  # wrong context, bad ciphertext
    assert classify_unwrap(404, None) == UnwrapRefused(404)
    assert classify_unwrap(403, None) == UnwrapUnavailable(
        "access_denied"
    )  # our policy, not the doc
    assert classify_unwrap(401, None) == UnwrapUnavailable("access_denied")
    for status in (429, 500, 502, 503, 504, 302):
        assert classify_unwrap(status, None) == UnwrapUnavailable(f"status_{status}")


def test_the_tenant_is_part_of_the_context() -> None:
    other = UUID(int=1)
    key = t.object_key(t.A)
    assert unwrap_context(other, key) != unwrap_context(t.TENANT, key)


def test_the_key_row_id_cause_is_in_the_reasons_registry() -> None:
    from ingestion.domain.reasons import QuarantineReason, classify

    c = classify(QuarantineReason.INPUT_CONTRACT_VIOLATION, "intake", KEY_ROW_ID_CAUSE)
    assert c.cause == KEY_ROW_ID_CAUSE and c.reason is QuarantineReason.INPUT_CONTRACT_VIOLATION


def test_the_key_version_is_read_from_the_wrapped_key_and_access_denied_is_not_retried() -> None:
    assert [key_version_of(w) for w in (t.A.wrapped_key, "vault:v12:xx")] == [1, 12]
    for bad in ("", "vault:v0:x", "vault:vx:y", "vault:v1", "plain"):
        assert key_version_of(bad) is None
    assert (
        UnwrapUnavailable("access_denied").retryable is False
    )  # Platform: park, long backoff, alert
    for cause in ("unreachable", "status_503", "status_429", "status_500"):
        assert UnwrapUnavailable(cause).retryable is True


def test_a_refused_credential_is_the_exempt_hold_and_an_outage_is_not() -> None:
    """ID-36: ``access_denied`` parks and alerts (never ``hold_timeout``); an outage is bounded."""
    from ingestion.domain.reasons import EXEMPT_FROM_LIVENESS, HoldReason

    denied = UnwrapUnavailable("access_denied")
    assert denied.hold_reason == HoldReason.KEY_ACCESS_DENIED.value
    assert HoldReason.KEY_ACCESS_DENIED in EXEMPT_FROM_LIVENESS
    for status in (500, 502, 503, 429):
        outcome = classify_unwrap(status, None)
        assert isinstance(outcome, UnwrapUnavailable)
        assert outcome.hold_reason == HoldReason.KEY_SERVICE_UNAVAILABLE.value
    assert HoldReason.KEY_SERVICE_UNAVAILABLE not in EXEMPT_FROM_LIVENESS
