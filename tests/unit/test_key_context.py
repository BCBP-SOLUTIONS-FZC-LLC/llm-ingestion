"""What the key binding of a source object reads from the event (LLD 7.1.4 check 6)."""

from uuid import uuid4

import pytest

from ingestion.domain.key_context import (
    KEY_ROW_ID_CAUSE,
    TABLE,
    KeyContextError,
    key_row_id,
    key_version_of,
)
from tests import support_tender_object as t


def test_the_row_id_is_the_last_segment_and_must_be_a_canonical_uuid() -> None:
    row = uuid4()
    assert key_row_id(f"tenants/{uuid4()}/documents/{row}") == row
    assert key_row_id(t.object_key(t.A)) == t.A.row_id == key_row_id(t.object_key(t.A, uuid4()))
    for bad in ("tenants/x/documents/not-a-uuid", f"tenants/x/documents/{str(row).upper()}",
                f"tenants/x/documents/{row.hex}", "tenants/x/documents/"):  # fmt: skip
        with pytest.raises(KeyContextError, match=KEY_ROW_ID_CAUSE):
            key_row_id(bad)


def test_the_key_row_id_cause_is_in_the_reasons_registry() -> None:
    from ingestion.domain.reasons import QuarantineReason, classify

    c = classify(QuarantineReason.INPUT_CONTRACT_VIOLATION, "intake", KEY_ROW_ID_CAUSE)
    assert c.cause == KEY_ROW_ID_CAUSE and c.reason is QuarantineReason.INPUT_CONTRACT_VIOLATION


def test_the_key_version_is_read_from_the_wrapped_key() -> None:
    assert [key_version_of(w) for w in (t.A.wrapped_key, "vault:v12:xx")] == [1, 12]
    for bad in ("", "vault:v0:x", "vault:vx:y", "vault:v1", "plain"):
        assert key_version_of(bad) is None


def test_the_table_of_the_binding_is_the_one_tender_and_platform_name() -> None:
    assert TABLE == "document_version"
