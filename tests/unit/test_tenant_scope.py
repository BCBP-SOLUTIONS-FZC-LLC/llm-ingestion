"""The tenant-level scope (R&G D1, D6): the sentinel goes to R&G, Qdrant and chunk rows only."""

from uuid import uuid4

from ingestion.corpusscope.model import TENANT_WIDE, TYPE_TENANT, TYPE_TENDER
from ingestion.domain.collections import TENANT_WIDE_ID, CollectionRef
from ingestion.domain.lifecycle import State
from ingestion.domain.versions import VersionRow
from ingestion.infrastructure.qdrant.adapter import scope_of


def _ref(tender: object) -> CollectionRef:
    return CollectionRef(uuid4(), tender, uuid4(), "t_x", "tenant_x", 1)  # type: ignore[arg-type]


def test_the_domain_sentinel_is_the_vendored_one() -> None:
    assert TENANT_WIDE_ID == TENANT_WIDE


def test_a_tenant_scope_has_no_document_tender_and_a_tender_scope_keeps_its_own() -> None:
    tender = uuid4()
    assert _ref(TENANT_WIDE_ID).document_tender_id is None
    assert _ref(tender).document_tender_id == tender


def test_the_token_of_a_tenant_scope_is_a_tenant_type_and_a_tender_scope_a_tender_type() -> None:
    assert scope_of(_ref(TENANT_WIDE_ID))[1].type == TYPE_TENANT
    assert scope_of(_ref(uuid4()))[1].type == TYPE_TENDER


def test_a_tenant_level_version_row_scopes_to_the_sentinel_and_keeps_a_null_tender() -> None:
    row = VersionRow(
        uuid4(), uuid4(), None, uuid4(), 1, State.INDEXED, uuid4(), "t_x", "tenant_x", 1, 1
    )
    assert row.tender_id is None and row.ref().tender_id == TENANT_WIDE_ID


def test_a_version_without_a_placement_has_no_scope_yet() -> None:
    import uuid

    import pytest

    from ingestion.domain.lifecycle import State
    from ingestion.domain.versions import VersionRow

    row = VersionRow(
        uuid.uuid4(), uuid.uuid4(), None, uuid.uuid4(), 1, State.RECEIVED, None, None, None, None, 1
    )
    with pytest.raises(ValueError, match="no placement yet"):
        row.ref()
