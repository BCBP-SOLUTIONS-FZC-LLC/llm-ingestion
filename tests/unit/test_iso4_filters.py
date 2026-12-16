"""ISO-4 (first half): every filter our adapter sends carries all four mandatory terms."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from qdrant_client import models

from ingestion.corpusscope.errors import FilterError
from ingestion.corpusscope.filters import delete_filter, scroll_filter
from ingestion.domain.collections import CollectionRef
from ingestion.infrastructure.qdrant.adapter import scope_of

NOW = datetime.now(UTC)
KEYS = {"tenant_id", "tender_id", "collection_id", "index_generation"}


def _ref() -> CollectionRef:
    return CollectionRef(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "pc", "sk", 2)


def _keys(f: models.Filter) -> set[str]:
    return {c.key for c in (f.must or []) if isinstance(c, models.FieldCondition)}


def test_delete_and_scroll_filters_carry_the_four_terms_with_the_scopes_values() -> None:
    ref = _ref()
    token, c = scope_of(ref)
    for f in (delete_filter(token, c.id, now=NOW), scroll_filter(token, c.id, now=NOW)):
        assert KEYS <= _keys(f)
        vals = {x.key: x.match.value for x in f.must if isinstance(x, models.FieldCondition)}  # type: ignore[union-attr]
        assert vals["tenant_id"] == str(ref.tenant_id) and vals["index_generation"] == 2


def test_no_filter_is_built_for_a_collection_outside_the_token() -> None:
    token, _ = scope_of(_ref())
    with pytest.raises(FilterError):
        delete_filter(token, uuid.uuid4(), now=NOW)


def test_a_filter_is_never_built_from_a_bare_string_or_nothing() -> None:
    _, c = scope_of(_ref())
    with pytest.raises(TypeError):
        delete_filter("tenant", c.id, now=NOW)  # type: ignore[arg-type]
