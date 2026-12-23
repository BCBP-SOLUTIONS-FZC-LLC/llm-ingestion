"""Pure rules added with the purge: the ledger's identity and which cache keys are a scope's."""

from __future__ import annotations

import uuid

import pytest

from ingestion.domain.ledger import ledger_id
from ingestion.infrastructure.cache import _owned


def test_the_ledger_id_is_a_pure_function_of_scope_and_target() -> None:
    t = uuid.uuid4()
    assert ledger_id("tender", t) == ledger_id("tender", t)
    assert ledger_id("tender", t) != ledger_id("tenant", t)
    assert ledger_id("tender", t) != ledger_id("tender", uuid.uuid4())
    with pytest.raises(ValueError):
        ledger_id("collection", t)


def test_a_cache_key_belongs_to_the_scope_by_tenant_prefix_and_discriminator() -> None:
    tenant, other, v = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert _owned(f"{tenant}:lane:{v}", tenant, [str(v)])
    assert _owned(f"{tenant}:profile:{v}:pinned", tenant, [str(v)])
    assert not _owned(f"{tenant}:lane:{uuid.uuid4()}", tenant, [str(v)])
    assert not _owned(f"{other}:lane:{v}", tenant, [str(v)])  # another tenant's key, same id
    assert _owned(f"{tenant}:anything:x", tenant, None)  # a tenant scope takes every key
    assert not _owned(f"{other}:anything:x", tenant, None)
    assert not _owned("not-a-key", tenant, None)
