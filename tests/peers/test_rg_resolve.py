"""A2.1: our C-I1 client against R&G's real service (commit 7fbd2fc, unmerged) on our real stack.

Needs `make rg-up RG_DIR=...` (R&G on port 28080). A service that is not running is a failure,
not a skip. The 409 and 410 answers are R&G's own: we set the collection's status in R&G's table
(as its operator would, through its events) and R&G answers.
"""

from __future__ import annotations

import os
import uuid

import pytest

from ingestion.domain.collections import (
    Hold,
    HoldReason,
    Placed,
    Quarantine,
    QuarantineReason,
)
from ingestion.infrastructure.rg_client import RgClient
from tests.support_stack import set_rg_status

pytestmark = pytest.mark.integration
BASE = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")
PLATFORM = uuid.UUID("00000000-0000-7000-8000-4c4c4d000003")


@pytest.fixture
async def rg():  # type: ignore[no-untyped-def]
    c = RgClient(BASE, 5.0)
    yield c
    await c.aclose()


async def test_a_new_tender_is_created_then_found(rg: RgClient) -> None:
    tenant, tender = uuid.uuid4(), uuid.uuid4()
    first = await rg.resolve(tenant, tender)
    again = await rg.resolve(tenant, tender)
    assert isinstance(first, Placed) and isinstance(again, Placed)
    assert first.placement.created is True and again.placement.created is False
    assert first.placement.collection_id == again.placement.collection_id
    assert first.placement.knowledge_level == "TENDER"
    assert first.placement.status in {"active", "provisioning"}
    assert first.placement.shard_key and first.placement.physical_collection


async def test_two_tenders_get_two_collections_and_two_tenants_never_share(rg: RgClient) -> None:
    t1, t2 = uuid.uuid4(), uuid.uuid4()
    tender = uuid.uuid4()
    a, b = await rg.resolve(t1, tender), await rg.resolve(t2, tender)
    assert isinstance(a, Placed) and isinstance(b, Placed)
    assert a.placement.collection_id != b.placement.collection_id


async def test_a_reserved_tenant_is_refused_and_quarantines(rg: RgClient) -> None:
    out = await rg.resolve(PLATFORM, uuid.uuid4())
    assert out == Quarantine(QuarantineReason.COLLECTION_CONTRACT_VIOLATION, "http_4xx", True)


async def test_frozen_holds(rg: RgClient) -> None:
    tenant, tender = uuid.uuid4(), uuid.uuid4()
    placed = await rg.resolve(tenant, tender)
    assert isinstance(placed, Placed)
    await set_rg_status(tenant, placed.placement.collection_id, "frozen")
    assert await rg.resolve(tenant, tender) == Hold(HoldReason.COLLECTION_FROZEN)


async def test_purging_stops_with_collection_purging(rg: RgClient) -> None:
    tenant, tender = uuid.uuid4(), uuid.uuid4()
    placed = await rg.resolve(tenant, tender)
    assert isinstance(placed, Placed)
    await set_rg_status(tenant, placed.placement.collection_id, "purging")
    assert await rg.resolve(tenant, tender) == Quarantine(
        QuarantineReason.COLLECTION_PURGING, None, False
    )


async def test_no_answer_holds_as_rg_unavailable() -> None:
    dead = RgClient("http://127.0.0.1:1", 1.0)  # nothing listens on port 1
    try:
        assert await dead.resolve(uuid.uuid4(), uuid.uuid4()) == Hold(HoldReason.RG_UNAVAILABLE)
    finally:
        await dead.aclose()
