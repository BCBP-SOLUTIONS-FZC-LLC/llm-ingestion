"""A4.6: C-I4 first activation against R&G's real service (needs `make rg-up`)."""

from __future__ import annotations

import os
import uuid

import pytest

from ingestion.application.activation import Activation, activate_first
from ingestion.domain.collections import Activated, PlacementFound, PlacementGone, Reread, Retry
from ingestion.infrastructure.rg_client import RgClient

pytestmark = pytest.mark.integration
RG_URL = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")


@pytest.fixture
async def rg():  # type: ignore[no-untyped-def]
    c = RgClient(RG_URL, 5.0)
    yield c
    await c.aclose()


async def fresh(rg: RgClient):  # type: ignore[no-untyped-def]
    tenant = uuid.uuid4()
    out = await rg.resolve(tenant, uuid.uuid4())
    return tenant, out.placement  # type: ignore[union-attr]


async def status_of(rg: RgClient, tenant: uuid.UUID, cid: uuid.UUID) -> str:
    found = await rg.placement(tenant, cid)
    assert isinstance(found, PlacementFound)
    return found.placement.status


async def test_a_new_collection_is_activated_once_and_a_repeat_is_a_no_op(rg: RgClient) -> None:
    tenant, p = await fresh(rg)
    assert p.status == "provisioning"
    first = await activate_first(rg, tenant, p.collection_id, p.active_index_generation)
    assert first.outcome is Activation.DONE and first.detail is None
    assert await status_of(rg, tenant, p.collection_id) == "active"
    again = await activate_first(rg, tenant, p.collection_id, p.active_index_generation)
    assert again.outcome is Activation.DONE and again.detail == "already active"


async def test_a_stale_record_version_is_a_reread_and_changes_nothing(rg: RgClient) -> None:
    tenant, p = await fresh(rg)
    out = await rg.activate(
        tenant, p.collection_id, p.active_index_generation, p.record_version + 7
    )
    assert isinstance(out, Reread)
    assert await status_of(rg, tenant, p.collection_id) == "provisioning"
    ok = await rg.activate(tenant, p.collection_id, p.active_index_generation, p.record_version)
    assert isinstance(ok, Activated) and ok.active_index_generation == p.active_index_generation


async def test_a_generation_r_and_g_does_not_have_is_retried_not_activated(rg: RgClient) -> None:
    tenant, p = await fresh(rg)
    res = await activate_first(rg, tenant, p.collection_id, p.active_index_generation + 5)
    assert res.outcome is Activation.RETRY, "R&G answers 404; LLD 7.7 step 10 says retry"
    assert await status_of(rg, tenant, p.collection_id) == "provisioning"


async def test_an_unknown_collection_is_gone_and_does_not_activate(rg: RgClient) -> None:
    tenant = uuid.uuid4()
    assert isinstance(await rg.placement(tenant, uuid.uuid4()), PlacementGone)
    out = await rg.activate(tenant, uuid.uuid4(), 1, 1)
    assert isinstance(out, Retry)


async def test_another_tenant_cannot_activate_a_collection(rg: RgClient) -> None:
    tenant, p = await fresh(rg)
    res = await activate_first(rg, uuid.uuid4(), p.collection_id, p.active_index_generation)
    assert res.outcome is not Activation.DONE
    assert await status_of(rg, tenant, p.collection_id) == "provisioning"
