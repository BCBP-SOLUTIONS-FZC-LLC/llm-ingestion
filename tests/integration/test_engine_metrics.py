"""LLD 15.2: the engine counts a quarantine after it commits, once, and only a real one.

The engine runs against real Postgres and Qdrant (as in ``test_engine_control``); the counter is a
real ``fastapicommon`` collector under the workers' identity, so the family name proves that the
prefix follows the identity the engine was built under.
"""

from __future__ import annotations

import dataclasses

import pytest
from fastapicommon.metrics import MetricsOptions, init_metrics
from fastapicommon.metrics import platform as platform_metrics
from prometheus_client import CollectorRegistry

from ingestion.engine import Gone, quarantine_version
from ingestion.infrastructure.observability.metrics import PrometheusObserver
from tests.integration.test_engine_control import ctx
from tests.support_stack import Env, add_ver, new_doc, store

pytestmark = pytest.mark.integration
FAMILY = "llm_ingestion_workers_quarantine_total"
LABELS = {
    "reason": "embed_failure",
    "class": "platform",
    "domain": "llm",
    "service": "llm-ingestion-workers",
    "environment": "test",
}


def _registry(monkeypatch: pytest.MonkeyPatch) -> CollectorRegistry:
    monkeypatch.setattr(platform_metrics, "_state", platform_metrics._State())  # noqa: SLF001
    registry = CollectorRegistry()
    init_metrics(
        MetricsOptions(service_name="llm-ingestion-workers", domain="llm", environment="test"),
        registry=registry,
    )
    return registry


async def test_a_committed_quarantine_is_counted_once_and_a_repeat_is_not(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = _registry(monkeypatch)
    engine = dataclasses.replace(ctx(env), observer=PrometheusObserver())
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    first = await quarantine_version(
        engine, d.tenant, v, "embed_failure", "embed", "retry_exhausted"
    )
    assert first.already is False
    assert registry.get_sample_value(FAMILY, LABELS) == 1.0
    again = await quarantine_version(
        engine, d.tenant, v, "embed_failure", "embed", "retry_exhausted"
    )
    assert again.already is True
    assert registry.get_sample_value(FAMILY, LABELS) == 1.0, "a repeat of the same quarantine"


async def test_a_refused_quarantine_is_not_counted(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An `indexed` version cannot be quarantined (``Gone``): nothing committed, nothing counted."""
    registry = _registry(monkeypatch)
    engine = dataclasses.replace(ctx(env), observer=PrometheusObserver())
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    await store(env, d, v, 2)  # parsed, embedded, stored: now `indexed`
    with pytest.raises(Gone):
        await quarantine_version(engine, d.tenant, v, "embed_failure", "embed", "retry_exhausted")
    assert registry.get_sample_value(FAMILY, LABELS) is None
