"""LLD 15.2: the engine's observer counts a committed quarantine under the active prefix."""

from __future__ import annotations

import pytest
from fastapicommon.metrics import MetricsOptions, init_metrics
from fastapicommon.metrics import platform as platform_metrics
from prometheus_client import CollectorRegistry

from ingestion.application.ports import NullObserver
from ingestion.infrastructure.observability.metrics import PrometheusObserver


def _init(monkeypatch: pytest.MonkeyPatch, service: str) -> CollectorRegistry:
    # init_metrics replaces the process-wide state: give the test its own, put the old one back after.
    monkeypatch.setattr(platform_metrics, "_state", platform_metrics._State())  # noqa: SLF001
    registry = CollectorRegistry()
    init_metrics(
        MetricsOptions(service_name=service, domain="llm", environment="test"), registry=registry
    )
    return registry


def _central(service: str) -> dict[str, str]:
    return {"domain": "llm", "service": service, "environment": "test"}


@pytest.mark.parametrize(
    ("service", "family"),
    [
        ("llm-ingestion", "llm_ingestion_quarantine_total"),
        ("llm-ingestion-workers", "llm_ingestion_workers_quarantine_total"),
    ],
)
def test_a_quarantine_is_counted_under_the_emitting_identitys_prefix(
    monkeypatch: pytest.MonkeyPatch, service: str, family: str
) -> None:
    registry = _init(monkeypatch, service)
    observer = PrometheusObserver()
    assert observer.active
    observer.quarantined("parse_timeout", "platform")
    observer.quarantined("parse_timeout", "platform")
    labels = {"reason": "parse_timeout", "class": "platform", **_central(service)}
    assert registry.get_sample_value(family, labels) == 2.0


def test_only_the_quarantine_counter_is_registered_and_no_message_counter() -> None:
    # (the registry-level rules are in tests/architecture/test_metrics_standard.py)
    from ingestion.infrastructure.observability import metrics

    assert metrics.METRIC_NAMES["counter"] == ["quarantine_total"]


def test_without_metrics_the_observer_reports_nothing_and_never_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(platform_metrics, "_state", platform_metrics._State())  # noqa: SLF001
    observer = PrometheusObserver()
    assert not observer.active
    observer.quarantined("parse_timeout", "platform")  # a no-op


def test_the_null_observer_is_a_valid_observer() -> None:
    NullObserver().quarantined("parse_timeout", "platform")
