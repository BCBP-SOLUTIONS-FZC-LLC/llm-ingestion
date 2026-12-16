"""A0.10, CI-6: metric names, suffixes and labels follow the platform standard and LLD 15.3."""

from __future__ import annotations

import re

import pytest
from fastapicommon.metrics import MetricsOptions, default_registry, init_metrics
from fastapicommon.metrics import platform as platform_metrics
from fastapicommon.metrics.registry import suffix_error
from prometheus_client import CollectorRegistry

from ingestion.infrastructure.observability import metrics
from tests.architecture.test_dependency_rules import load_sources

FORBIDDEN_LABELS = {
    "tenant_id",
    "tender_id",
    "document_id",
    "document_version_id",
    "version_id",
    "user_id",
    "email",
    "request_id",
    "event_id",
    "session_id",
    "text",
    "query",
    "file_name",
}
CENTRAL_LABELS = {"domain", "service", "environment"}
FACTORIES = re.compile(r"\bnew_(shared_)?(counter|histogram|gauge)\(")


def declared() -> list[tuple[str, str, list[str]]]:
    return [
        (kind, metrics.PREFIX + n, list(metrics.LABELS.get(n, [])))
        for kind, names in metrics.METRIC_NAMES.items()
        for n in names
    ]


def test_there_are_declared_metrics() -> None:
    assert declared()


@pytest.mark.parametrize(("kind", "name", "labels"), declared())
def test_naming_suffix_and_label_rules(kind: str, name: str, labels: list[str]) -> None:
    assert suffix_error(kind, name, "") == ""
    assert re.fullmatch(r"[a-z][a-z0-9_]*", name)
    assert not set(labels) & FORBIDDEN_LABELS
    assert not set(labels) & CENTRAL_LABELS
    assert set(labels) <= metrics.ALLOWED_LABELS, "a label outside the closed list of LLD 15.3"
    default_registry().check_custom(kind, name, labels, metrics.DOMAIN, metrics.SERVICE)


def test_every_label_of_every_metric_is_declared() -> None:
    assert set(metrics.LABELS) == {n for names in metrics.METRIC_NAMES.values() for n in names}


def test_the_forbidden_list_is_not_vacuous() -> None:
    assert FORBIDDEN_LABELS.isdisjoint(metrics.ALLOWED_LABELS)
    assert "tenant_id" in FORBIDDEN_LABELS


def test_a_collector_with_an_id_label_is_refused_by_the_registry() -> None:
    with pytest.raises(Exception):  # noqa: B017  (the registry's own error type)
        default_registry().check_custom(
            "counter", "llm_ingestion_x_total", ["tenant_id"], metrics.DOMAIN, metrics.SERVICE
        )


def test_collectors_are_built_only_in_the_observability_package() -> None:
    offenders = [
        m
        for m, src in load_sources().items()
        if FACTORIES.search(src) and not m.startswith("ingestion.infrastructure.observability")
    ]
    assert offenders == []


def test_the_counters_build_on_the_platform_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    # init_metrics with a registry replaces the process-wide state; give this test its own and put
    # the old one back after, or a later app's /metrics would serve this test's private registry.
    monkeypatch.setattr(platform_metrics, "_state", platform_metrics._State())  # noqa: SLF001
    init_metrics(
        MetricsOptions(service_name=metrics.SERVICE, domain=metrics.DOMAIN, environment="test"),
        registry=CollectorRegistry(),
    )
    assert set(metrics.build_counters()) == set(metrics.METRIC_NAMES["counter"])
    assert set(metrics.build_gauges()) == set(metrics.METRIC_NAMES["gauge"])
