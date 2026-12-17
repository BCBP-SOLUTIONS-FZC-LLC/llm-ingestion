"""A0.10, CI-6: metric names, suffixes and labels follow the platform standard and LLD 15.3."""

from __future__ import annotations

import re

import pytest
from fastapicommon.metrics import MetricsOptions, default_registry, init_metrics
from fastapicommon.metrics import platform as platform_metrics
from fastapicommon.metrics.registry import service_prefix, suffix_error
from prometheus_client import CollectorRegistry

from ingestion.infrastructure.observability import metrics
from ingestion.infrastructure.observability.prefix import metric_prefix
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


# The standard's rule 7 (prefer a shared name) applied to what this service first declared: a message
# consumed or published has the same meaning in every domain, so it is Tier 1, owned by eventcommon.
TIER_1_REPLACEMENTS = {
    "events_consumed_total": (
        "platform_messages_received_total",
        "platform_messages_processed_total",
        "platform_messages_failed_total",
    ),
    "events_published_total": (
        "platform_messages_published_total",
        "platform_outbox_publish_attempts_total",
    ),
}


def test_messages_are_tier_1_and_are_not_declared_here() -> None:
    declared_names = {n for names in metrics.METRIC_NAMES.values() for n in names}
    assert declared_names.isdisjoint(TIER_1_REPLACEMENTS), "a Tier 1 concept declared as Tier 3"
    registry = default_registry()
    for shared in {s for names in TIER_1_REPLACEMENTS.values() for s in names}:
        spec = registry.lookup(shared)
        assert spec is not None and spec.tier == "platform", f"{shared} is not a Tier 1 entry"


def test_no_declared_metric_borrows_a_platform_or_registry_name() -> None:
    registry = default_registry()
    for _, name, _labels in declared():
        assert not name.startswith("platform_"), name
        assert registry.lookup(name) is None, f"{name} is already a registry entry"


@pytest.mark.parametrize("service", ["llm-ingestion", "llm-ingestion-workers"])
def test_every_declared_metric_is_valid_under_each_emitting_identity(service: str) -> None:
    """The engine runs in the workers process under its own identity (the prefix follows it)."""
    prefix = service_prefix(metrics.DOMAIN, service)
    for kind, names in metrics.METRIC_NAMES.items():
        for n in names:
            default_registry().check_custom(
                kind, prefix + n, metrics.LABELS[n], metrics.DOMAIN, service
            )


def test_the_prefix_follows_the_active_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(platform_metrics, "_state", platform_metrics._State())  # noqa: SLF001
    assert metric_prefix() == "llm_ingestion_", "before init: the API's own"
    init_metrics(
        MetricsOptions(service_name="llm-ingestion-workers", domain="llm", environment="test"),
        registry=CollectorRegistry(),
    )
    assert metric_prefix() == "llm_ingestion_workers_"


def test_the_catalogue_describes_every_declared_metric_and_only_those() -> None:
    declared_names = {n for names in metrics.METRIC_NAMES.values() for n in names}
    assert {c["name"] for c in metrics.CATALOGUE} == declared_names
    for c in metrics.CATALOGUE:
        expected = ", ".join(metrics.LABELS[c["name"]]) or "none"
        assert c["labels"] == expected, c["name"]
        assert c["status"] in {"emitted", "planned"}


def test_the_metric_registry_document_lists_every_declared_metric() -> None:
    """docs/observability/metric-registry.md cannot drift from the code it describes."""
    from pathlib import Path

    doc = (Path(__file__).parents[2] / "docs/observability/metric-registry.md").read_text()
    for c in metrics.CATALOGUE:
        assert f"| `{c['name']}` | {c['kind']} |" in doc, c["name"]
