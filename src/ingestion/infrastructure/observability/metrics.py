"""Metrics under the Enterprise Platform Observability Standard (LLD 15.2, 15.3).

Three tiers, chosen by the standard's decision tree:

* **Tier 1, ``platform_*``**: what any service of any domain would emit with the same meaning. This
  code never registers one. HTTP and database series come from ``fastapicommon`` and ``pgcommon``;
  messages received, processed, failed, published and duplicated, the outbox and dead letters come
  from ``eventcommon`` when the consumer loop and the relay are built (tracker A1.1, A1.8). The
  names ``events_consumed_total`` and ``events_published_total`` were declared here first; they
  are Tier 1 concepts and were removed unemitted (rule 7: shared names are preferred).
* **Tier 2, ``llm_*``**: none. The registry has no ``llm_*`` entry and no metric is shared with
  another LLM service under one meaning.
* **Tier 3, ``<domain>_<service>_<metric>``**: only what is unique to ingestion. The prefix is the
  active identity's (``prefix.py``), so the engine is right in the API and in the workers process.

The central labels ``domain``, ``service`` and ``environment`` are injected by ``fastapicommon``;
no code here sets them. Other labels come only from the closed vocabulary of LLD 15.3. Never a
tenant, tender, document or version id, never content. A collector is registered only in the
process that emits it: the engine's observer, built by the workers' composition root.
"""

from __future__ import annotations

from typing import Any

from fastapicommon.metrics import MetricsNotInitializedError, new_counter, new_gauge

from ingestion.infrastructure.observability.prefix import API_PREFIX, metric_prefix

PREFIX = API_PREFIX
"""The API's Tier 3 prefix, for documents and tests; collectors use the active identity's."""
DOMAIN, SERVICE = "llm", "llm-ingestion"

ALLOWED_LABELS = frozenset(
    {
        "reason",
        "stage",
        "class",
        "slo_class",
        "store",
        "event_type",
        "code",
        "hold_reason",
        "lane",
        "media_type",
    }
)
"""LLD 15.3: the only label names any metric of this service may use."""

METRIC_NAMES: dict[str, list[str]] = {
    "counter": ["quarantine_total"],
    "histogram": [],
    "gauge": ["indexed_unnotified"],
}
LABELS: dict[str, list[str]] = {
    "quarantine_total": ["reason", "class"],
    "indexed_unnotified": [],
}

CATALOGUE: list[dict[str, str]] = [
    {
        "name": "quarantine_total",
        "kind": "counter",
        "labels": "reason, class",
        "meaning": "Versions quarantined, counted after the transaction commits (a repeat of the "
        "same quarantine is not counted again). `reason` and `class` are the closed lists of "
        "LLD 22.2.",
        "emitter": "the engine (`quarantine_version`), in the workers process",
        "status": "emitted",
    },
    {
        "name": "indexed_unnotified",
        "kind": "gauge",
        "labels": "none",
        "meaning": "`indexed` versions whose `indexed_notified_at` is still null (LLD 15.2, "
        "AL-7). One writer: the sweep that finds them.",
        "emitter": "the sweep (not built)",
        "status": "planned",
    },
]
"""Every Tier 3 metric, for ``scripts/metrics_catalogue.py`` (``docs/observability``)."""


def build_counters() -> dict[str, Any]:
    """Create the counters on the initialised platform registry under the active prefix.

    Raises ``MetricsNotInitializedError`` before ``init_metrics``; call it once, in the process
    that emits them.
    """
    prefix = metric_prefix()
    return {
        name: new_counter(prefix + name, name.replace("_", " "), LABELS[name])
        for name in METRIC_NAMES["counter"]
    }


def build_gauges() -> dict[str, Any]:
    """Create the gauges on the initialised platform registry under the active prefix."""
    prefix = metric_prefix()
    return {
        name: new_gauge(prefix + name, name.replace("_", " "), LABELS[name])
        for name in METRIC_NAMES["gauge"]
    }


class PrometheusObserver:
    """The engine's observer over ``fastapicommon`` collectors; a no-op when metrics are off."""

    def __init__(self) -> None:
        """Register the counters, or keep none when metrics were not initialised."""
        try:
            self._counters = build_counters()
        except MetricsNotInitializedError:
            self._counters = {}

    @property
    def active(self) -> bool:
        """Whether collectors were registered (metrics were initialised before this was built)."""
        return bool(self._counters)

    def quarantined(self, reason: str, klass: str) -> None:
        """Count one committed quarantine."""
        counter = self._counters.get("quarantine_total")
        if counter is not None:
            counter.labels(reason, klass).inc()
