"""Tier 3 metrics, ``llm_ingestion_<metric>`` (LLD 15.2, 15.3).

Labels come only from the closed vocabulary of LLD 15.3. Never a tenant, tender, document or
version id, never content. A metric is declared here when the slice that emits it is built.
"""

from __future__ import annotations

from typing import Any

from fastapicommon.metrics import new_counter, new_gauge

PREFIX = "llm_ingestion_"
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
"""LLD 15.3: the only label names any metric may use."""

METRIC_NAMES: dict[str, list[str]] = {
    "counter": ["events_consumed_total", "events_published_total", "quarantine_total"],
    "histogram": [],
    "gauge": ["indexed_unnotified"],
}
LABELS: dict[str, list[str]] = {
    "events_consumed_total": ["event_type", "code"],
    "events_published_total": ["event_type"],
    "quarantine_total": ["reason", "class"],
    "indexed_unnotified": [],
}


def build_counters() -> dict[str, Any]:
    """Create the counters on the initialised platform registry (call once, after metrics init)."""
    return {
        name: new_counter(PREFIX + name, name.replace("_", " "), LABELS[name])
        for name in METRIC_NAMES["counter"]
    }


def build_gauges() -> dict[str, Any]:
    """Create the gauges on the initialised platform registry (call once, after metrics init)."""
    return {
        name: new_gauge(PREFIX + name, name.replace("_", " "), LABELS[name])
        for name in METRIC_NAMES["gauge"]
    }
