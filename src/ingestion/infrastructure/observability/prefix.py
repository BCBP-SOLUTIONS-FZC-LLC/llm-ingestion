"""The prefix of every Tier 3 metric this code registers (``<domain>_<service>_``).

``fastapicommon`` refuses a name outside the active identity's prefix, so the prefix is read when a
collector is built, not frozen at import. The API (``llm-ingestion``) gets ``llm_ingestion_``; the
workers process, which embeds the engine under its own identity (``llm-ingestion-workers``), gets
``llm_ingestion_workers_``. The same engine code is therefore correct in either process.
"""

from __future__ import annotations

from fastapicommon.metrics import metrics_identity
from fastapicommon.metrics.registry import service_prefix

API_PREFIX = "llm_ingestion_"
"""The API's own prefix: what ``metric_prefix`` returns before metrics are initialised."""


def metric_prefix() -> str:
    """The active identity's prefix; the API's own before metrics are initialised."""
    identity = metrics_identity()
    return API_PREFIX if identity is None else service_prefix(identity.domain, identity.service)
