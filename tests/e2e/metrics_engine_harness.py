"""A real engine process, as the workers run it: metrics identity first, then the engine.

Not a test: ``test_metrics_lint.py`` runs it in a subprocess (a second metrics identity in one
pytest process raises ``MetricsIdentityMismatchError``). It initialises metrics under the workers'
identity, builds the engine from the settings in the environment, quarantines one real version in
the real database, and prints the Prometheus exposition of what that process now holds.
"""

from __future__ import annotations

import asyncio
import os
import sys
import uuid

from fastapicommon.metrics import MetricsOptions, init_metrics, metrics_registry
from pgcommon import MetricsIdentity, pgmetrics_init_with_identity
from prometheus_client import generate_latest

from ingestion.engine import quarantine_version
from ingestion.engine.bootstrap import build
from ingestion.infrastructure.config import Settings

DOMAIN, SERVICE, ENVIRONMENT = "llm", "llm-ingestion-workers", "test"


async def main() -> None:
    """Quarantine ``VERSION_ID`` of ``TENANT_ID`` and print the scrape."""
    init_metrics(MetricsOptions(service_name=SERVICE, domain=DOMAIN, environment=ENVIRONMENT))
    pgmetrics_init_with_identity(MetricsIdentity(DOMAIN, SERVICE, ENVIRONMENT))
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment=ENVIRONMENT,
        database_url=os.environ["DATABASE_URL"],
        qdrant_url=os.environ["QDRANT_URL"],
        rg_base_url=os.environ["RG_BASE_URL"],
    )
    engine = await build(settings)
    try:
        await quarantine_version(
            engine.context,
            uuid.UUID(os.environ["TENANT_ID"]),
            uuid.UUID(os.environ["VERSION_ID"]),
            "embed_failure",
            "embed",
            "retry_exhausted",
        )
    finally:
        await engine.aclose()
    sys.stdout.write(generate_latest(metrics_registry()).decode())


if __name__ == "__main__":
    asyncio.run(main())
