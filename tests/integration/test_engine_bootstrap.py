"""LLD 9.2: the engine's composition root builds its stores from settings on the real stack.

The workers (parked) call ``build`` once and close it with ``aclose``; this is that path, as the
worker role, against real Postgres behind PgBouncer, real Qdrant and R&G's real service.
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Iterator

import pytest
from fastapicommon.metrics import metrics_registry

from ingestion.engine import Gone, version_state
from ingestion.engine.bootstrap import build
from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.observability.metrics import METRIC_NAMES
from ingestion.infrastructure.observability.prefix import metric_prefix
from tests.support_db import create_db, drop_db
from tests.support_stack import BOUNCER, QDRANT, RG_URL

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def release_engine_collectors() -> Iterator[None]:
    """Each test builds its own engine in one process.

    The engine's observer registers its collectors on the platform registry when it is built and
    never releases them (once per process in production). After each test this removes the
    engine's own collectors, matched by the engine's metric names, that were not there before it.
    """
    registry = metrics_registry()
    before = set(registry._names_to_collectors)  # noqa: SLF001 - there is no public listing
    yield
    try:
        prefix = metric_prefix()
    except Exception:  # no identity was ever set: nothing could have registered
        return
    mine = tuple(
        (prefix + n).removesuffix("_total") for k in ("counter", "gauge") for n in METRIC_NAMES[k]
    )
    for name, collector in list(registry._names_to_collectors.items()):  # noqa: SLF001
        if name not in before and name.startswith(mine):
            with contextlib.suppress(KeyError):
                registry.unregister(collector)


async def test_the_engine_opens_real_stores_reads_a_version_and_closes() -> None:
    d = await create_db()
    try:
        dsn = d.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/")
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None,
            environment="test",
            database_url=dsn,
            qdrant_url=QDRANT,
            rg_base_url=RG_URL,
        )
        engine = await build(settings)
        try:
            with pytest.raises(Gone):  # a real read as the worker role: no such version
                await version_state(engine.context, uuid.uuid4(), uuid.uuid4())
        finally:
            await engine.aclose()
    finally:
        await drop_db(d)


async def test_the_engine_refuses_to_build_without_its_addresses() -> None:
    with pytest.raises(ConfigError, match="DATABASE_URL, QDRANT_URL and RG_BASE_URL"):
        await build(Settings(_env_file=None, environment="test"))  # type: ignore[call-arg]


@pytest.mark.parametrize("role", ["ingest", "erase"])
async def test_a_deployed_worker_pod_builds_the_engine_without_the_api_only_addresses(
    role: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both roles outside local, on the real stack: no queue, no migration login; an erase pod
    holds no key-service address. The addresses that name real stores are real ones."""
    d = await create_db()
    try:
        dsn = d.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/")
        held = dict(
            gateway_base_url="http://gw.invalid", domain_profile_base_url="http://dp.invalid",
            s3_bucket="b", ledger_bucket="l", valkey_url="redis://v.invalid", temporal_namespace="ns",
        )  # fmt: skip
        for k in ("TENDER_QUEUE_URL", "IAM_PURGE_QUEUE_URL", "MIGRATION_DATABASE_URL"):
            monkeypatch.delenv(k, raising=False)
        if role == "ingest":
            import certifi  # noqa: PLC0415 - the library wants a CA file and a role outside local

            held["openbao_addr"] = "https://ks.invalid"
            held["openbao_ca_file"] = certifi.where()
            held["openbao_auth_role"] = "ingestion-ingest"
        settings = Settings(  # type: ignore[call-arg]
            _env_file=None, environment="prod", worker_role=role,
            database_url=dsn, qdrant_url=QDRANT, rg_base_url=RG_URL, **held,
        )  # fmt: skip
        engine = await build(settings)
        try:
            with pytest.raises(Gone):
                await version_state(engine.context, uuid.uuid4(), uuid.uuid4())
        finally:
            await engine.aclose()
    finally:
        await drop_db(d)
