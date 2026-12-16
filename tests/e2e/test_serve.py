"""LLD 17.1: the API process boots from settings on the real stack and gates ``/ready``.

The app is ``build_app``'s, with its real lifespan: the service role's pool behind PgBouncer, the
tenant-binding probe, and probes of Qdrant and the key service (OpenBao) on their real addresses.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest

from ingestion.infrastructure.config import Settings
from ingestion.presentation.serve import build_app
from tests.support_stack import BOUNCER, QDRANT, Env

pytestmark = pytest.mark.integration
OPENBAO = f"http://localhost:{os.environ.get('ING_OPENBAO_PORT', '28200')}"


def settings(env: Env, **over: str) -> Settings:
    dsn = env.db.dsn("ing_app_login").replace(":25435/", f":{BOUNCER}/")
    return Settings(  # type: ignore[call-arg]
        _env_file=None, environment="test", enable_metrics=False, database_url=dsn, **over
    )


async def served(s: Settings) -> AsyncIterator[httpx.AsyncClient]:
    app = build_app(s)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://i") as c,
    ):
        yield c


async def test_ready_when_the_database_qdrant_and_the_key_service_answer(env: Env) -> None:
    async for c in served(settings(env, qdrant_url=QDRANT, key_service_base_url=OPENBAO)):
        assert (await c.get("/live")).status_code == 200
        r = await c.get("/ready")
        assert r.status_code == 200, r.text
        # a route runs on the opened pool: an unknown version is a 404 for this tenant
        got = await c.get(
            f"/api/v1/internal/documents/{uuid.uuid4()}", headers={"x-tenant-id": str(uuid.uuid4())}
        )
        assert got.status_code == 404


async def test_not_ready_when_a_dependency_does_not_answer(env: Env) -> None:
    async for c in served(settings(env, qdrant_url="http://127.0.0.1:1")):
        assert (await c.get("/live")).status_code == 200, "a dead dependency is not a dead process"
        r = await c.get("/ready")
        assert r.status_code == 503 and r.json() == {"status": "not_ready"}


async def test_metrics_of_the_library_and_of_pgcommon_are_on_one_scrape(env: Env) -> None:
    """The TL's rule: logs, metrics and traces go through fastapicommon only (LLD 15)."""
    s = settings(env)
    s = s.model_copy(update={"enable_metrics": True})
    async for c in served(s):
        await c.get(
            f"/api/v1/internal/documents/{uuid.uuid4()}", headers={"x-tenant-id": str(uuid.uuid4())}
        )
        body = (await c.get("/metrics")).text
        assert "platform_http_" in body, "the library's request metrics"
        assert "platform_db_" in body, (
            "pgcommon's pool and query metrics, registered by the lifespan"
        )
        assert 'domain="llm"' in body and 'service="llm-ingestion"' in body


async def test_pgcommon_spans_come_from_the_fastapicommon_tracer(env: Env) -> None:
    from fastapicommon.telemetry import TracingConfig, ensure_tracing, shutdown_tracing
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    shutdown_tracing()  # an app built by an earlier test in this process already installed it
    # the library's own install, with an in-memory exporter, before the app's `ensure_tracing`
    installed = ensure_tracing(
        TracingConfig(
            service_name="llm-ingestion", domain="llm", environment="dev", sample_ratio=1.0
        ),
        exporter,
    )
    assert installed is not None
    try:
        async for c in served(settings(env)):
            await c.get(
                f"/api/v1/internal/documents/{uuid.uuid4()}",
                headers={"x-tenant-id": str(uuid.uuid4())},
            )
        installed.force_flush()
        scopes = {s.instrumentation_scope.name for s in exporter.get_finished_spans()}
        assert "pgcommon" in scopes, scopes
    finally:
        shutdown_tracing()


async def test_a_read_only_primary_is_not_ready() -> None:
    from ingestion.infrastructure import probes
    from ingestion.infrastructure.pools import create_pool
    from tests.support_db import create_db, drop_db

    d = await create_db()
    try:
        c = await d.connect()
        try:
            await c.execute(f'ALTER DATABASE "{d.name}" SET default_transaction_read_only = on')
        finally:
            await c.close()
        dsn = d.dsn("ing_app_login").replace(":25435/", f":{BOUNCER}/")
        pool = await create_pool(dsn, "ro", Settings(_env_file=None, environment="test"))  # type: ignore[call-arg]
        try:
            with pytest.raises(RuntimeError, match="read-only"):
                await probes.database(pool)()
        finally:
            await pool.drain_and_close()
    finally:
        await drop_db(d)


async def test_a_dependency_that_answers_other_than_200_fails_its_probe() -> None:
    from ingestion.infrastructure import probes

    with pytest.raises(RuntimeError, match="404"):
        await probes._get(QDRANT, "/no-such-route", 2.0, plain=False)()  # noqa: SLF001
