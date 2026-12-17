"""CI-6, the Enterprise Platform Observability Standard: the platform's linter over real scrapes.

Evidence, not source reading. Two real processes, each in a subprocess (a second metrics identity
in one pytest process raises ``MetricsIdentityMismatchError``):

* the **API** (``build_app``, the production start-up path) on the real stack, scraped over HTTP;
* the **engine** under the workers' identity, quarantining a real version in the real database,
  whose exposition is printed by ``metrics_engine_harness.py``.

``fastapicommon-metricslint check`` runs over each, then ``check --strict``. ``--strict`` makes the
platform's own still-``proposed`` ``platform_*`` entries errors, so it runs with
``--allow-proposed-owner`` for the libraries that own them: strict about what this service emits,
not about the libraries'. The central labels ``domain``, ``service`` and ``environment`` must be on
every ``platform_*`` and ``llm_*`` sample (rule 8: injected centrally, never by instrumentation).
"""

from __future__ import annotations

import asyncio
import os
import re
import socket
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

import httpx
import pytest

from tests.support_stack import BOUNCER, QDRANT, RG_URL, Env, add_ver, new_doc
from tests.support_tender_object import OPENBAO_URL

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
LINT = Path(sys.executable).parent / "fastapicommon-metricslint"
HARNESS = Path(__file__).with_name("metrics_engine_harness.py")
LIBRARY_OWNERS = "platform-gincommon,platform-pgcommon,platform-events"


def lint(text: str, *args: str) -> subprocess.CompletedProcess[str]:
    """The platform linter over one scrape, on stdin."""
    return subprocess.run(  # noqa: S603
        [str(LINT), "check", *args], input=text, capture_output=True, text=True, check=False
    )


def assert_clean(text: str) -> None:
    """``check`` and ``check --strict`` (library-owned proposed entries allowed) both pass."""
    plain = lint(text)
    assert plain.returncode == 0, plain.stdout + plain.stderr
    assert " 0 errors" in plain.stdout + plain.stderr
    strict = lint(text, "--strict", "--allow-proposed-owner", LIBRARY_OWNERS)
    assert strict.returncode == 0, strict.stdout + strict.stderr


def families(text: str) -> dict[str, str]:
    """Metric family name to type, from the ``# TYPE`` lines."""
    return dict(re.findall(r"^# TYPE (\S+) (\S+)$", text, re.M))


def own_samples(text: str) -> list[str]:
    """Sample lines of the ``platform_*`` and ``llm_*`` families (the ones that carry central labels)."""
    return [ln for ln in text.splitlines() if ln.startswith(("platform_", "llm_"))]


def assert_central_labels(text: str, service: str) -> None:
    """Rule 8: the three central labels are on every sample, with this process's values."""
    samples = own_samples(text)
    assert len(samples) > 10, "too few samples to prove anything"
    for line in samples:
        for label in ('domain="llm"', f'service="{service}"', 'environment="test"'):
            assert label in line, f"{label} missing from: {line[:160]}"


def test_the_linter_is_not_vacuous() -> None:
    """A scrape with a prohibited label, a counter without ``_total`` and an unknown platform name."""
    bad = "\n".join(
        [
            "# HELP llm_ingestion_bad A counter without the suffix and with an id label.",
            "# TYPE llm_ingestion_bad counter",
            'llm_ingestion_bad{tenant_id="t1"} 1',
            "# HELP platform_invented_total Not in the registry.",
            "# TYPE platform_invented_total counter",
            "platform_invented_total 1",
            "",
        ]
    )
    result = lint(bad)
    assert result.returncode != 0, result.stdout + result.stderr


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


async def test_the_api_scrape_passes_the_platform_linter_and_carries_the_central_labels(
    env: Env,
) -> None:
    port = _free_port()
    dsn = env.db.dsn("ing_app_login").replace(":25435/", f":{BOUNCER}/")
    child_env = {
        **os.environ,
        "APP_ENV": "test",
        "ENABLE_METRICS": "true",
        "OBSERVABILITY_DOMAIN": "llm",
        "DATABASE_URL": dsn,
        "PG_BOUNCER_MODE": "true",
        "QDRANT_URL": QDRANT,
        "KEY_SERVICE_BASE_URL": OPENBAO_URL,
    }
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(  # noqa: S603
            [
                sys.executable, "-m", "uvicorn", "--factory",
                "ingestion.presentation.serve:build_app",
                "--host", "127.0.0.1", "--port", str(port),
            ],
            cwd=ROOT, env=child_env, stdout=log, stderr=log,
        )  # fmt: skip
        try:
            base = f"http://127.0.0.1:{port}"
            async with httpx.AsyncClient(base_url=base, timeout=5.0) as http:
                for _ in range(60):
                    try:
                        if (await http.get("/live")).status_code == 200:
                            break
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(0.5)
                else:
                    log.seek(0)
                    pytest.fail("the API did not come up:\n" + log.read().decode()[-1500:])
                for path in ("/health", "/ready", "/live"):
                    await http.get(path)
                await http.get("/api/v1/internal/documents/versions/" + str(uuid.uuid4()))  # a 4xx
                text = (await http.get("/metrics")).text
        finally:
            proc.terminate()
            proc.wait(timeout=15)
    assert_clean(text)
    assert_central_labels(text, "llm-ingestion")
    assert "platform_http_requests_total" in families(text)
    assert "platform_db_queries_total" in families(text)
    # The API never quarantines, so it registers no Tier 3 family (a metric lives where it is emitted).
    assert [f for f in families(text) if f.startswith("llm_")] == []


async def test_the_engine_scrape_counts_a_real_quarantine_under_the_workers_prefix(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    dsn = env.db.dsn("ing_activity_login").replace(":25435/", f":{BOUNCER}/")
    child_env = {
        **os.environ,
        "DATABASE_URL": dsn,
        "QDRANT_URL": QDRANT,
        "RG_BASE_URL": RG_URL,
        "TENANT_ID": str(d.tenant),
        "VERSION_ID": str(v),
    }
    done = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, str(HARNESS)],
        cwd=ROOT, env=child_env, capture_output=True, text=True, check=False, timeout=120,
    )  # fmt: skip
    assert done.returncode == 0, done.stderr[-1500:]
    text = done.stdout
    assert_clean(text)
    assert_central_labels(text, "llm-ingestion-workers")
    fam = families(text)
    assert fam.get("llm_ingestion_workers_quarantine_total") == "counter"
    assert "llm_ingestion_quarantine_total" not in fam, "the prefix must follow the identity"
    sample = [
        ln for ln in text.splitlines() if ln.startswith("llm_ingestion_workers_quarantine_total{")
    ]
    assert len(sample) == 1 and sample[0].endswith(" 1.0"), sample
    assert 'reason="embed_failure"' in sample[0] and 'class="platform"' in sample[0]
