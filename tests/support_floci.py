"""floci, the AWS emulator of ``make floci-up`` (S3, SNS, SQS, Glue), as the tests reach it.

It stands in for Platform's S3, queue and topic, **for Built only, never Proven** (owner's decision
of 21 December 2026; ``docs/build-tracker.md`` section 4b). Without it the floci tests skip on a
developer machine; with ``REQUIRE_FLOCI=1`` (CI) they fail instead, so a missing emulator cannot
hide a gap. The credentials are floci's: any pair is accepted.
"""

from __future__ import annotations

import os
import socket
import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.storage.s3 import S3Store, open_s3

PORT = int(os.environ.get("ING_FLOCI_PORT", "24566"))
URL = f"http://localhost:{PORT}"
REGION = "eu-west-1"
ACCOUNT = "000000000000"
WORKING_BUCKET, SOURCE_BUCKET, LEDGER_BUCKET = (
    "ingestion-dev-objects",
    "ingestion-dev-source",
    "ingestion-dev-ledger",
)


def floci_is_up() -> bool:
    try:
        with socket.create_connection(("localhost", PORT), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture
def floci(monkeypatch: pytest.MonkeyPatch) -> str:
    """The emulator's address. The SDK's variables are set for this test only (a session-wide
    ``AWS_ENDPOINT_URL`` would make the settings tests, which refuse it outside local, fail)."""
    if not floci_is_up():
        msg = f"floci is not running on {URL} (make floci-up)"
        if os.environ.get("REQUIRE_FLOCI") == "1":
            pytest.fail(msg)
        pytest.skip(msg)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_REGION", REGION)
    monkeypatch.setenv("AWS_ENDPOINT_URL", URL)
    return URL


def floci_settings(**over: object) -> Settings:
    return Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment="test",
        s3_endpoint_url=URL,
        aws_region=REGION,
        s3_bucket=WORKING_BUCKET,
        source_bucket=SOURCE_BUCKET,
        ledger_bucket=LEDGER_BUCKET,
        **over,
    )


@pytest_asyncio.fixture
async def s3(floci: str) -> AsyncIterator[S3Store]:
    store = await open_s3(floci_settings())
    yield store
    await store.aclose()


def unique(prefix: str = "t") -> str:
    return f"{prefix}/{uuid.uuid4()}"
