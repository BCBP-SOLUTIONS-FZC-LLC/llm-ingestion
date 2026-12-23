"""A2.3 (the read): the read of Tender's source object by version, the key-prefix check, the
stored-length rule and the mapping of storage errors, on floci (Built only).

The decrypt is ``tests/integration/test_decrypt.py``. The object bytes below are opaque: random,
the length a sealed object has. The collector that hands the sealed bytes through verifies
nothing; the test says so by its name, and it is used only where the read is the subject.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator

import pytest
from botocore.exceptions import ClientError

from ingestion.application.source import (
    SourceHold,
    SourceQuarantine,
    SourceRef,
    read_source,
)
from ingestion.domain.intake_checks import PART_BYTES, sealed_length
from ingestion.domain.reasons import HoldReason, QuarantineReason
from ingestion.infrastructure.storage.s3 import S3Store, _classify, open_s3
from tests.support_floci import SOURCE_BUCKET, floci_settings

pytestmark = pytest.mark.integration
TENANT = uuid.uuid4()


class CollectSealedUnverified:
    """Hands the sealed bytes through and checks nothing: for the tests of the read only."""

    def __init__(self) -> None:
        self.calls = 0

    async def plaintext(self, ref: SourceRef, sealed: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
        self.calls += 1
        async for chunk in sealed:
            yield chunk


def ref_for(key: str, version_id: str, size: int, tenant: uuid.UUID = TENANT) -> SourceRef:
    return SourceRef(
        tenant, uuid.uuid4(), uuid.uuid4(), key, version_id, "vault:v1:opaque", size, "0" * 64, "c"
    )


async def put_source(s3: S3Store, size: int) -> tuple[str, str, bytes]:
    """An object of the sealed length for ``size`` bytes of plaintext, under the tenant's prefix."""
    key = f"tenants/{TENANT}/documents/{uuid.uuid4()}"
    body = os.urandom(sealed_length(size))
    return key, await s3.put(SOURCE_BUCKET, key, body), body


async def collect(it: AsyncIterator[bytes]) -> bytes:
    return b"".join([c async for c in it])


@pytest.mark.parametrize("size", [0, 1, 1_000_000, PART_BYTES, PART_BYTES + 1, 2 * PART_BYTES + 5])
async def test_the_right_length_is_read_whole_by_its_version(s3: S3Store, size: int) -> None:
    """Sizes of 0 (one 16-byte part), 1, exactly 8 MiB, 8 MiB plus 1 and several parts."""
    key, version, body = await put_source(s3, size)
    reader = CollectSealedUnverified()
    got = await collect(read_source(s3, reader, SOURCE_BUCKET, ref_for(key, version, size)))
    assert got == body and reader.calls == 1


async def test_an_older_version_is_read_not_the_latest(s3: S3Store) -> None:
    key, v1, body1 = await put_source(s3, 10)
    v2 = await s3.put(SOURCE_BUCKET, key, os.urandom(sealed_length(10)))
    assert v1 != v2
    got = await collect(
        read_source(s3, CollectSealedUnverified(), SOURCE_BUCKET, ref_for(key, v1, 10))
    )
    assert got == body1


async def test_a_delete_marker_on_top_does_not_hide_the_named_version(s3: S3Store) -> None:
    """The source is read by ``VersionId``: a marker (Tender deleting the key) leaves it readable."""
    key, v1, body = await put_source(s3, 10)
    await s3._c.delete_object(Bucket=SOURCE_BUCKET, Key=key)  # noqa: SLF001
    kinds = {(v.version_id, v.marker) for v in await s3.list_versions(SOURCE_BUCKET, key)}
    assert (v1, False) in kinds and any(m for _, m in kinds)
    got = await collect(
        read_source(s3, CollectSealedUnverified(), SOURCE_BUCKET, ref_for(key, v1, 10))
    )
    assert got == body


@pytest.mark.parametrize("delta", [-16, -1, 1, 16, PART_BYTES])
async def test_a_stored_length_that_is_not_the_rule_is_size_mismatch_before_any_read(
    s3: S3Store, delta: int
) -> None:
    """A dropped part, a truncation, extra bytes: the HEAD length is not
    ``size + 16 * max(1, ceil(size / 8 MiB))``, so nothing is read or decrypted."""
    key = f"tenants/{TENANT}/documents/{uuid.uuid4()}"
    version = await s3.put(SOURCE_BUCKET, key, os.urandom(sealed_length(100) + delta))
    reader = CollectSealedUnverified()
    with pytest.raises(SourceQuarantine) as e:
        await collect(read_source(s3, reader, SOURCE_BUCKET, ref_for(key, version, 100)))
    c = e.value.classified
    assert (c.reason, c.cause) == (QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")
    assert reader.calls == 0


async def test_a_negative_size_is_a_contract_violation(s3: S3Store) -> None:
    key, version, _ = await put_source(s3, 1)
    with pytest.raises(SourceQuarantine) as e:
        await collect(
            read_source(s3, CollectSealedUnverified(), SOURCE_BUCKET, ref_for(key, version, -1))
        )
    assert e.value.classified.cause == "size_mismatch"


@pytest.mark.parametrize(
    "key",
    [
        f"tenants/{uuid.uuid4()}/documents/x",  # another tenant's
        f"tenants/{TENANT}x/documents/x",  # the prefix ends at the slash
        f"tenants/{TENANT}/../other/x",
        f"tenants/{TENANT}/%2e%2e/x",
        f"tenants/{TENANT}//x",
    ],
)
async def test_a_foreign_key_is_refused_before_any_storage_call(key: str) -> None:
    """Check 1 runs first: the client points at a closed port, so a storage call would be a hold."""
    s = floci_settings()
    s.s3_endpoint_url = "http://127.0.0.1:1"
    closed = await open_s3(s)
    try:
        with pytest.raises(SourceQuarantine) as e:
            await collect(
                read_source(closed, CollectSealedUnverified(), SOURCE_BUCKET, ref_for(key, "v", 1))
            )
        assert (e.value.classified.reason, e.value.classified.cause) == (
            QuarantineReason.INPUT_CONTRACT_VIOLATION,
            "tenant_mismatch",
        )
    finally:
        await closed.aclose()


@pytest.mark.parametrize("what", ["version", "key", "bucket"])
async def test_a_missing_object_is_a_quarantine_not_a_hold(s3: S3Store, what: str) -> None:
    """404 (and 403, mapped below) is ``stage_failure`` / ``source_unavailable``."""
    key, version, _ = await put_source(s3, 10)
    bucket = SOURCE_BUCKET
    if what == "version":
        version = "no-such-version"
    elif what == "key":
        key = f"tenants/{TENANT}/documents/{uuid.uuid4()}"
    else:
        bucket = "no-such-bucket-ingestion"
    with pytest.raises(SourceQuarantine) as e:
        await collect(read_source(s3, CollectSealedUnverified(), bucket, ref_for(key, version, 10)))
    c = e.value.classified
    assert (c.reason, c.cause) == (QuarantineReason.STAGE_FAILURE, "source_unavailable")


async def test_storage_that_does_not_answer_is_a_hold_never_a_quarantine() -> None:
    s = floci_settings()
    s.s3_endpoint_url = "http://127.0.0.1:1"
    closed = await open_s3(s)
    try:
        key = f"tenants/{TENANT}/documents/{uuid.uuid4()}"
        with pytest.raises(SourceHold) as e:
            await collect(
                read_source(closed, CollectSealedUnverified(), SOURCE_BUCKET, ref_for(key, "v", 1))
            )
        assert e.value.reason is HoldReason.SOURCE_THROTTLED
    finally:
        await closed.aclose()


def _error(code: str, status: int) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": "secret key text"},
         "ResponseMetadata": {"HTTPStatusCode": status}},
        "GetObject",
    )  # fmt: skip


@pytest.mark.parametrize(
    ("code", "status", "kind"),
    [
        ("AccessDenied", 403, "ObjectGone"), ("NoSuchKey", 404, "ObjectGone"),
        ("NoSuchVersion", 404, "ObjectGone"), ("404", 404, "ObjectGone"),
        ("SlowDown", 503, "ObjectUnavailable"), ("InternalError", 500, "ObjectUnavailable"),
        ("ServiceUnavailable", 503, "ObjectUnavailable"), ("Throttling", 400, "ObjectUnavailable"),
        ("BadGateway", 502, "ObjectUnavailable"), ("TooManyRequests", 429, "ObjectUnavailable"),
        ("InvalidArgument", 400, "ObjectFailure"),
    ],
)  # fmt: skip
def test_the_mapping_of_storage_errors_and_it_copies_no_text(
    code: str, status: int, kind: str
) -> None:
    """403 is not producible on floci (it checks no policy); the mapping is tested as a function."""
    out = _classify(_error(code, status))
    assert type(out).__name__ == kind
    assert "secret" not in str(out) and out.__cause__ is None


def test_a_timeout_and_a_reset_are_unavailable() -> None:
    assert type(_classify(TimeoutError())).__name__ == "ObjectUnavailable"
    assert type(_classify(ConnectionResetError())).__name__ == "ObjectUnavailable"
    assert type(_classify(ValueError("x"))).__name__ == "ObjectFailure"
