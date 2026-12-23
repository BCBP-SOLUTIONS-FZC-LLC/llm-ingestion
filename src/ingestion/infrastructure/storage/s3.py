"""S3 (LLD 4.6, 7.3, 8.2, 8.6): the AWS SDK is imported only under ``infrastructure.storage``.

One client per process. Every call maps the SDK's errors to three outcomes and never carries the
SDK's message or a request id on (they can name a key or a version): ``S3Gone`` (not there, or
this role may not read it: ``404``, ``403``), ``S3Unavailable`` (throttled, a ``5xx``, a timeout,
no connection: a hold, never a quarantine, LLD 7.1.4) and ``S3Failure`` (anything else, an alert).
The endpoint is the platform's; an emulator's address is a local setting that
``Settings`` refuses outside local, dev and test.
"""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator, Awaitable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import aioboto3
from aiobotocore.config import AioConfig
from botocore.exceptions import BotoCoreError, ClientError

from ingestion.application.source import ObjectFailure, ObjectGone, ObjectUnavailable
from ingestion.infrastructure.config import Settings

CHUNK_BYTES = 1 << 20  # what one read of a stream pulls; a sealed part is assembled from these
_GONE_STATUS = {403, 404}
_GONE_CODES = {"NoSuchKey", "NoSuchVersion", "NoSuchBucket", "AccessDenied", "404", "403"}
_BUSY_CODES = {
    "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded",
    "RequestTimeout", "ServiceUnavailable", "InternalError", "429", "500", "502", "503", "504",
}  # fmt: skip


S3Error = (ObjectGone, ObjectUnavailable, ObjectFailure)
# The text of each is fixed: never the SDK's message, which can name a key or a version (INT-8).
S3Gone, S3Unavailable, S3Failure = ObjectGone, ObjectUnavailable, ObjectFailure


def _classify(exc: BaseException) -> ObjectGone | ObjectUnavailable | ObjectFailure:
    """Map an SDK exception without copying its text."""
    if isinstance(exc, ClientError):
        code = str(exc.response.get("Error", {}).get("Code", ""))
        status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
        if status in _GONE_STATUS or code in _GONE_CODES:
            return S3Gone("the object is not readable")
        if status >= 500 or status == 429 or code in _BUSY_CODES:
            return S3Unavailable("the storage is busy or down")
        return S3Failure("the storage refused the request")
    if isinstance(exc, BotoCoreError | TimeoutError | OSError):  # connection, read timeout, reset
        return S3Unavailable("the storage is busy or down")
    return S3Failure("the storage failed")


async def _guard[T](call: Awaitable[T]) -> T:
    try:
        return await call
    except S3Error:
        raise
    except Exception as exc:
        raise _classify(exc) from None  # `from None`: no SDK text or chain reaches a log


@dataclass(frozen=True)
class ObjectVersion:
    """One entry of a version listing: an object version or a delete marker."""

    key: str
    version_id: str
    marker: bool
    latest: bool = False


class S3Store:
    """The calls the service makes on S3. ``client`` is an open aioboto3 S3 client."""

    def __init__(self, client: Any, stack: AsyncExitStack | None = None) -> None:
        """``stack`` closes the client; ``None`` leaves it to the caller."""
        self._c, self._stack = client, stack

    async def aclose(self) -> None:
        """Close the client when this object opened it."""
        if self._stack is not None:
            await self._stack.aclose()

    async def head_length(self, bucket: str, key: str, version_id: str) -> int:
        """``ContentLength`` of one version of an object."""
        r = await _guard(self._c.head_object(Bucket=bucket, Key=key, VersionId=version_id))
        return int(r["ContentLength"])

    async def stream(self, bucket: str, key: str, version_id: str) -> AsyncIterator[bytes]:
        """The body of one version, in chunks; a broken stream is ``S3Unavailable``."""
        r = await _guard(self._c.get_object(Bucket=bucket, Key=key, VersionId=version_id))
        body = r["Body"]
        try:
            async for chunk in body.iter_chunks(CHUNK_BYTES):
                yield chunk
        except S3Error:
            raise
        except Exception as exc:
            raise _classify(exc) from None
        finally:
            body.close()

    async def get_bytes(self, bucket: str, key: str, version_id: str | None = None) -> bytes:
        """A small object (the ledger's JSON); the latest version unless one is named."""
        args: dict[str, str] = {"Bucket": bucket, "Key": key}
        if version_id:
            args["VersionId"] = version_id
        r = await _guard(self._c.get_object(**args))
        try:
            return bytes(await _guard(r["Body"].read()))
        finally:
            r["Body"].close()

    async def put(
        self,
        bucket: str,
        key: str,
        body: bytes,
        *,
        lock_mode: str | None = None,
        retain_days: int = 0,
    ) -> str:
        """Write one object; returns its version id. With ``lock_mode`` the version is locked."""
        args: dict[str, Any] = {
            "Bucket": bucket, "Key": key, "Body": body, "ContentType": "application/json",
            "ChecksumAlgorithm": "SHA256",
        }  # fmt: skip
        if lock_mode:
            args["ObjectLockMode"] = lock_mode
            args["ObjectLockRetainUntilDate"] = datetime.now(UTC) + timedelta(days=retain_days)
        r = await _guard(self._c.put_object(**args))
        return str(r.get("VersionId", ""))

    async def list_versions(self, bucket: str, prefix: str) -> list[ObjectVersion]:
        """Every object version and delete marker under ``prefix`` (LLD 8.5: both are erased)."""
        out: list[ObjectVersion] = []
        token: dict[str, str] = {}
        while True:
            r = await _guard(self._c.list_object_versions(Bucket=bucket, Prefix=prefix, **token))
            out += [
                ObjectVersion(v["Key"], v["VersionId"], False, bool(v.get("IsLatest")))
                for v in r.get("Versions", [])
            ]
            out += [
                ObjectVersion(m["Key"], m["VersionId"], True, bool(m.get("IsLatest")))
                for m in r.get("DeleteMarkers", [])
            ]
            if not r.get("IsTruncated"):
                return out
            token = {
                "KeyMarker": r["NextKeyMarker"],
                "VersionIdMarker": r.get("NextVersionIdMarker", ""),
            }

    async def delete_versions(self, bucket: str, items: list[ObjectVersion]) -> int:
        """Delete named versions (and markers) in batches of 1,000; returns how many went."""
        done = 0
        for i in range(0, len(items), 1000):
            batch = items[i : i + 1000]
            r = await _guard(
                self._c.delete_objects(
                    Bucket=bucket,
                    Delete={
                        "Objects": [{"Key": v.key, "VersionId": v.version_id} for v in batch],
                        "Quiet": False,
                    },
                )
            )
            if r.get("Errors"):
                raise S3Failure("the storage refused a delete")
            done += len(r.get("Deleted", []))
        return done

    async def lock_of(
        self, bucket: str, key: str, version_id: str
    ) -> tuple[str | None, datetime | None]:
        """The Object Lock mode and retain-until of one version (what the ledger test reads)."""
        r = await _guard(self._c.head_object(Bucket=bucket, Key=key, VersionId=version_id))
        return r.get("ObjectLockMode"), r.get("ObjectLockRetainUntilDate")


def sha256_hex(data: bytes) -> str:
    """The checksum written with a ledger object, so a reader can tell it is whole."""
    return hashlib.sha256(data).hexdigest()


async def open_s3(settings: Settings) -> S3Store:
    """Open the client from settings: the SDK's default credential chain, no secret setting."""
    config = AioConfig(
        retries={"max_attempts": 3, "mode": "standard"},  # call.retries 3 (LLD 16)
        connect_timeout=5,
        read_timeout=settings.s3_timeout_s,
        s3={"addressing_style": "path"} if settings.s3_endpoint_url else {},
    )
    stack = AsyncExitStack()
    client = await stack.enter_async_context(
        aioboto3.Session(region_name=settings.aws_region).client(
            "s3", endpoint_url=settings.s3_endpoint_url, config=config
        )
    )
    return S3Store(client, stack)
