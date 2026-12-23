"""Reading Tender's source object (LLD 7.1.4 checks 1, 6 and 7, 7.3): the read and the one seam.

Built here: the ``object_key`` prefix check before any storage call, the ``HEAD`` length rule
before any read, the read of one object version, the mapping of storage errors and of the
decryptor's refusals to a hold or a quarantine. The key unwrap and the verifying decrypt stream
(parts, nonces, the end-of-stream size and SHA-256) are Platform's ``platform-encryption`` library
behind ``SourceDecryptor`` (``infrastructure.decrypt``); this service carries no cipher code.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from ingestion.domain.intake_checks import STAGE, check_head_length, check_object_key
from ingestion.domain.reasons import Classified, HoldReason, QuarantineReason, classify


class ObjectGone(Exception):
    """The object, version or bucket is not there, or this role may not read it (404, 403)."""


class ObjectUnavailable(Exception):
    """Throttled, a 5xx, a timeout or no connection."""


class ObjectFailure(Exception):
    """Any other refusal by the storage."""


class SourceQuarantine(Exception):
    """The source is bad or the contract is broken: the stage quarantines with this triple."""

    def __init__(self, classified: Classified) -> None:
        super().__init__(f"{classified.reason.value}/{classified.cause}")
        self.classified = classified


class SourceHold(Exception):
    """A dependency is down or busy: the stage holds with this reason, never a quarantine."""

    def __init__(self, reason: HoldReason) -> None:
        super().__init__(reason.value)
        self.reason = reason


class DecryptFailure(Exception):
    """The source cannot be decrypted or does not match its event: the decryptor's quarantine.

    ``cause`` is a cause of ``reason`` in LLD 22.2. The stage is the caller's, so ``read_source``
    adds it. Carries no text of the library, the key or the object.
    """

    def __init__(self, reason: QuarantineReason, cause: str) -> None:
        super().__init__(f"{reason.value}/{cause}")
        self.reason, self.cause = reason, cause


@dataclass(frozen=True)
class SourceRef:
    """What a read needs from the event or the row: ids, references and the wrapped key only."""

    tenant_id: UUID
    document_version_id: UUID
    event_id: UUID
    object_key: str
    object_version_id: str
    wrapped_data_key: str
    size_bytes: int
    sha256: str
    correlation_id: str


class ObjectStore(Protocol):
    """Read one version of an object (the S3 adapter)."""

    async def head_length(self, bucket: str, key: str, version_id: str) -> int:
        """``ContentLength`` of the version. Raises ``ObjectGone``, ``ObjectUnavailable``."""
        ...

    def stream(self, bucket: str, key: str, version_id: str) -> AsyncIterator[bytes]:
        """The sealed bytes of the version, in chunks. Raises the same errors."""
        ...


class SourceDecryptor(Protocol):
    """Unwrap the key and decrypt the sealed stream, verifying it (LLD 7.1.4 checks 6 and 7).

    Yields plaintext parts, each already authenticated; the last is withheld until the byte count
    equals ``ref.size_bytes`` and the SHA-256 equals ``ref.sha256``. Raises ``DecryptFailure``
    (``size_mismatch``, ``plaintext_hash_mismatch``, ``source_decrypt_failed``,
    ``key_row_id_invalid``) or ``SourceHold`` (key service down or refusing us) otherwise. Whatever
    was yielded before an exception is unverified and the caller discards it (SEC-18). The plain
    key never leaves it (DEP-7). A caller that stops early closes the iterator (``aclosing``), which
    erases the key.
    """

    def plaintext(self, ref: SourceRef, sealed: AsyncIterator[bytes]) -> AsyncGenerator[bytes]:
        """The verified plaintext parts."""
        ...


def _quarantine(reason: QuarantineReason, cause: str | None, stage: str) -> SourceQuarantine:
    return SourceQuarantine(classify(reason.value, stage, cause))


async def read_source(
    store: ObjectStore,
    decryptor: SourceDecryptor,
    bucket: str,
    ref: SourceRef,
    *,
    stage: str = STAGE,
) -> AsyncGenerator[bytes]:
    """The verified plaintext of the source object, part by part; never the whole file at once.

    Parts arrive before the whole-object size and SHA-256 are checked: consume to the end and
    discard everything on any exception (SEC-18). Wrap the call in ``contextlib.aclosing`` so a
    caller that stops early erases the data key at once.

    Order (LLD 7.1.4): the key prefix (no storage call yet), the ``HEAD`` length against
    ``size_bytes`` (before any read), then the stream, handed to the decryptor.
    """
    key_check = check_object_key(ref.tenant_id, ref.object_key)
    if key_check.failure is not None:
        raise SourceQuarantine(key_check.failure)
    if ref.size_bytes < 0:
        raise _quarantine(QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch", stage)
    try:
        length = await store.head_length(bucket, ref.object_key, ref.object_version_id)
    except ObjectGone:
        raise _quarantine(QuarantineReason.STAGE_FAILURE, "source_unavailable", stage) from None
    except ObjectUnavailable:
        raise SourceHold(HoldReason.SOURCE_THROTTLED) from None
    except ObjectFailure:
        raise SourceHold(HoldReason.UNCLASSIFIED) from None
    length_check = check_head_length(ref.size_bytes, length)
    if length_check.failure is not None:
        raise SourceQuarantine(length_check.failure)
    try:
        async with aclosing(
            decryptor.plaintext(ref, store.stream(bucket, ref.object_key, ref.object_version_id))
        ) as parts:
            async for part in parts:
                yield part
    except DecryptFailure as refused:
        raise _quarantine(refused.reason, refused.cause, stage) from None
    except ObjectGone:
        raise _quarantine(QuarantineReason.STAGE_FAILURE, "source_unavailable", stage) from None
    except ObjectUnavailable:
        raise SourceHold(HoldReason.SOURCE_THROTTLED) from None
    except ObjectFailure:
        raise SourceHold(HoldReason.UNCLASSIFIED) from None
