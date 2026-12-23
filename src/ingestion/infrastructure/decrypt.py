"""The key unwrap and the verifying decrypt of a source object, through Platform's library.

``platform-encryption`` (``transit.AsyncClient``, ``envelope.aunwrap``, ``envelope.AsyncReader``)
does every cryptographic step: the key service call, the parts, the nonces, the tags, the end of
stream size and SHA-256. This module carries no cipher or hash code (DEP-11): it builds the binding
from the event, hands the sealed stream to the library's reader, and maps the library's errors to
this service's holds and quarantines (LLD 7.1.4 checks 6 and 7, 22.2, 22.3). The wrapped key is the
event's, never the object's metadata copy (Platform's rule R4): ``SourceRef`` has no other.

Never in a log or an exception: a key, a wrapped key, a token, a context, a body of the key service.
The one audit line per key service call is ``key_unwrap`` (LLD 14.3; Platform's PE-OQ-11).
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator, Mapping

from fastapicommon.logging import get_logger
from fastapicommon.logging.sanitize import sanitize_fields, sanitize_log_value
from platform_encryption import envelope, errors, transit
from platform_encryption.init_metrics import init_metrics
from platform_encryption.keys import Binding, Purpose, WrappedKey

from ingestion.application.source import DecryptFailure, SourceHold, SourceRef
from ingestion.domain.key_context import (
    KEY_ROW_ID_CAUSE,
    TABLE,
    KeyContextError,
    key_row_id,
    key_version_of,
)
from ingestion.domain.reasons import HoldReason, QuarantineReason
from ingestion.infrastructure.config import ConfigError, Settings

log = get_logger(__name__)

READ_BYTES = 1 << 20  # what one ``read`` of the verifying reader asks for
KEY_RETRIES = 3  # call.retries: a design default for the key service too (LLD 16)

# The reader's own wording for what fails at the end of the stream or on a stream of the wrong
# length. The library has one error kind for all of them (``tampered``) and no machine-readable
# detail, so this is the only place the text is read: an unknown text is a plain tamper
# (``source_decrypt_failed``, a quarantine either way). Each string is produced by a real object in
# ``tests/integration/test_decrypt.py``, so a changed wording fails there when the library is
# upgraded (docs/open-items/platform.md).
_DIGEST_FAILED = "object does not match the trusted size or digest"
_LENGTH_FAILED = (
    "object is shorter than expected",
    "sealed part is longer than expected",
    "object has bytes after the last part",
)

_UNWRAP_HOLDS = {
    errors.Reason.ENGINE_UNAVAILABLE: HoldReason.KEY_SERVICE_UNAVAILABLE,
    errors.Reason.TIMEOUT: HoldReason.KEY_SERVICE_UNAVAILABLE,
    # Our own credential is refused (a kill-switch, a policy edit, an expired entitlement): the
    # document waits, exempt from the liveness bound, and alerts at once (ID-36).
    errors.Reason.ACCESS_DENIED: HoldReason.KEY_ACCESS_DENIED,
}


def _decrypt_failed() -> DecryptFailure:
    return DecryptFailure(QuarantineReason.STAGE_FAILURE, "source_decrypt_failed")


def classify(err: errors.EncryptionError) -> DecryptFailure | SourceHold:
    """The hold or the quarantine for one error of the library (LLD 7.1.4 checks 6 and 7).

    ``engine_unavailable``, ``timeout``: hold ``key_service_unavailable`` (bounded by the liveness
    bound). ``access_denied``: hold ``key_access_denied``. ``protocol_error``, ``key_misconfigured``
    and ``canceled`` are not the document's fault and not in LLD 22.3's wording: hold
    ``unclassified``, which alerts at once. A key that is gone, a context that does not match, a
    wrapped key or a part that fails its tag: quarantine ``source_decrypt_failed``. A final size or
    digest that is wrong: ``input_contract_violation``.
    """
    if isinstance(err, errors.EncryptionUnavailableError):
        return SourceHold(_UNWRAP_HOLDS.get(err.reason, HoldReason.UNCLASSIFIED))
    if isinstance(err, errors.TamperedError):
        text = str(err)
        if text == _DIGEST_FAILED:
            return DecryptFailure(
                QuarantineReason.INPUT_CONTRACT_VIOLATION, "plaintext_hash_mismatch"
            )
        if text in _LENGTH_FAILED:
            return DecryptFailure(QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")
        return _decrypt_failed()
    if isinstance(err, errors.KeyMissingError | errors.ContextMismatchError):
        return _decrypt_failed()
    return SourceHold(HoldReason.UNCLASSIFIED)  # a kind this code does not know


class _Sealed:
    """``await read(n)`` over the storage's chunks: what the library's reader asks of a stream."""

    def __init__(self, chunks: AsyncIterator[bytes]) -> None:
        self._chunks = chunks
        self._buffer = b""

    async def read(self, n: int, /) -> bytes:
        """Up to ``n`` bytes; ``b""`` only at the end of the object."""
        while not self._buffer:
            try:
                self._buffer = await anext(self._chunks)
            except StopAsyncIteration:
                return b""
        out, self._buffer = self._buffer[:n], self._buffer[n:]
        return out

    async def aclose(self) -> None:
        """Close the storage stream (its response body) when it can be closed."""
        close = getattr(self._chunks, "aclose", None)
        if close is not None:
            await close()


class PlatformDecryptor:
    """``SourceDecryptor`` over a ``platform_encryption`` transit client (decrypt only)."""

    def __init__(self, client: transit.AsyncClient) -> None:
        """One client per process and event loop; ``aclose`` closes it."""
        self._client = client

    async def aclose(self) -> None:
        """Close the key service client, which forgets its token."""
        await self._client.aclose()

    @staticmethod
    def _inputs(ref: SourceRef) -> tuple[Binding, envelope.Expect]:
        """The key binding and the trusted size and digest, or the event's contract breach."""
        try:
            binding = Binding(ref.tenant_id, Purpose.DOCUMENTS, TABLE, key_row_id(ref.object_key))
        except KeyContextError, errors.InvalidInputError:  # a zero id is no key row either
            raise DecryptFailure(
                QuarantineReason.INPUT_CONTRACT_VIOLATION, KEY_ROW_ID_CAUSE
            ) from None
        try:
            return binding, envelope.Expect(ref.size_bytes, bytes.fromhex(ref.sha256))
        except ValueError, errors.InvalidInputError:  # not 32 bytes of hex; a negative size
            cause = "size_mismatch" if ref.size_bytes < 0 else "plaintext_hash_mismatch"
            raise DecryptFailure(QuarantineReason.INPUT_CONTRACT_VIOLATION, cause) from None

    async def _unwrap(self, ref: SourceRef, binding: Binding) -> envelope.DataKey:
        """One key service call, one audit line, and the library's error as a hold or quarantine."""
        audit: dict[str, object] = {
            "tenant_id": str(ref.tenant_id),
            "document_version_id": str(ref.document_version_id),
            "key_row_id": str(binding.row),
            "purpose": binding.purpose.value,
            "key_version": key_version_of(ref.wrapped_data_key) or "unknown",
            "event_id": str(ref.event_id),
            "correlation_id": sanitize_log_value(ref.correlation_id),
        }
        try:
            key = await envelope.aunwrap(self._client, binding, WrappedKey(ref.wrapped_data_key))
        except errors.EncryptionError as err:
            unavailable = isinstance(err, errors.EncryptionUnavailableError)
            _audit(audit, "unavailable" if unavailable else "refused", errors.reason_of(err).value)
            raise classify(err) from None
        _audit(audit, "unwrapped", "")
        return key

    async def plaintext(
        self, ref: SourceRef, sealed: AsyncIterator[bytes]
    ) -> AsyncGenerator[bytes]:
        """The verified plaintext of ``sealed``, 1 MiB at a time (``SourceDecryptor``).

        The library's reader holds a few 8 MiB parts at a time (budget about 32 MiB per concurrent
        decrypt), never the object. The key is erased on every path, including a caller that
        stops early and closes this generator.
        """
        source = _Sealed(sealed)
        try:
            binding, expect = self._inputs(ref)
            with await self._unwrap(ref, binding) as key:
                reader = envelope.AsyncReader(key, source, expect)
                try:
                    while chunk := await reader.read(READ_BYTES):
                        yield chunk
                    if not reader.verified:  # pragma: no cover - the reader raises on any mismatch
                        raise _decrypt_failed()
                except errors.EncryptionError as err:
                    raise classify(err) from None
                finally:
                    reader.close()
        finally:
            await source.aclose()


def _audit(fields: Mapping[str, object], outcome: str, detail: str) -> None:
    log.info("key_unwrap", **sanitize_fields({**fields, "outcome": outcome, "detail": detail}))


def open_decryptor(settings: Settings) -> PlatformDecryptor:
    """The decryptor named by ``settings``; call it inside the event loop that will use it.

    Registers the library's metrics first (``fastapicommon``'s metrics must already be started: the
    caller's process does that), so a process that builds a decryptor reports
    ``platform_encryption_*`` (the observability standard). A configuration the library refuses
    (``http://`` outside ``APP_ENV=local``, no CA file, no auth role) raises its ``ConfigError``.
    """
    if not settings.openbao_addr:
        raise ConfigError("OPENBAO_ADDR is required to decrypt a source object")
    for warning in init_metrics():
        log.warning("platform_encryption_metric_not_registered", metric=warning.metric)
    config = transit.Config(
        addr=settings.openbao_addr,
        mount=settings.transit_mount,
        key_templates={Purpose.DOCUMENTS: settings.transit_document_key_template},
        auth_role=settings.openbao_auth_role or "",
        ca_file=settings.openbao_ca_file or "",
        token_file=settings.openbao_token_file or "",
        environment=settings.environment or None,  # one source: ours, which is APP_ENV
        timeout=float(settings.key_service_timeout_s),
        retries=KEY_RETRIES,
    )
    return PlatformDecryptor(transit.new_async_client(config))
