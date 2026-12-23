"""The decrypt seam without a network: the error mapping, the stream adapter and the settings.

The decrypt itself (real OpenBao, floci, objects written by the library) is
``tests/integration/test_decrypt.py``.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import certifi
import pytest
from platform_encryption import errors, transit
from platform_encryption.keys import Purpose

from ingestion.application.source import DecryptFailure, SourceHold
from ingestion.domain.reasons import HoldReason
from ingestion.infrastructure.config import ConfigError, Settings
from ingestion.infrastructure.decrypt import (
    PlatformDecryptor,
    _Sealed,
    classify,
    open_decryptor,
)

R = errors.Reason


def test_each_library_reason_has_the_class_the_lld_gives_it() -> None:
    cases = {
        R.ENGINE_UNAVAILABLE: HoldReason.KEY_SERVICE_UNAVAILABLE,
        R.TIMEOUT: HoldReason.KEY_SERVICE_UNAVAILABLE,
        R.ACCESS_DENIED: HoldReason.KEY_ACCESS_DENIED,
        # not the document's fault and not in LLD 22.3's wording: the hold that alerts at once
        R.PROTOCOL_ERROR: HoldReason.UNCLASSIFIED,
        R.KEY_MISCONFIGURED: HoldReason.UNCLASSIFIED,
        R.CANCELED: HoldReason.UNCLASSIFIED,
    }
    for reason, hold in cases.items():
        err = errors.EncryptionUnavailableError(reason=reason)
        out = classify(err)
        assert isinstance(out, SourceHold) and out.reason is hold
        # a retry of a refused credential cannot help: only these two are the library's "retry"
        assert errors.retryable(err) == (hold is HoldReason.KEY_SERVICE_UNAVAILABLE)
    for quarantined in (errors.KeyMissingError(), errors.ContextMismatchError()):
        out = classify(quarantined)
        assert isinstance(out, DecryptFailure) and out.cause == "source_decrypt_failed"
    out = classify(errors.InvalidInputError())  # a kind this code does not map: a defect, alerts
    assert isinstance(out, SourceHold) and out.reason is HoldReason.UNCLASSIFIED


def test_a_tamper_is_a_decrypt_failure_unless_the_end_of_the_stream_says_which_check_failed() -> (
    None
):
    plain = classify(errors.TamperedError("sealed part failed authentication"))
    assert isinstance(plain, DecryptFailure) and plain.cause == "source_decrypt_failed"
    assert classify(errors.TamperedError("something the library words new")).cause == (
        "source_decrypt_failed"  # an unknown text is a plain tamper: still a quarantine
    )  # type: ignore[union-attr]
    digest = classify(errors.TamperedError("object does not match the trusted size or digest"))
    assert isinstance(digest, DecryptFailure) and digest.cause == "plaintext_hash_mismatch"
    for text in (
        "object is shorter than expected",
        "sealed part is longer than expected",
        "object has bytes after the last part",
    ):
        out = classify(errors.TamperedError(text))
        assert isinstance(out, DecryptFailure) and out.cause == "size_mismatch"


async def chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for p in parts:
        yield p


async def test_the_stream_adapter_serves_exactly_what_was_asked_across_chunk_edges() -> None:
    s = _Sealed(chunks(b"abc", b"", b"defgh", b"i"))
    got = [await s.read(2), await s.read(5), await s.read(1), await s.read(10), await s.read(10)]
    assert got == [b"ab", b"c", b"d", b"efgh", b"i"]  # a read never joins two chunks
    assert await s.read(4) == b"" and await s.read(4) == b""  # the end stays the end


async def test_the_stream_adapter_closes_the_storage_stream_and_accepts_one_with_no_close() -> None:
    closed: list[bool] = []

    async def source() -> AsyncIterator[bytes]:
        try:
            yield b"x"
            yield b"y"
        finally:
            closed.append(True)

    s = _Sealed(source())
    assert await s.read(1) == b"x"
    await s.aclose()
    assert closed == [True]

    class Plain:
        def __aiter__(self) -> Plain:
            return self

        async def __anext__(self) -> bytes:
            raise StopAsyncIteration

    await _Sealed(Plain()).aclose()  # no ``aclose`` on it: nothing to do


def settings(**over: object) -> Settings:
    return Settings(_env_file=None, **over)  # type: ignore[call-arg]


async def test_no_address_is_a_refusal_to_build_not_a_silent_skip() -> None:
    with pytest.raises(ConfigError, match="OPENBAO_ADDR"):
        open_decryptor(settings(environment="local"))


async def test_the_library_refuses_a_plain_address_outside_a_local_environment() -> None:
    """``dev`` is not local to the library: only ``local`` takes ``http://`` and a token file."""
    for env in ("dev", "test"):  # the two that Settings lets start with no other address
        with pytest.raises(errors.ConfigError):
            open_decryptor(
                settings(environment=env, openbao_addr="http://bao:8200", openbao_auth_role="r")
            )
    with pytest.raises(errors.ConfigError):  # a certificate with no CA file named
        open_decryptor(
            settings(environment="dev", openbao_addr="https://bao:8200", openbao_auth_role="r")
        )


async def test_it_builds_for_https_with_a_ca_and_a_role_and_for_a_local_token_file(
    tmp_path: Path,
) -> None:
    ca = Path(certifi.where())  # a real bundle of CA certificates, which the library parses
    token = tmp_path / "token"
    token.write_text("t")
    token.chmod(0o600)
    built = [
        open_decryptor(
            settings(
                environment="dev",
                openbao_addr="https://bao.internal:8200",
                openbao_auth_role="ingestion",
                openbao_ca_file=str(ca),
            )  # fmt: skip
        ),
        open_decryptor(
            settings(
                environment="local",
                openbao_addr="http://127.0.0.1:1",
                openbao_token_file=str(token),
            )  # fmt: skip
        ),
    ]
    for d in built:
        assert isinstance(d, PlatformDecryptor)
        await d.aclose()


def test_the_defaults_name_the_documents_key_and_the_librarys_own_variables() -> None:
    s = settings(environment="local")
    assert s.transit_mount == "transit"
    assert s.transit_document_key_template == "tender-document-{tenant_id}"
    assert (s.openbao_addr, s.openbao_ca_file, s.openbao_auth_role, s.openbao_token_file) == (
        None, None, None, None,
    )  # fmt: skip
    assert s.key_service_timeout_s == 5
    from platform_encryption.config import from_lookup

    env = {
        "OPENBAO_ADDR": "https://bao.internal:8200", "OPENBAO_AUTH_ROLE": "ingestion",
        "OPENBAO_CA_FILE": "/etc/ca.pem", "TRANSIT_MOUNT": "transit",
        "TRANSIT_DOCUMENT_KEY_TEMPLATE": s.transit_document_key_template,
    }  # fmt: skip
    assert set(from_lookup(env.get).key_templates) == {Purpose.DOCUMENTS}
    assert set(env) | {"OPENBAO_TOKEN_FILE"} <= {n.upper() for n in Settings.model_fields}


def test_the_old_key_service_settings_are_gone() -> None:
    gone = {"key_service_base_url", "key_service_token", "key_service_key_name"}
    assert not gone & set(Settings.model_fields)


async def test_a_client_built_here_has_no_destructive_call() -> None:
    """The library pins its method set; ours adds nothing to it (decrypt only is Platform's policy)."""
    client = transit.new_async_client(
        transit.Config(
            addr="http://127.0.0.1:1",
            mount="transit",
            environment="local",
            key_templates={Purpose.DOCUMENTS: "tender-document-{tenant_id}"},
            auth_role="ingestion",
        )  # fmt: skip
    )
    names = {n for n in dir(client) if not n.startswith("_")}
    assert not {n for n in names if "destroy" in n or "delete" in n or "rotate" in n}
    await client.aclose()
