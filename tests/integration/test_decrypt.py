"""A2.3, the decrypt: objects written by Platform's library into floci, read back through our
``PlatformDecryptor`` and the real dev OpenBao (checks 6 and 7 of LLD 7.1.4).

Real things: the compose OpenBao (dev mode) holds a derived ``aes256-gcm96`` key per tenant, the
client logs in with a decrypt-only token from a file (the library allows that only for
``APP_ENV=local``, so ``environment='local'`` is set on the client), floci holds the sealed
objects (Built only), and the library's own ``AsyncWriter`` made them (test only: production keeps
decrypt only). Faults are the real peer's (a key deleted, a token without the policy, a closed
port) or the real peer's answer with its body replaced on the way back. Platform's real identity,
policy and key are not tested (docs/open-items/platform.md).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
from fastapicommon.context import RequestContext, request_context_scope
from fastapicommon.context.models import CurrentUser
from platform_encryption import envelope, transit
from platform_encryption.keys import Binding, Purpose, WrappedKey
from platform_encryption.testing import load_golden
from structlog.testing import capture_logs

from ingestion.application.source import (
    DecryptFailure,
    ObjectFailure,
    ObjectGone,
    ObjectUnavailable,
    SourceHold,
    SourceQuarantine,
    SourceRef,
    read_source,
)
from ingestion.domain.intake_checks import PART_BYTES
from ingestion.domain.reasons import HoldReason, QuarantineReason
from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.decrypt import PlatformDecryptor, open_decryptor
from ingestion.infrastructure.storage.s3 import S3Store
from tests import support_encryption as enc
from tests.support_floci import SOURCE_BUCKET
from tests.support_tender_object import OPENBAO_URL

pytestmark = pytest.mark.integration
GOLDEN = Path(__file__).parents[1] / "data" / "platform-encryption-golden" / "v1"


def plain(n: int) -> bytes:
    """The golden set's plaintext rule: ``byte[i] = (i * 131 + 7) mod 256``."""
    return bytes((i * 131 + 7) % 256 for i in range(n))


async def feed(body: bytes, chunk: int = PART_BYTES // 8) -> AsyncIterator[bytes]:
    """The sealed bytes as the storage adapter hands them over: 1 MiB chunks."""
    for i in range(0, len(body), chunk):
        yield body[i : i + chunk]


async def collect(it: AsyncIterator[bytes]) -> bytes:
    return b"".join([p async for p in it])


@pytest.fixture(scope="module")
def tenant() -> UUID:
    t = uuid4()
    enc.make_tenant_key(t)
    return t


@pytest.fixture(scope="module")
async def writer(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[transit.AsyncClient]:
    """The write side of the library, with the dev root token: set-up only."""
    token = enc.token_file(tmp_path_factory.mktemp("root"))
    client = transit.new_async_client(enc.config(token=token))
    yield client
    await client.aclose()


@pytest.fixture(scope="module")
async def decryptor(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[PlatformDecryptor]:
    """What the service builds: decrypt only, one token that may only ``decrypt`` on the document keys."""
    token = enc.token_file(tmp_path_factory.mktemp("ro"), enc.decrypt_only_policy())
    d = PlatformDecryptor(transit.new_async_client(enc.config(token=token)))
    yield d
    await d.aclose()


async def upload(s3: S3Store, o: enc.Sealed, body: bytes | None = None) -> SourceRef:
    version = await s3.put(SOURCE_BUCKET, o.object_key, o.body if body is None else body)
    return o.ref(object_version_id=version)


@pytest.mark.parametrize(
    "size", [0, 1, 100, PART_BYTES - 1, PART_BYTES, PART_BYTES + 1, 2 * PART_BYTES + 10]
)
async def test_objects_of_every_shape_come_back_as_they_were_written(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID, size: int
) -> None:
    """Empty (one 16-byte part), 1 byte, one part, exactly 8 MiB, 8 MiB plus 1, three parts."""
    o = await enc.seal(writer, plain(size), tenant)
    ref = await upload(s3, o)
    assert [len(p) for p in o.parts][:1] == [min(size, PART_BYTES) + 16]
    got = await collect(read_source(s3, decryptor, SOURCE_BUCKET, ref))
    assert got == o.plaintext and len(got) == size


async def test_the_plaintext_comes_in_pieces_never_the_whole_object(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(2 * PART_BYTES + 10), tenant)
    ref = await upload(s3, o)
    sizes = [len(p) async for p in read_source(s3, decryptor, SOURCE_BUCKET, ref)]
    assert max(sizes) <= 1 << 20 and sum(sizes) == len(o.plaintext)


async def test_a_dropped_last_part_is_refused_by_the_length_rule_before_any_read(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(PART_BYTES + 10), tenant)
    ref = await upload(s3, o, o.parts[0])
    with pytest.raises(SourceQuarantine) as e:
        await collect(read_source(s3, decryptor, SOURCE_BUCKET, ref))
    c = e.value.classified
    assert (c.reason, c.cause) == (QuarantineReason.INPUT_CONTRACT_VIOLATION, "size_mismatch")


def flip(body: bytes, at: int) -> bytes:
    return body[:at] + bytes([body[at] ^ 1]) + body[at + 1 :]


@pytest.mark.parametrize("where", ["first_byte", "tag_of_part_1", "inside_part_2", "tag_of_last"])
async def test_a_flipped_bit_fails_its_tag_and_the_version_is_quarantined(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID, where: str
) -> None:
    o = await enc.seal(writer, plain(PART_BYTES + 10), tenant)
    at = {"first_byte": 0, "tag_of_part_1": PART_BYTES + 5, "inside_part_2": PART_BYTES + 16 + 3,
          "tag_of_last": len(o.body) - 1}[where]  # fmt: skip
    ref = await upload(s3, o, flip(o.body, at))
    with pytest.raises(SourceQuarantine) as e:
        await collect(read_source(s3, decryptor, SOURCE_BUCKET, ref))
    c = e.value.classified
    assert (c.reason, c.cause) == (QuarantineReason.STAGE_FAILURE, "source_decrypt_failed")


async def test_parts_swapped_fail_their_tags(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(2 * PART_BYTES + 5), tenant)  # three parts; two are full
    p = o.parts
    ref = await upload(s3, o, p[1] + p[0] + p[2])
    with pytest.raises(SourceQuarantine) as e:
        await collect(read_source(s3, decryptor, SOURCE_BUCKET, ref))
    assert e.value.classified.cause == "source_decrypt_failed"


async def test_a_wrong_hash_in_the_event_is_a_contract_violation_found_at_the_end(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(PART_BYTES + 10), tenant)
    ref = await upload(s3, o)
    ref = SourceRef(**{**ref.__dict__, "sha256": hashlib.sha256(b"other").hexdigest()})
    got: list[bytes] = []
    with pytest.raises(SourceQuarantine) as e:
        async for part in read_source(s3, decryptor, SOURCE_BUCKET, ref):
            got.append(part)
    c = e.value.classified
    assert (c.reason, c.cause) == (
        QuarantineReason.INPUT_CONTRACT_VIOLATION,
        "plaintext_hash_mismatch",
    )
    assert len(b"".join(got)) < len(o.plaintext), "the last part is withheld until the hash matched"


async def test_a_wrong_size_in_the_event_is_refused_before_any_decrypt(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(100), tenant)
    ref = await upload(s3, o)
    for size in (99, 101, PART_BYTES + 100):
        bad = SourceRef(**{**ref.__dict__, "size_bytes": size})
        with pytest.raises(SourceQuarantine) as e:
            await collect(read_source(s3, decryptor, SOURCE_BUCKET, bad))
        assert e.value.classified.cause == "size_mismatch"


# --- the decryptor on its own: what the length rule would have caught, and the binding -----------


async def direct(d: PlatformDecryptor, o: enc.Sealed, body: bytes, **over: object) -> bytes:
    return await collect(d.plaintext(o.ref(**over), feed(body)))


async def refused(
    d: PlatformDecryptor, o: enc.Sealed, body: bytes, **over: object
) -> tuple[str, str]:
    with pytest.raises(DecryptFailure) as e:
        await direct(d, o, body, **over)
    return e.value.reason.value, e.value.cause


STAGE = QuarantineReason.STAGE_FAILURE.value
CONTRACT = QuarantineReason.INPUT_CONTRACT_VIOLATION.value


async def test_a_wrong_binding_is_a_failed_unwrap_whoever_is_wrong(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    """OpenBao answers "message authentication failed" for any wrong context: the library calls
    that ``tampered`` and keeps ``context_mismatch`` for a missing context (its LLD 7.3)."""
    o = await enc.seal(writer, plain(100), tenant)
    other_row = f"tenants/{tenant}/documents/{uuid4()}"
    assert await refused(decryptor, o, o.body, object_key=other_row) == (
        STAGE,
        "source_decrypt_failed",
    )
    wrong_table = await enc.seal(writer, plain(100), tenant, table="not_document_version")
    assert await refused(decryptor, wrong_table, wrong_table.body) == (
        STAGE,
        "source_decrypt_failed",
    )
    stranger = uuid4()  # a tenant whose key is there, and the wrapped key of another tenant
    enc.make_tenant_key(stranger)
    key = f"tenants/{stranger}/documents/{o.row}"
    assert await refused(decryptor, o, o.body, tenant_id=stranger, object_key=key) == (
        STAGE, "source_decrypt_failed",
    )  # fmt: skip
    nobody = uuid4()  # a tenant that has no key at all
    key = f"tenants/{nobody}/documents/{o.row}"
    assert await refused(decryptor, o, o.body, tenant_id=nobody, object_key=key) == (
        STAGE, "source_decrypt_failed",
    )  # fmt: skip


async def test_the_wrapped_key_is_the_events_and_a_bad_one_is_a_decrypt_failure(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    a = await enc.seal(writer, plain(100), tenant)
    b = await enc.seal(writer, plain(100), tenant)
    bad_keys = (b.wrapped_key, "vault:v1:AAAA", "not a wrapped key", "")
    for wrapped in bad_keys:
        assert await refused(decryptor, a, a.body, wrapped_data_key=wrapped) == (
            STAGE, "source_decrypt_failed",
        )  # fmt: skip


async def test_a_key_that_is_gone_is_a_decrypt_failure_not_a_hold(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor
) -> None:
    gone = uuid4()
    enc.make_tenant_key(gone)
    o = await enc.seal(writer, plain(100), gone)
    assert await direct(decryptor, o, o.body) == o.plaintext
    enc.drop_tenant_key(gone)  # Tender destroys a tenant's key (LLD 14.3)
    assert await refused(decryptor, o, o.body) == (STAGE, "source_decrypt_failed")


async def test_a_key_row_id_that_is_not_a_canonical_uuid_is_a_contract_violation(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(10), tenant)
    for last in (
        "not-a-uuid",
        str(o.row).upper(),
        o.row.hex,
        "00000000-0000-0000-0000-000000000000",
    ):
        key = f"tenants/{tenant}/documents/{last}"
        assert await refused(decryptor, o, o.body, object_key=key) == (
            CONTRACT,
            "key_row_id_invalid",
        )


async def test_an_event_whose_size_or_hash_cannot_be_a_size_or_hash_is_a_contract_violation(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    o = await enc.seal(writer, plain(10), tenant)
    assert await refused(decryptor, o, o.body, size_bytes=-1) == (CONTRACT, "size_mismatch")
    for sha in ("zz" * 32, "ab" * 31, "", "00" * 32):
        assert await refused(decryptor, o, o.body, sha256=sha) == (
            CONTRACT,
            "plaintext_hash_mismatch",
        )


async def test_a_stream_that_is_not_the_length_the_event_says_is_a_size_mismatch_or_a_tamper(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID
) -> None:
    """What the HEAD rule catches first in production: the library still refuses each one."""
    o = await enc.seal(writer, plain(PART_BYTES + 10), tenant)
    assert await refused(decryptor, o, o.body[:-5]) == (CONTRACT, "size_mismatch")  # truncated
    assert await refused(decryptor, o, o.parts[0]) == (CONTRACT, "size_mismatch")  # last part gone
    assert await refused(decryptor, o, o.body + b"x") == (CONTRACT, "size_mismatch")  # trailing
    assert await refused(decryptor, o, o.body + o.parts[0]) == (CONTRACT, "size_mismatch")
    assert await refused(decryptor, o, b"") == (CONTRACT, "size_mismatch")  # nothing at all
    small = await enc.seal(writer, plain(100), tenant)
    assert await refused(decryptor, small, small.body, size_bytes=101) == (
        CONTRACT,
        "size_mismatch",
    )
    assert await refused(decryptor, small, small.body, size_bytes=99) == (
        STAGE,
        "source_decrypt_failed",
    )


# --- the key service's own faults ------------------------------------------------------------------


async def held(d: PlatformDecryptor, o: enc.Sealed) -> HoldReason:
    with pytest.raises(SourceHold) as e:
        await direct(d, o, o.body)
    return e.value.reason


async def test_the_key_service_down_is_a_hold_that_the_liveness_bound_counts(
    writer: transit.AsyncClient, tenant: UUID, tmp_path: Path
) -> None:
    o = await enc.seal(writer, plain(100), tenant)
    down = PlatformDecryptor(
        transit.new_async_client(
            enc.config("http://127.0.0.1:9", enc.token_file(tmp_path), timeout=1.0)
        )
    )  # a closed port
    try:
        assert await held(down, o) is HoldReason.KEY_SERVICE_UNAVAILABLE
    finally:
        await down.aclose()


async def test_our_own_credential_refused_by_the_real_policy_is_key_access_denied(
    writer: transit.AsyncClient, tenant: UUID, tmp_path: Path
) -> None:
    """A real 403: the token's policy allows decrypt on other keys only (ID-36)."""
    o = await enc.seal(writer, plain(100), tenant)
    policy = enc.decrypt_only_policy("some-other-key-*")
    token = enc.token_file(tmp_path, policy)
    refused_client = PlatformDecryptor(transit.new_async_client(enc.config(token=token)))
    try:
        assert await held(refused_client, o) is HoldReason.KEY_ACCESS_DENIED
    finally:
        await refused_client.aclose()
    assert HoldReason.KEY_ACCESS_DENIED.value == "key_access_denied"


class Replace(httpx.AsyncBaseTransport):
    """The real OpenBao answers; the reply is replaced on the way back (fault injection)."""

    def __init__(self, status: int | None = None, body: bytes | None = None) -> None:
        self.real = httpx.AsyncHTTPTransport()
        self.status, self.body = status, body

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        r = await self.real.handle_async_request(request)
        await r.aread()
        return httpx.Response(
            self.status or r.status_code, content=self.body if self.body is not None else r.content,
            headers={"content-type": "application/json"},
        )  # fmt: skip


@pytest.mark.parametrize(
    ("status", "body", "hold"),
    [
        (200, b"<html>not json</html>", HoldReason.UNCLASSIFIED),  # an answer outside the contract
        (200, b'{"data": {"plaintext": "AAAA"}}', HoldReason.UNCLASSIFIED),
        (503, b'{"errors": ["busy"]}', HoldReason.KEY_SERVICE_UNAVAILABLE),
        (429, b'{"errors": ["slow down"]}', HoldReason.KEY_SERVICE_UNAVAILABLE),
        (400, b'{"errors": ["something new"]}', HoldReason.UNCLASSIFIED),  # never guessed
    ],
)
async def test_what_the_key_service_answers_badly_is_a_hold_never_a_quarantine(
    writer: transit.AsyncClient,
    tenant: UUID,
    tmp_path: Path,
    status: int,
    body: bytes,
    hold: HoldReason,
) -> None:
    o = await enc.seal(writer, plain(100), tenant)
    http = httpx.AsyncClient(transport=Replace(status, body))
    d = PlatformDecryptor(
        transit.new_async_client(enc.config(token=enc.token_file(tmp_path), http_client=http))
    )
    try:
        assert await held(d, o) is hold
    finally:
        await d.aclose()
        await http.aclose()


# --- the key never outlives the read, and never reaches a log --------------------------------------


@pytest.fixture
def keys(monkeypatch: pytest.MonkeyPatch) -> list[envelope.DataKey]:
    """Every data key the decryptor unwraps (the real call, watched)."""
    seen: list[envelope.DataKey] = []
    real = envelope.aunwrap

    async def watched(*a: object, **k: object) -> envelope.DataKey:
        key = await real(*a, **k)  # type: ignore[arg-type]
        seen.append(key)
        return key

    monkeypatch.setattr("ingestion.infrastructure.decrypt.envelope.aunwrap", watched)
    return seen


async def test_the_data_key_is_erased_when_the_read_succeeds_fails_or_is_abandoned(
    writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID,
    keys: list[envelope.DataKey],
) -> None:  # fmt: skip
    o = await enc.seal(writer, plain(2 * PART_BYTES + 5), tenant)
    await direct(decryptor, o, o.body)
    with pytest.raises(DecryptFailure):
        await direct(decryptor, o, flip(o.body, 10))
    stream = decryptor.plaintext(o.ref(), feed(o.body))
    first = await anext(stream)  # one piece of an 8 MiB part has come out
    assert first and not keys[2].closed
    await stream.aclose()  # the caller stops early (read_source closes it the same way)
    assert [k.closed for k in keys] == [True, True, True]
    task = asyncio.create_task(direct(decryptor, o, o.body))
    await asyncio.sleep(0)
    task.cancel()  # cancelled in the middle of a read
    with pytest.raises(asyncio.CancelledError):
        await task
    assert all(k.closed for k in keys)


async def test_no_key_token_or_wrapped_key_reaches_a_log_and_each_call_leaves_one_audit_line(
    writer: transit.AsyncClient,
    tenant: UUID,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    golden_row: tuple[UUID, str],
) -> None:
    caplog.set_level(logging.DEBUG)  # every logger, httpx and httpcore included
    token_path = enc.token_file(tmp_path, enc.decrypt_only_policy())
    token = token_path.read_text()
    o = await enc.seal(writer, plain(300), tenant)
    d = PlatformDecryptor(transit.new_async_client(enc.config(token=token_path)))
    version, event = uuid4(), uuid4()
    refs = [  # success, a refusal, an outage
        (d, o.ref(document_version_id=version, event_id=event)),
        (d, o.ref(document_version_id=version, event_id=event, wrapped_data_key="vault:v1:AAAA")),
    ]
    down = PlatformDecryptor(
        transit.new_async_client(enc.config("http://127.0.0.1:9", token_path, timeout=1.0))
    )
    refs.append((down, o.ref(document_version_id=version, event_id=event)))
    outcomes: list[str] = []
    row, wrapped = golden_row  # an object whose plain data key we know, so the scan can look for it
    golden = golden_ref(tenant, row, wrapped, plain(300))
    with capture_logs() as audit:
        await collect(d.plaintext(golden, feed(golden_body(300))))
        for client, ref in refs:
            try:
                await collect(client.plaintext(ref, feed(o.body)))
            except (DecryptFailure, SourceHold) as exc:
                outcomes += [repr(exc), str(exc)]
    await d.aclose()
    await down.aclose()
    lines = [e for e in audit if e["event"] == "key_unwrap"]
    assert [(e["outcome"], e["detail"]) for e in lines] == [
        ("unwrapped", ""), ("unwrapped", ""), ("refused", "tampered"),
        ("unavailable", "engine_unavailable"),
    ]  # fmt: skip
    assert lines[0]["key_row_id"] == str(row)
    for e in lines[1:]:
        assert e["tenant_id"] == str(tenant) and e["document_version_id"] == str(version)
        assert (e["key_row_id"], e["purpose"], e["event_id"]) == (
            str(o.row),
            "documents",
            str(event),
        )
        assert e["correlation_id"] == "corr-1"
        assert set(e) == {"event", "log_level", "tenant_id", "document_version_id", "key_row_id",
                          "purpose", "key_version", "event_id", "outcome", "detail",
                          "correlation_id"}  # fmt: skip
    assert [e["key_version"] for e in lines] == [1, 1, 1, 1]
    seen = "\n".join([caplog.text, repr(audit), *outcomes])
    # the scan sees the transport's own lines (the library turns httpx's request lines off)
    assert "httpcore" in caplog.text and "port=28200" in caplog.text
    for needle in (token, o.wrapped_key, o.wrapped_key.split(":")[2], wrapped, ROOT_PLAINTEXT_MARK):
        assert needle not in seen
    for needle in (  # the golden data key, in every form it could be printed
        GOLDEN_KEY.hex(),
        base64.b64encode(GOLDEN_KEY).decode(),
        base64.urlsafe_b64encode(GOLDEN_KEY).decode(),
        repr(GOLDEN_KEY),
        repr(bytearray(GOLDEN_KEY)),
    ):
        assert needle not in seen
    assert "X-Vault-Token" not in seen and "x-vault-token" not in seen.lower()


ROOT_PLAINTEXT_MARK = "ing-dev-root"  # the root token's text: nothing of the set-up may leak either


class Recorder(httpx.AsyncBaseTransport):
    def __init__(self) -> None:
        self.seen: list[httpx.Headers] = []
        self.real = httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request.headers)
        return await self.real.handle_async_request(request)


async def test_the_call_carries_no_identity_or_trace_header_even_inside_a_request_context(
    writer: transit.AsyncClient, tenant: UUID, tmp_path: Path
) -> None:
    """Platform's handoff (PE-OQ-13): the key service must not get the caller's identity headers."""
    o = await enc.seal(writer, plain(10), tenant)
    rec = Recorder()
    http = httpx.AsyncClient(transport=rec)
    d = PlatformDecryptor(
        transit.new_async_client(enc.config(token=enc.token_file(tmp_path), http_client=http))
    )
    ctx = RequestContext(
        request_id="req-1", correlation_id="corr-1",
        user=CurrentUser(user_id="u-1", tenant_id=str(tenant), roles=("admin",)),
    )  # fmt: skip
    try:
        with request_context_scope(ctx):
            assert await direct(d, o, o.body) == o.plaintext
    finally:
        await d.aclose()
        await http.aclose()
    leaks = {"x-user-id", "x-tenant-id", "x-tenant-roles", "x-request-id", "x-correlation-id"}
    sent = {k.lower() for h in rec.seen for k in h}
    assert rec.seen and not (leaks & sent) and "traceparent" not in sent
    assert "x-vault-token" in sent


async def test_the_decrypt_only_token_cannot_write_or_read_keys(
    tenant: UUID, tmp_path: Path
) -> None:
    """The least privilege Platform's guide gives Ingestion: no encrypt, no data key, no key reads."""
    token = enc.token_file(tmp_path, enc.decrypt_only_policy()).read_text()
    name = enc.key_name(tenant)
    for method, path in (("POST", "encrypt"), ("POST", "datakey/plaintext"), ("GET", "keys")):
        r = httpx.request(
            method, f"{OPENBAO_URL}/v1/transit/{path}/{name}", json={"plaintext": "AAAA"},
            headers={"X-Vault-Token": token},
        )  # fmt: skip
        assert r.status_code == 403, path


# --- Platform's golden set: bytes written by the Go library --------------------------------------


GOLDEN_KEY = bytes.fromhex(load_golden(GOLDEN, "objects")["data_key_hex"])


@pytest.fixture(scope="module")
async def golden_row(writer: transit.AsyncClient, tenant: UUID) -> tuple[UUID, str]:
    """The golden data key, wrapped by the real OpenBao for one binding (test only: ``encrypt``)."""
    row = uuid4()
    token = await writer.encrypt(
        Binding(tenant, Purpose.DOCUMENTS, "document_version", row), GOLDEN_KEY
    )
    return row, str(token)


def golden_ref(
    tenant: UUID, row: UUID, wrapped: str, plaintext: bytes, **over: object
) -> SourceRef:
    values: dict[str, object] = dict(
        tenant_id=tenant, document_version_id=uuid4(), event_id=uuid4(),
        object_key=f"tenants/{tenant}/documents/{row}", object_version_id="v",
        wrapped_data_key=wrapped, size_bytes=len(plaintext),
        sha256=hashlib.sha256(plaintext).hexdigest(), correlation_id="c",
    )  # fmt: skip
    return SourceRef(**(values | over))  # type: ignore[arg-type]


def golden_body(size: int) -> bytes:
    """The sealed object of ``plain(size)`` under the golden data key (one part: size < 8 MiB)."""
    with envelope.DataKey(bytearray(GOLDEN_KEY), WrappedKey("vault:v1:x"), 1) as key:
        return envelope.seal_part(key, 1, plain(size))


def golden_objects() -> list[dict[str, object]]:
    return list(load_golden(GOLDEN, "objects")["vectors"])


@pytest.mark.parametrize("v", golden_objects(), ids=lambda v: str(v["name"]))
async def test_the_go_librarys_bytes_open_through_our_decryptor(
    decryptor: PlatformDecryptor, tenant: UUID, golden_row: tuple[UUID, str], v: dict[str, object]
) -> None:
    """Short vectors carry the Go library's exact sealed bytes; the long ones are sealed by the Python
    library and must equal the Go bytes' SHA-256 and tag first. Both are then read by us."""
    row, wrapped = golden_row
    size = int(v["plaintext_size"])  # type: ignore[call-overload]
    pt = plain(size)
    parts = v["parts"]
    if all("sealed_hex" in p for p in parts):  # type: ignore[attr-defined]
        body = b"".join(bytes.fromhex(p["sealed_hex"]) for p in parts)  # type: ignore[index,attr-defined]
    else:
        sealed: list[bytes] = []
        with envelope.DataKey(bytearray(GOLDEN_KEY), WrappedKey("vault:v1:x"), 1) as key:
            for n in range(1, int(v["part_count"]) + 1):  # type: ignore[call-overload]
                chunk = pt[(n - 1) * PART_BYTES : n * PART_BYTES]
                sealed.append(envelope.seal_part(key, n, chunk))
        for p, got in zip(parts, sealed, strict=True):  # type: ignore[call-overload]
            assert hashlib.sha256(got).hexdigest() == p["sealed_sha256"]
            assert got[-16:].hex() == p["tag_hex"]
        body = b"".join(sealed)
    assert hashlib.sha256(body).hexdigest() == v["object_sha256"]
    got_pt = await collect(decryptor.plaintext(golden_ref(tenant, row, wrapped, pt), feed(body)))
    assert got_pt == pt and hashlib.sha256(got_pt).hexdigest() == v["plaintext_sha256"]


def golden_mutations() -> list[dict[str, object]]:
    return list(load_golden(GOLDEN, "truncation")["vectors"])


# What each of the Go library's mutations ends as here. Each is a tamper to the library; for us the
# stream that is the wrong length is a contract breach (the length rule catches it first) and a
# failed tag is a damaged source.
EXPECTED = {
    "none": None,
    "flip_tag": (STAGE, "source_decrypt_failed"),
    "flip_ciphertext": (STAGE, "source_decrypt_failed"),
    "swap_parts": (STAGE, "source_decrypt_failed"),
    "drop_part": (CONTRACT, "size_mismatch"),
    "drop_last_part": (CONTRACT, "size_mismatch"),
    "extra_part": (CONTRACT, "size_mismatch"),
    "trailing_byte": (CONTRACT, "size_mismatch"),
    "truncate_mid_part": (CONTRACT, "size_mismatch"),
    "short_final": (CONTRACT, "size_mismatch"),
    "wrong_size": None,  # +1 and -1 differ: see below
    "wrong_sha256": (CONTRACT, "plaintext_hash_mismatch"),
}


def mutate(parts: list[bytes], m: dict[str, int | str]) -> bytes:
    op = m["op"]
    p = list(parts)
    if op == "flip_tag":
        i = int(m["part"]) - 1
        p[i] = p[i][:-1] + bytes([p[i][-1] ^ 1])
    elif op == "flip_ciphertext":
        i = int(m["part"]) - 1
        p[i] = bytes([p[i][0] ^ 1]) + p[i][1:]
    elif op == "swap_parts":
        a, b = int(m["a"]) - 1, int(m["b"]) - 1
        p[a], p[b] = p[b], p[a]
    elif op == "drop_part":
        del p[int(m["part"]) - 1]
    elif op == "drop_last_part":
        p.pop()
    elif op == "extra_part":
        p.append(p[0])
    elif op == "trailing_byte":
        p[-1] += b"\x00"
    elif op == "truncate_mid_part":
        i = int(m["part"]) - 1
        p[i] = p[i][: len(p[i]) // 2]
    elif op == "short_final":
        p[-1] = p[-1][: int(m["bytes"])]
    return b"".join(p)


@pytest.mark.parametrize("v", golden_mutations(), ids=lambda v: str(v["name"]))
async def test_every_mutation_of_the_go_librarys_set_is_refused_the_way_we_class_it(
    decryptor: PlatformDecryptor, tenant: UUID, golden_row: tuple[UUID, str], v: dict[str, object]
) -> None:
    row, wrapped = golden_row
    size = int(v["base_plaintext_size"])  # type: ignore[call-overload]
    pt = plain(size)
    m: dict[str, int | str] = v["mutation"]  # type: ignore[assignment]
    sealed: list[bytes] = []
    with envelope.DataKey(bytearray(GOLDEN_KEY), WrappedKey("vault:v1:x"), 1) as key:
        for n in range(1, -(-size // PART_BYTES) + 1):
            sealed.append(envelope.seal_part(key, n, pt[(n - 1) * PART_BYTES : n * PART_BYTES]))
    over: dict[str, object] = {}
    if m["op"] == "wrong_size":
        over["size_bytes"] = size + int(m["delta"])
    if m["op"] == "wrong_sha256":
        over["sha256"] = "00" * 31 + "01"
    ref = golden_ref(tenant, row, wrapped, pt, **over)
    body = mutate(sealed, m)
    if v["result"] == "verified":
        assert await collect(decryptor.plaintext(ref, feed(body))) == pt
        return
    with pytest.raises(DecryptFailure) as e:
        await collect(decryptor.plaintext(ref, feed(body)))
    got = (e.value.reason.value, e.value.cause)
    want = EXPECTED[str(m["op"])] or (
        (CONTRACT, "size_mismatch")
        if int(m.get("delta", 0)) > 0
        else (STAGE, "source_decrypt_failed")
    )
    assert got == want, v["name"]


async def test_the_decryptor_the_settings_build_reads_an_object_on_the_real_stack(
    s3: S3Store, writer: transit.AsyncClient, tenant: UUID, tmp_path: Path
) -> None:
    """``open_decryptor(Settings)``: the variables of ``.env-example`` and the default key name."""
    token = enc.token_file(tmp_path, enc.decrypt_only_policy())
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None, environment="local", openbao_addr=OPENBAO_URL,
        openbao_token_file=str(token),
    )  # fmt: skip
    d = open_decryptor(settings)
    try:
        o = await enc.seal(writer, plain(PART_BYTES + 1), tenant)
        got = await collect(read_source(s3, d, SOURCE_BUCKET, await upload(s3, o)))
    finally:
        await d.aclose()
    assert got == o.plaintext


class Breaks:
    """The real store, but its stream breaks after the first chunk (fault injection, not a stand-in)."""

    def __init__(self, real: S3Store, error: Exception) -> None:
        self.real, self.error = real, error

    async def head_length(self, bucket: str, key: str, version_id: str) -> int:
        return await self.real.head_length(bucket, key, version_id)

    async def stream(self, bucket: str, key: str, version_id: str) -> AsyncIterator[bytes]:
        async for chunk in self.real.stream(bucket, key, version_id):
            yield chunk
            raise self.error


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (ObjectUnavailable(), (SourceHold, HoldReason.SOURCE_THROTTLED)),
        (ObjectFailure(), (SourceHold, HoldReason.UNCLASSIFIED)),
        (ObjectGone(), (SourceQuarantine, "source_unavailable")),
    ],
)
async def test_a_storage_failure_in_the_middle_of_the_stream_is_the_storages_class_and_the_key_is_erased(
    s3: S3Store, writer: transit.AsyncClient, decryptor: PlatformDecryptor, tenant: UUID,
    keys: list[envelope.DataKey], error: Exception, outcome: tuple[type[Exception], object],
) -> None:  # fmt: skip
    o = await enc.seal(writer, plain(2 * PART_BYTES), tenant)
    ref = await upload(s3, o)
    with pytest.raises(outcome[0]) as e:
        await collect(read_source(Breaks(s3, error), decryptor, SOURCE_BUCKET, ref))  # type: ignore[arg-type]
    if outcome[0] is SourceHold:
        assert e.value.reason is outcome[1]  # type: ignore[attr-defined]
    else:
        assert e.value.classified.cause == outcome[1]  # type: ignore[attr-defined]
    assert [k.closed for k in keys] == [True]
