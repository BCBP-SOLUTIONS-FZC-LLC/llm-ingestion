"""KNOWN FORMAT MISMATCH: Platform's library cannot open Tender's test objects (open item for Tender).

Tender's objects of 15 December 2026 are bound with the context ``<tenant>/document_version/<row>``
under the key ``tender-erasure-<tenant>``. Platform's ``platform-encryption`` binds the key to
``pe1:<tenant>:<table>:<row>`` under the key template of the ``documents`` purpose, and has no
option for the older form. The part format is the same (8 MiB parts, a 16-byte tag, a nonce from
the part number), so the difference is only in how the data key is unwrapped. These tests pin that
as it is today, on the real OpenBao that holds Tender's own key: they pass while the mismatch
exists and fail when Tender's objects start to open (Tender moves to the library's context, or the
library gains a legacy option). They are not made to pass by decrypting with code of ours: a
decryption of Tender's bytes here would be hand-written crypto (docs/open-items/tender.md T35).
"""

from __future__ import annotations

import base64
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from platform_encryption import transit
from platform_encryption.keys import Binding, Purpose

from ingestion.application.source import DecryptFailure, SourceRef
from ingestion.infrastructure.decrypt import PlatformDecryptor
from tests import support_encryption as enc
from tests import support_tender_object as t

pytestmark = pytest.mark.integration
TENDER_TEMPLATE = "tender-erasure-{tenant_id}"  # the key Tender's objects are wrapped under


@pytest.fixture(scope="module")
def token_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A decrypt-only token on ``tender-erasure-*``, with Tender's test key restored (its backup)."""
    path = tmp_path_factory.mktemp("tender") / "token"
    path.write_text(t.prepare_openbao())
    return path


@pytest.mark.parametrize("o", [t.A, t.B, t.C])
async def test_the_library_cannot_unwrap_tenders_keys_even_from_tenders_own_key(
    token_path: Path, o: t.Obj
) -> None:
    """The unwrap fails, so no byte of the object is read: the sealed files are not needed."""
    cfg = enc.config(token=token_path, key_templates={Purpose.DOCUMENTS: TENDER_TEMPLATE})
    d = PlatformDecryptor(transit.new_async_client(cfg))
    read: list[bool] = []

    async def untouched() -> AsyncIterator[bytes]:
        read.append(True)
        yield b""

    ref = SourceRef(
        t.TENANT,
        o.row_id,
        uuid4(),
        t.object_key(o),
        "v",
        o.wrapped_key,
        o.size_bytes,
        o.sha256,
        "c",
    )
    try:
        with pytest.raises(DecryptFailure) as e:
            async for _ in d.plaintext(ref, untouched()):
                pass
    finally:
        await d.aclose()
    assert (e.value.reason.value, e.value.cause) == ("stage_failure", "source_decrypt_failed")
    assert read == []


@pytest.mark.parametrize("o", [t.A, t.B, t.C])
async def test_the_key_is_right_and_only_the_context_differs(token_path: Path, o: t.Obj) -> None:
    """Tender's context unwraps Tender's wrapped key to the published data key; the library's does not."""
    name = t.KEY_NAME
    token = token_path.read_text()

    def decrypt(context_b64: str) -> httpx.Response:
        return httpx.post(
            f"{t.OPENBAO_URL}/v1/transit/decrypt/{name}",
            json={"ciphertext": o.wrapped_key, "context": context_b64},
            headers={"X-Vault-Token": token},
        )

    tenders = decrypt(o.context_b64)
    assert tenders.status_code == 200
    assert base64.b64decode(tenders.json()["data"]["plaintext"]) == t.data_key(o)
    ours = Binding(t.TENANT, Purpose.DOCUMENTS, "document_version", o.row_id)
    assert ours.context_b64() != o.context_b64
    assert base64.b64decode(o.context_b64).decode() == f"{t.TENANT}/document_version/{o.row_id}"
    assert ours.context_bytes().decode() == f"pe1:{t.TENANT}:document_version:{o.row_id}"
    assert decrypt(ours.context_b64()).status_code == 400  # "message authentication failed"
