"""Objects written by Platform's own library into the real dev OpenBao, for the decrypt tests.

The write side of ``platform-encryption`` (``anew_data_key``, ``AsyncWriter``) is used here only,
to make objects the way Platform's format says they are made: production code keeps decrypt only.
The key service is the compose OpenBao (dev mode, a local test stack): the owner's dev root token
(``tests/support_tender_object.py``) makes transit keys and tokens, and the decrypt client under
test logs in with a decrypt-only token from a file, the way the library allows only when
``APP_ENV`` is ``local``.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

import httpx
from platform_encryption import envelope, transit
from platform_encryption.keys import Binding, Purpose

from ingestion.application.source import SourceRef
from ingestion.domain.key_context import TABLE
from tests.support_tender_object import OPENBAO_URL, ROOT_TOKEN

TEMPLATE = "tender-document-{tenant_id}"
DECRYPT_ONLY = "ingestion-decrypt-documents"


def bao(method: str, path: str, body: dict[str, object] | None = None) -> httpx.Response:
    """One call to the dev OpenBao as its root: test set-up only."""
    return httpx.request(
        method, f"{OPENBAO_URL}/v1/{path}", json=body, headers={"X-Vault-Token": ROOT_TOKEN},
        timeout=10,
    )  # fmt: skip


def key_name(tenant: UUID, template: str = TEMPLATE) -> str:
    return template.replace("{tenant_id}", str(tenant))


def make_tenant_key(tenant: UUID, template: str = TEMPLATE) -> str:
    """Mount transit once and create the tenant's derived ``aes256-gcm96`` key; returns its name."""
    bao("POST", "sys/mounts/transit", {"type": "transit"})  # 400 once mounted
    name = key_name(tenant, template)
    r = bao("POST", f"transit/keys/{name}", {"type": "aes256-gcm96", "derived": True})
    assert r.status_code in (200, 204), r.status_code
    return name


def drop_tenant_key(tenant: UUID, template: str = TEMPLATE) -> None:
    """Really delete the tenant's key (the OpenBao way: allow the deletion first)."""
    name = key_name(tenant, template)
    assert bao("POST", f"transit/keys/{name}/config", {"deletion_allowed": True}).status_code == 200
    assert bao("DELETE", f"transit/keys/{name}").status_code == 204


def token_file(directory: Path, policy: str | None = None, name: str = "token") -> Path:
    """A file holding a token: root when ``policy`` is None, else one with only that policy.

    Never in a repository or a log: the file lives in the test's own temporary directory.
    """
    if policy is None:
        token = ROOT_TOKEN
    else:
        r = bao("POST", "auth/token/create", {"policies": [policy], "ttl": "1h",
                                              "no_default_policy": True})  # fmt: skip
        assert r.status_code == 200
        token = str(r.json()["auth"]["client_token"])
    path = directory / name
    path.write_text(token)
    path.chmod(0o600)
    return path


def decrypt_only_policy(pattern: str = "tender-document-*") -> str:
    """The least privilege the library's integration guide gives Ingestion: decrypt, nothing else."""
    name = f"{DECRYPT_ONLY}-{abs(hash(pattern))}"
    rules = f'path "transit/decrypt/{pattern}" {{ capabilities = ["update"] }}'
    assert bao("PUT", f"sys/policies/acl/{name}", {"policy": rules}).status_code == 204
    return name


def config(
    addr: str = OPENBAO_URL,
    token: Path | None = None,
    http_client: httpx.AsyncClient | None = None,
    **over: object,
) -> transit.Config:
    """A client configuration for the local stack: ``environment='local'`` is what lets the library
    take an ``http://`` address and a token file (it refuses both anywhere else)."""
    values: dict[str, object] = {
        "addr": addr,
        "mount": "transit",
        "key_templates": {Purpose.DOCUMENTS: TEMPLATE},
        "token_file": str(token) if token else "",
        "environment": "local",
        "timeout": 5.0,
        "retries": 0,
        "http_client": http_client,
    }
    return transit.Config(**(values | over))  # type: ignore[arg-type]


@dataclass(frozen=True)
class Sealed:
    """One object as Tender's side of the contract would announce it."""

    tenant: UUID
    row: UUID
    body: bytes  # the sealed object, parts in order
    parts: list[bytes]
    wrapped_key: str
    size: int
    sha256: str
    plaintext: bytes

    @property
    def object_key(self) -> str:
        return f"tenants/{self.tenant}/documents/{self.row}"

    def ref(self, **over: object) -> SourceRef:
        values: dict[str, object] = {
            "tenant_id": self.tenant,
            "document_version_id": uuid4(),
            "event_id": uuid4(),
            "object_key": self.object_key,
            "object_version_id": "v",
            "wrapped_data_key": self.wrapped_key,
            "size_bytes": self.size,
            "sha256": self.sha256,
            "correlation_id": "corr-1",
        }
        return SourceRef(**(values | over))  # type: ignore[arg-type]


async def seal(
    writer: transit.AsyncClient,
    plaintext: bytes,
    tenant: UUID,
    row: UUID | None = None,
    *,
    table: str = TABLE,
) -> Sealed:
    """Seal ``plaintext`` the way the format says, under a fresh data key wrapped for the binding."""
    row = row or uuid4()
    parts: list[bytes] = []

    async def sink(_number: int, sealed: bytes) -> None:
        parts.append(sealed)

    binding = Binding(tenant, Purpose.DOCUMENTS, table, row)
    with await envelope.anew_data_key(writer, binding) as key:
        async with envelope.AsyncWriter(key, sink, with_sha256=True) as w:
            await w.write(plaintext)
        digest, size = w.sum()
        wrapped = str(key.wrapped)
    assert size == len(plaintext) and digest == hashlib.sha256(plaintext).digest()
    return Sealed(tenant, row, b"".join(parts), parts, wrapped, size, digest.hex(), plaintext)
