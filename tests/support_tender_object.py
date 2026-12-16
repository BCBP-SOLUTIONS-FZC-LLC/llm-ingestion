"""Tender's known-answer test object (Tender's reply of 15 December 2026, B3; its README).

All values are Tender's published test data: a made-up tenant, a throwaway key. The files
(``key-backup.txt``, the sealed objects) stay outside the repository; ``TENDER_TEST_OBJECT_DIR``
points at the unzipped ``ingestion-test-object`` folder, and a test that needs it fails without it.
"""

from __future__ import annotations

import base64
import os
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import httpx
import pytest

TENANT = UUID("97a58fba-8ff6-4d60-be35-72ad5cb8b4c7")
KEY_NAME = f"tender-erasure-{TENANT}"
OPENBAO_URL = f"http://127.0.0.1:{os.environ.get('ING_OPENBAO_PORT', '28200')}"
ROOT_TOKEN = "ing-dev-root"  # the compose service's dev-mode root token: a local test stack only


@dataclass(frozen=True)
class Obj:
    """One object of the test set."""

    row_id: UUID
    wrapped_key: str
    data_key_b64: str
    context_b64: str
    size_bytes: int
    sha256: str


A = Obj(
    UUID("c07f66b3-1d67-4004-a5de-5a5b831ebb17"),
    "vault:v1:+LXWPCjYjBajUauSU8pNgMysmLKu5WKXheWPT7BhGKotI2hoZlWNvRDAzPkHx63/ZLGOsZ9YfCGW8n1O",
    "3YwhZKljg/sExrUQmNt864EXUnOfYKKoYO9Zv1wqouY=",
    "OTdhNThmYmEtOGZmNi00ZDYwLWJlMzUtNzJhZDVjYjhiNGM3L2RvY3VtZW50X3ZlcnNpb24vYzA3ZjY2YjMtMWQ2Ny00MDA0LWE1ZGUtNWE1YjgzMWViYjE3",
    8388708,
    "7bc2c16e0155e367a21bed35000c6536a8515e3ffe9ffd2deb8d99b0493fdd0f",
)
B = Obj(
    UUID("a7c4aa20-49b9-407c-b901-203a25c8b12a"),
    "vault:v1:5UvysQUw2orSwd/uwFPE5YcoUfy5stTTEyf/GdZq6aUoFDha9hVHE0hi35FfCHYGj/CUNzkk/YtCfsgf",
    "RVb7h6ancdRpyYlwKDOFs/eP0RrRtlAin8G2UOruqfM=",
    "OTdhNThmYmEtOGZmNi00ZDYwLWJlMzUtNzJhZDVjYjhiNGM3L2RvY3VtZW50X3ZlcnNpb24vYTdjNGFhMjAtNDliOS00MDdjLWI5MDEtMjAzYTI1YzhiMTJh",
    8388608,
    "bdf23837181f5808331800c1ae2b4f7d7a839536b10d58491471c50dde23833a",
)
C = Obj(
    UUID("5c9b8097-1858-4be2-8b55-37ae400e3b61"),
    "vault:v1:yXY+aWTwShK+OvbEFroX0tB7tAM2p+QTq1GHE8Zn5WGbfDFBzPJmHb5/Sbl2C/kMm1WSyFcReKzOVZcq",
    "RSw5Zq7/f75uqVbudrC0js1osoPl0FXuHu/Fcxz9PqI=",
    "OTdhNThmYmEtOGZmNi00ZDYwLWJlMzUtNzJhZDVjYjhiNGM3L2RvY3VtZW50X3ZlcnNpb24vNWM5YjgwOTctMTg1OC00YmUyLThiNTUtMzdhZTQwMGUzYjYx",
    0,
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
)


def object_key(o: Obj, tender: UUID | None = None) -> str:
    """The key Tender writes: under a tender, or tenant-level (no tender)."""
    mid = f"tenders/{tender}/documents" if tender else "documents"
    return f"tenants/{TENANT}/{mid}/{o.row_id}"


def data_key(o: Obj) -> bytes:
    """The plain data key Tender publishes for the test object."""
    return base64.b64decode(o.data_key_b64)


def _call(method: str, path: str, body: dict[str, object] | None, token: str) -> httpx.Response:
    return httpx.request(
        method, f"{OPENBAO_URL}/v1/{path}", json=body, headers={"X-Vault-Token": token}, timeout=10
    )


def prepare_openbao() -> str:
    """Make the compose OpenBao hold Tender's test key; returns a decrypt-only token.

    Enables transit, restores Tender's key backup, writes the policy Tender asked Platform for
    (decrypt only, on ``transit/decrypt/tender-erasure-*``) and mints a token with only that policy.
    """
    folder = os.environ.get("TENDER_TEST_OBJECT_DIR")
    if not folder or not (Path(folder) / "key-backup.txt").is_file():
        pytest.fail(
            "TENDER_TEST_OBJECT_DIR must point at the unzipped ingestion-test-object folder"
        )
    backup = (Path(folder) / "key-backup.txt").read_text().strip()
    _call("POST", "sys/mounts/transit", {"type": "transit"}, ROOT_TOKEN)  # 400 once mounted
    if _call("GET", f"transit/keys/{KEY_NAME}", None, ROOT_TOKEN).status_code != 200:
        r = _call("POST", f"transit/restore/{KEY_NAME}", {"backup": backup}, ROOT_TOKEN)
        assert r.status_code == 204, r.status_code
    policy = 'path "transit/decrypt/tender-erasure-*" { capabilities = ["update"] }'
    r = _call("PUT", "sys/policies/acl/ingestion-decrypt-only", {"policy": policy}, ROOT_TOKEN)
    assert r.status_code == 204
    r = _call(
        "POST",
        "auth/token/create",
        {"policies": ["ingestion-decrypt-only"], "ttl": "1h", "no_default_policy": True},
        ROOT_TOKEN,
    )
    assert r.status_code == 200
    return str(r.json()["auth"]["client_token"])
