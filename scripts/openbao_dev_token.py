"""Write a decrypt-only OpenBao token for the local compose stack (``make openbao-dev-token``).

LOCAL ONLY: the compose OpenBao runs in dev mode with a published root token, and the library
accepts a token file only when ``APP_ENV=local``. The token may only ``update`` on
``transit/decrypt/tender-document-*``, the one thing Ingestion's role is for (Platform's guide for a
decrypt-only service). Deployed environments log in with Kubernetes auth and have no token file.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import httpx

ADDR = os.environ.get(
    "OPENBAO_ADDR", f"http://127.0.0.1:{os.environ.get('ING_OPENBAO_PORT', '28200')}"
)
ROOT = os.environ.get("OPENBAO_DEV_ROOT_TOKEN", "ing-dev-root")  # docker-compose.yml, dev mode only
POLICY = "ingestion-decrypt-documents"
RULES = 'path "transit/decrypt/tender-document-*" { capabilities = ["update"] }'


def call(method: str, path: str, body: dict[str, object]) -> httpx.Response:
    """One call to OpenBao as its dev root."""
    return httpx.request(
        method, f"{ADDR}/v1/{path}", json=body, headers={"X-Vault-Token": ROOT}, timeout=10
    )


def main(target: str) -> int:
    """Mount transit, write the policy, mint the token and write it to ``target``."""
    if not ADDR.startswith(("http://127.0.0.1", "http://localhost")):
        sys.stderr.write("refusing: the dev root token is sent only to a local OpenBao\n")
        return 1
    call("POST", "sys/mounts/transit", {"type": "transit"})  # 400 once it is mounted
    if call("PUT", f"sys/policies/acl/{POLICY}", {"policy": RULES}).status_code != 204:
        sys.stderr.write("could not write the policy (is `make stack-up` running?)\n")
        return 1
    r = call(
        "POST",
        "auth/token/create",
        {"policies": [POLICY], "ttl": "720h", "no_default_policy": True},
    )
    if r.status_code != 200:
        sys.stderr.write(f"could not create the token (status {r.status_code})\n")
        return 1
    path = Path(target)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(str(r.json()["auth"]["client_token"]))
    path.chmod(0o600)
    sys.stdout.write(f"wrote {path}; run with APP_ENV=local and OPENBAO_TOKEN_FILE={path}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1] if len(sys.argv) > 1 else ".local/openbao-token"))
