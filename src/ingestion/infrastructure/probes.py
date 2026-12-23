"""Readiness probes (LLD 17.1): one per dependency whose address is set. Each raises on failure.

``/ready`` is unauthenticated, so a probe never runs under a caller's identity: the caller of
``ready`` runs it in an empty context. The queue has no probe: there is no queue client yet.
"""

from __future__ import annotations

import ssl
from collections.abc import Awaitable, Callable

import httpx
from fastapicommon.propagation import create_platform_http_client
from pgcommon import Pool, run_in_tx

from ingestion.application.ports import Tx
from ingestion.infrastructure.config import Settings

Probe = Callable[[], Awaitable[None]]

QDRANT_READY = "/readyz"
# OpenBao: 200 when initialised, unsealed and active. A standby answers 429 unless the two query
# parameters below say a standby is fine (Vault's API, which OpenBao inherits; the OpenBao docs
# page could not be fetched, so this is not checked against it). A sealed or uninitialised node
# still fails.
KEY_SERVICE_HEALTH = "/v1/sys/health?standbyok=true&perfstandbyok=true"


def database(pool: Pool) -> Probe:
    """The primary takes a write transaction: a read-only standby is not ready."""

    async def _read_only(tx: Tx) -> str:
        return str(await tx.fetchval("SELECT current_setting('transaction_read_only')"))

    async def probe() -> None:
        if await run_in_tx(pool, _read_only) != "off":
            raise RuntimeError("the database is read-only")

    return probe


def _get(
    base_url: str, path: str, timeout_s: float, *, plain: bool, ca_file: str | None = None
) -> Probe:
    """A GET that must answer 200.

    The key service gets a plain client (DEP-2): the platform factory copies identity and trace
    headers onto every request. It trusts ``ca_file`` when given: OpenBao's certificate is signed
    by the platform's own CA, which the default bundle does not hold.
    """

    async def probe() -> None:
        async with (
            httpx.AsyncClient(
                base_url=base_url,
                timeout=timeout_s,
                verify=ssl.create_default_context(cafile=ca_file) if ca_file else True,
            )
            if plain
            else create_platform_http_client(
                base_url=base_url, timeout=timeout_s, forward_identity=False
            )
        ) as http:
            r = await http.get(path)
        if r.status_code != 200:
            raise RuntimeError(f"{path} answered {r.status_code}")

    return probe


def for_settings(settings: Settings, pool: Pool) -> dict[str, Probe]:
    """The probes of every dependency whose address is set; the database always."""
    probes: dict[str, Probe] = {"database": database(pool)}
    if settings.qdrant_url:
        probes["qdrant"] = _get(settings.qdrant_url, QDRANT_READY, 2.0, plain=False)
    if settings.openbao_addr:
        probes["key_service"] = _get(
            settings.openbao_addr, KEY_SERVICE_HEALTH, 2.0, plain=True,
            ca_file=settings.openbao_ca_file,
        )  # fmt: skip
    return probes
