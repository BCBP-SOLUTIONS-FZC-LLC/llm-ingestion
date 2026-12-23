"""The scheduled Jobs (LLD 13.4, 17.7): ``python -m ingestion.engine.jobs <sweep>``.

One Kubernetes Job per sweep with ``concurrencyPolicy: Forbid``. It builds the engine the way a
worker does (``bootstrap.build``, the worker role's pool) and runs the sweep over every tenant of
``tenant_registry``, each under its own tenant (RLS-1). It prints one line of counts and no id.
A sweep that ``DR_MODE`` disables exits non-zero (``DrModeOn``), loudly.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from uuid import UUID

from fastapicommon.logging import get_logger

from ingestion.engine import (
    list_tenants,
    sweep_j1,
    sweep_j2,
    sweep_j3,
    sweep_j4,
    sweep_j5,
    sweep_j6,
    sweep_j8,
)
from ingestion.engine.bootstrap import build
from ingestion.engine.context import EngineContext
from ingestion.infrastructure.config import Settings

log = get_logger(__name__)
Sweep = Callable[[EngineContext, UUID], Awaitable[object]]
PER_TENANT: dict[str, Sweep] = {
    "j1": sweep_j1,
    "j2": sweep_j2,
    "j4": sweep_j4,
    "j5": sweep_j5,
    "j6": sweep_j6,
}
SWEEPS = (*PER_TENANT, "j3", "j8", "j8-replay")


async def run(name: str, settings: Settings | None = None) -> dict[str, int]:
    """Run one sweep over every tenant; the summed counts."""
    if name not in SWEEPS:
        raise SystemExit(f"unknown sweep {name!r}; one of {', '.join(SWEEPS)}")
    settings = settings or Settings()
    engine = await build(settings)
    totals: dict[str, int] = {}

    def add(result: object) -> None:
        for k, v in vars(result).items():
            totals[k] = totals.get(k, 0) + int(v)

    try:
        ctx = engine.context
        if name == "j3":
            add(await sweep_j3(ctx))
        elif name.startswith("j8"):
            add(
                await sweep_j8(
                    ctx, replay=name == "j8-replay", soak_days=settings.tenant_purge_soak_days
                )
            )
        else:
            for tenant in await list_tenants(ctx):
                add(await PER_TENANT[name](ctx, tenant))
    finally:
        await engine.aclose()
    log.info("sweep_done", sweep=name, **totals)
    return totals


def main(argv: list[str]) -> int:
    """Entry point: one sweep name."""
    if len(argv) != 2:
        sys.stderr.write(f"usage: python -m ingestion.engine.jobs {{{'|'.join(SWEEPS)}}}\n")
        return 2
    asyncio.run(run(argv[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
