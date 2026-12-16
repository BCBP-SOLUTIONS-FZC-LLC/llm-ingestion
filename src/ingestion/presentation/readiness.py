"""``/ready`` (LLD 17.1): every probe answers within its budget, or the process is not ready.

``create_platform_app`` mounts a health router with no readiness checks and offers no hook for
them, so ``serve.py`` includes one built with this check, as R&G's service does. The library's
503 body does not name the dependency; the log line does, once per change of state.
"""

from __future__ import annotations

import asyncio
import contextvars
import time
from collections.abc import Mapping

from fastapicommon.logging import get_logger

from ingestion.infrastructure.probes import Probe

log = get_logger("ingestion.readiness")


class Readiness:
    """Runs the probes together and caches the answer, because ``/ready`` is unauthenticated."""

    def __init__(self, timeout_s: float = 1.5, cache_s: float = 1.0) -> None:
        """``probes`` is empty until the lifespan has opened the pool: not ready until then."""
        self.probes: Mapping[str, Probe] = {}
        self._timeout_s, self._cache_s = timeout_s, cache_s
        self._when, self._answer = float("-inf"), False
        self._last: bool | None = None
        self._lock = asyncio.Lock()

    async def __call__(self) -> bool:
        """The last answer inside the cache window, else one fresh probe round."""
        if time.monotonic() - self._when < self._cache_s:
            return self._answer
        async with self._lock:  # one round at a time; callers that waited take its answer
            if time.monotonic() - self._when < self._cache_s:
                return self._answer
            # An empty context: a probe must not run under the caller's identity headers.
            failed = await asyncio.create_task(self._round(), context=contextvars.Context())
            self._when, self._answer = time.monotonic(), not failed
            if self._last != self._answer:
                if failed:
                    log.warning("not_ready", failed=failed)
                elif self._last is not None:
                    log.info("ready_again")
                self._last = self._answer
            return self._answer

    async def _round(self) -> dict[str, str]:
        """The name of each failed dependency and the type of what stopped it."""
        if not self.probes:
            return {"startup": "pool not open"}

        async def one(name: str, probe: Probe) -> tuple[str, str | None]:
            try:
                await asyncio.wait_for(probe(), self._timeout_s)
            except Exception as exc:  # noqa: BLE001 - any failure to answer is "not ready"
                cause = exc if isinstance(exc, TimeoutError) else (exc.__cause__ or exc)
                return name, type(cause).__name__
            return name, None

        results = await asyncio.gather(*(one(n, p) for n, p in self.probes.items()))
        return {n: why for n, why in results if why}
