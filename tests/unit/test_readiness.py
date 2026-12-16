"""LLD 17.1: ``/ready`` is false until every probe answers within its budget."""

from __future__ import annotations

import asyncio

from ingestion.presentation.readiness import Readiness


async def ok() -> None:
    return None


async def boom() -> None:
    raise RuntimeError("down")


async def hang() -> None:
    await asyncio.sleep(30)


async def test_no_probes_means_the_pool_is_not_open_and_not_ready() -> None:
    assert await Readiness(cache_s=0)() is False


async def test_ready_when_every_probe_answers() -> None:
    r = Readiness(cache_s=0)
    r.probes = {"database": ok, "qdrant": ok}
    assert await r() is True


async def test_one_failing_probe_is_named_and_makes_it_not_ready() -> None:
    r = Readiness(cache_s=0)
    r.probes = {"database": ok, "qdrant": boom}
    assert await r() is False
    assert await r._round() == {"qdrant": "RuntimeError"}  # noqa: SLF001


async def test_a_probe_that_does_not_answer_in_time_is_not_ready() -> None:
    r = Readiness(timeout_s=0.05, cache_s=0)
    r.probes = {"key_service": hang}
    assert await r() is False
    assert await r._round() == {"key_service": "TimeoutError"}  # noqa: SLF001


async def test_the_answer_is_cached_inside_the_window() -> None:
    calls = 0

    async def counted() -> None:
        nonlocal calls
        calls += 1

    r = Readiness(cache_s=60)
    r.probes = {"database": counted}
    assert await r() is True and await r() is True
    assert calls == 1, "an unauthenticated route must not open a transaction per poll"


async def test_it_recovers_when_the_dependency_does() -> None:
    state = {"up": False}

    async def flaky() -> None:
        if not state["up"]:
            raise RuntimeError("down")

    r = Readiness(cache_s=0)
    r.probes = {"database": flaky}
    assert await r() is False
    state["up"] = True
    assert await r() is True
