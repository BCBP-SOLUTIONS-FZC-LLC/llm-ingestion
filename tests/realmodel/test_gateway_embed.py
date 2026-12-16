"""A4.1: our embed client and batching against R&G's real Gateway (commit 05e884e) with a real
embedding model behind it (`make gateway-up-ollama` in R&G's repo; the default stack is a stub that
returns 8-number vectors and fails these tests on purpose). Not running is a failure, not a skip.

Faults are injected by wrapping the real client; the Gateway itself is never replaced.
"""

from __future__ import annotations

import json
import math
import os
import uuid
from pathlib import Path

import pytest

from ingestion.application.embed import EmbedBlocked, embed_texts
from ingestion.domain.embedding import Embedded, EmbedHold, EmbedOutcome
from ingestion.domain.embedding_profile import parse_profile
from ingestion.domain.reasons import HoldReason
from ingestion.infrastructure.gateway_client import GatewayClient

pytestmark = pytest.mark.integration
BASE = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:1975")
PROFILE = parse_profile(
    json.loads(Path("tests/data/rg-embedding-profiles-c0ca3be.json").read_text())["profiles"][0]
)
TENANT = uuid.uuid4()
TEXTS = [
    "The contractor shall complete the works within 24 months.",
    "Bidders must hold a valid trade licence.",
    "Payment is made within 30 days of an approved invoice.",
    "Liquidated damages apply at 0.1 percent per day.",
    "The employer may terminate for convenience on 28 days notice.",
]


@pytest.fixture
async def gw():  # type: ignore[no-untyped-def]
    c = GatewayClient(BASE, "/v1/embeddings", 60)
    yield c
    await c.aclose()


async def no_sleep(_: float) -> None:
    return None


async def run(embedder, texts=TEXTS, batch=2, attempts=3, counts=None, **kw):  # type: ignore[no-untyped-def]
    return await embed_texts(
        embedder,
        TENANT,
        texts,
        counts or [len(t.split()) for t in texts],
        PROFILE,
        batch_size=batch,
        attempts=attempts,
        payer=kw.pop("payer", "tenant"),
        sleep=no_sleep,
        **kw,
    )


def cos(a: tuple[float, ...], b: tuple[float, ...]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


async def test_real_vectors_come_back_in_order_with_the_profiles_dimension_and_model(gw) -> None:  # type: ignore[no-untyped-def]
    r = await run(gw)
    assert len(r.vectors) == 5 and r.model == PROFILE.expected_model
    assert all(len(v) == PROFILE.dimension == 768 for v in r.vectors)
    assert all(abs(math.sqrt(sum(x * x for x in v)) - 1.0) < 1e-3 for v in r.vectors)
    one = await run(gw, [TEXTS[3]], batch=1)  # order is kept across batches of 2, 2, 1
    assert cos(r.vectors[3], one.vectors[0]) > 0.999
    assert cos(r.vectors[0], r.vectors[0]) > cos(r.vectors[0], r.vectors[1])


async def test_the_batch_size_decides_the_number_of_requests(gw) -> None:  # type: ignore[no-untyped-def]
    class Counting:
        n = 0

        async def embed(self, *a, **k) -> EmbedOutcome:  # type: ignore[no-untyped-def]
            Counting.n += 1
            return await gw.embed(*a, **k)

    await run(Counting(), batch=2)
    assert Counting.n == 3
    Counting.n = 0
    await run(Counting(), batch=5)
    assert Counting.n == 1


async def test_no_answer_retries_with_backoff_then_holds_retries_exhausted() -> None:
    dead = GatewayClient("http://127.0.0.1:1", "/v1/embeddings", 2)  # nothing listens on port 1
    sleeps: list[float] = []

    async def record(s: float) -> None:
        sleeps.append(s)

    try:
        with pytest.raises(EmbedBlocked) as b:
            await embed_texts(dead, TENANT, TEXTS[:1], [9], PROFILE, batch_size=1, attempts=3,
                              payer="tenant", sleep=record)  # fmt: skip
    finally:
        await dead.aclose()
    assert b.value.outcome == EmbedHold(HoldReason.RETRIES_EXHAUSTED)
    assert sleeps == [1, 2], "two waits between three tries"


async def test_a_wrong_path_is_a_gateway_contract_violation_not_a_retry() -> None:
    bad = GatewayClient(BASE, "/v1/does-not-exist", 10)
    try:
        with pytest.raises(EmbedBlocked) as b:
            await run(bad, TEXTS[:1])
    finally:
        await bad.aclose()
    assert (b.value.outcome.reason.value, b.value.outcome.cause) == (  # type: ignore[union-attr]
        "embed_failure", "gateway_contract_violation",
    )  # fmt: skip


class Corrupt:
    """Wraps the real client and damages answers: the Gateway itself is untouched."""

    def __init__(self, gw: GatewayClient, *, first_only: bool, model: str | None = None) -> None:
        self.gw, self.first_only, self.model, self.calls = gw, first_only, model, 0

    async def embed(self, *a, **k) -> EmbedOutcome:  # type: ignore[no-untyped-def]
        out = await self.gw.embed(*a, **k)
        self.calls += 1
        if not isinstance(out, Embedded):
            return out
        vs = [list(v) for v in out.vectors]
        if not self.first_only or self.calls == 1:
            vs[0] = [0.0] * len(vs[0])  # an all-zero vector (EM-4)
        return Embedded(tuple(tuple(v) for v in vs), self.model or out.model)


async def test_nothing_to_embed_is_a_caller_defect(gw) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(ValueError, match="nothing to embed"):
        await run(gw, [], batch=1)


async def test_one_bad_vector_is_isolated_by_sending_it_alone(gw) -> None:  # type: ignore[no-untyped-def]
    c = Corrupt(gw, first_only=True)
    r = await run(c, TEXTS[:2], batch=2)
    assert all(any(v) for v in r.vectors) and c.calls == 2  # one batch, then the single


async def test_a_vector_that_stays_bad_quarantines_invalid_vector(gw) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(EmbedBlocked) as b:
        await run(Corrupt(gw, first_only=False), TEXTS[:2], batch=2)
    assert b.value.outcome.cause == "invalid_vector"  # type: ignore[union-attr]


async def test_another_model_name_quarantines_model_version_mismatch(gw) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(EmbedBlocked) as b:
        await run(Corrupt(gw, first_only=False, model="some-other-model"), TEXTS[:1], batch=1)
    assert b.value.outcome.cause == "model_version_mismatch"  # type: ignore[union-attr]


async def test_the_model_must_not_change_between_batches(gw) -> None:  # type: ignore[no-untyped-def]
    class Switch:
        n = 0

        async def embed(self, *a, **k) -> EmbedOutcome:  # type: ignore[no-untyped-def]
            out = await gw.embed(*a, **k)
            Switch.n += 1
            if Switch.n == 2 and isinstance(out, Embedded):
                return Embedded(out.vectors, out.model + "-v2")
            return out

    with pytest.raises(EmbedBlocked) as b:
        await run(Switch(), TEXTS[:4], batch=2)
    assert b.value.outcome.cause == "model_version_mismatch"  # type: ignore[union-attr]


async def test_a_count_that_differs_from_the_request_is_a_contract_violation(gw) -> None:  # type: ignore[no-untyped-def]
    class Short:
        async def embed(self, *a, **k) -> EmbedOutcome:  # type: ignore[no-untyped-def]
            out = await gw.embed(*a, **k)
            return Embedded(out.vectors[:-1], out.model) if isinstance(out, Embedded) else out

    with pytest.raises(EmbedBlocked) as b:
        await run(Short(), TEXTS[:2], batch=2)
    assert b.value.outcome.cause == "gateway_contract_violation"  # type: ignore[union-attr]


HUGE = "tender clause " * 20_000  # 40 000 words: at least 40 000 tokens, far past the 2048 limit


async def test_the_gateway_cuts_an_over_limit_input_without_saying_so(gw) -> None:  # type: ignore[no-untyped-def]
    """Measured: two inputs that share a long head and differ only in the tail embed the same, so
    the tail was dropped with no refusal (EM-7, R&G OQ-39). If the Gateway starts to refuse, this
    fails: our guard is still right, and this test can go."""
    head = "tender clause " * 3_000  # about 6 000 tokens, past the profile's 2048
    a = await gw.embed(TENANT, [head + "alpha payment terms thirty days"], payer="tenant")
    b = await gw.embed(TENANT, [head + "zzz liquidated damages termination bond"], payer="tenant")
    tail = await gw.embed(TENANT, ["alpha payment terms thirty days"], payer="tenant")
    assert isinstance(a, Embedded) and isinstance(b, Embedded) and isinstance(tail, Embedded)
    assert cos(a.vectors[0], b.vectors[0]) > 0.999, "different tails, same vector: the tail is cut"
    assert cos(a.vectors[0], tail.vectors[0]) < 0.9, "and the tail alone is a different vector"


async def test_an_input_over_the_profile_limit_is_stopped_before_any_call() -> None:
    class Never:
        async def embed(self, *a, **k) -> EmbedOutcome:  # type: ignore[no-untyped-def]
            raise AssertionError("no request may be sent for an over-limit input")

    with pytest.raises(EmbedBlocked) as b:
        await run(Never(), [TEXTS[0], HUGE], batch=2)
    assert b.value.outcome.cause == "token_limit_exceeded"  # type: ignore[union-attr]


async def test_the_payer_header_is_sent_and_only_tenant_or_platform_are_allowed() -> None:
    """Commercial CD-40: ``x-payer`` rides every embed; a real Gateway answers both values."""
    import httpx

    seen: list[httpx.Headers] = []

    class Rec(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self._real = httpx.AsyncHTTPTransport()

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            seen.append(request.headers)
            return await self._real.handle_async_request(request)

    gw = GatewayClient(BASE, "/v1/embeddings", 60)
    gw._http = httpx.AsyncClient(base_url=BASE, timeout=60, transport=Rec())  # fault-free tap
    try:
        for payer in ("tenant", "platform"):
            out = await gw.embed(TENANT, ["x"], payer=payer)
            assert isinstance(out, Embedded)
        with pytest.raises(ValueError, match="payer"):
            await gw.embed(TENANT, ["x"], payer="somebody")
    finally:
        await gw.aclose()
    assert [h["x-payer"] for h in seen] == ["tenant", "platform"]
