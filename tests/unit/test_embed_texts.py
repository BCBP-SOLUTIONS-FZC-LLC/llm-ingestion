"""``embed_texts`` (LLD 7.6, EM-1 to EM-7) and the Gateway ``embed`` client: our orchestration only.

The embedder's answers are scripted, so this proves when we batch, retry, hold, isolate a bad
vector and quarantine, and what we send. It proves nothing about any embedding model or about R&G's
Gateway: ``tests/realmodel/test_gateway_embed.py`` runs against the real Gateway and a real model,
and the stage tests do the same through ``embed_store``.
"""

from __future__ import annotations

import json
import uuid

import httpx
import pytest

from ingestion.application.embed import BACKOFF_CAP_S, EmbedBlocked, embed_texts
from ingestion.domain.embedding import Embedded, EmbedHold, EmbedQuarantine, EmbedRetry
from ingestion.domain.embedding_profile import EmbeddingProfile
from ingestion.domain.reasons import HoldReason, QuarantineReason
from ingestion.infrastructure.gateway_client import MODEL, GatewayClient

TENANT = uuid.uuid4()
PROFILE = EmbeddingProfile(
    profile_id="p", version=1, expected_model="m1", dimension=3, distance="cosine",
    normalised=False, max_input_tokens=100, truncation="none",
    document_instruction="search_document: ", instruction_mode="prefix",
)  # fmt: skip
GOOD = (0.1, 0.2, 0.3)
ZERO = (0.0, 0.0, 0.0)


class Script:
    """An ``Embedder`` that answers from a list (the last answer repeats) and records its calls."""

    def __init__(self, *answers: object) -> None:
        self.answers = list(answers)
        self.batches: list[list[str]] = []

    async def embed(self, tenant_id, batch, **kw):  # type: ignore[no-untyped-def]
        self.batches.append(list(batch))
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


def ok(n: int, model: str = "m1") -> Embedded:
    return Embedded(tuple(GOOD for _ in range(n)), model)


async def embed(embedder: object, texts: list[str], **kw: object):  # type: ignore[no-untyped-def]
    args: dict[str, object] = {"batch_size": 2, "attempts": 3, "payer": "tenant"}
    args.update(kw)
    counts = [1] * len(texts)
    return await embed_texts(embedder, TENANT, texts, counts, PROFILE, **args)  # type: ignore[arg-type]


async def test_texts_go_in_batches_and_the_vectors_come_back_in_input_order() -> None:
    seen: list[tuple[int, int]] = []

    class Numbered:
        calls = 0

        async def embed(self, tenant_id, batch, **kw):  # type: ignore[no-untyped-def]
            self.calls += 1
            return Embedded(tuple((float(t[1:]) + 1, 0.5, 0.5) for t in batch), "m1")

    n = Numbered()
    out = await embed(n, [f"t{i}" for i in range(5)], progress=lambda s, c: seen.append((s, c)))
    assert (n.calls, out.model) == (3, "m1")
    assert [v[0] for v in out.vectors] == [1.0, 2.0, 3.0, 4.0, 5.0]
    assert seen == [(0, 2), (2, 2), (4, 1)], "progress after each batch"


async def test_an_input_over_the_model_limit_is_refused_before_any_call() -> None:
    e = Script(ok(1))
    with pytest.raises(EmbedBlocked) as b:
        await embed_texts(
            e, TENANT, ["x"], [101], PROFILE, batch_size=2, attempts=3, payer="tenant"
        )
    assert b.value.outcome == EmbedQuarantine(
        QuarantineReason.EMBED_FAILURE, "token_limit_exceeded"
    )
    assert e.batches == []


async def test_no_answer_is_retried_with_backoff_and_then_succeeds() -> None:
    slept: list[float] = []

    async def sleep(s: float) -> None:
        slept.append(s)

    e = Script(EmbedRetry(), EmbedRetry(), ok(1))
    out = await embed(e, ["a"], sleep=sleep)
    assert (len(e.batches), slept, len(out.vectors)) == (3, [1, 2], 1)


async def test_retries_that_run_out_become_a_hold_never_a_failure() -> None:
    slept: list[float] = []

    async def sleep(s: float) -> None:
        slept.append(s)

    e = Script(EmbedRetry())
    with pytest.raises(EmbedBlocked) as b:
        await embed(e, ["a"], sleep=sleep, attempts=3)
    assert b.value.outcome == EmbedHold(HoldReason.RETRIES_EXHAUSTED)
    assert (len(e.batches), slept) == (3, [1, 2]), "no wait after the last attempt"
    assert BACKOFF_CAP_S == 30


@pytest.mark.parametrize(
    "answer",
    [
        EmbedHold(HoldReason.GATEWAY_QUOTA, 9),
        EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "gateway_contract_violation"),
    ],
    ids=["hold", "quarantine"],
)
async def test_a_refusal_is_an_answer_and_is_never_retried(answer: object) -> None:
    e = Script(answer)
    with pytest.raises(EmbedBlocked) as b:
        await embed(e, ["a", "b"])
    assert b.value.outcome == answer and len(e.batches) == 1


async def test_a_wrong_vector_count_is_a_contract_violation() -> None:
    with pytest.raises(EmbedBlocked) as b:
        await embed(Script(ok(1)), ["a", "b"])
    assert b.value.outcome.cause == "gateway_contract_violation"  # type: ignore[union-attr]


async def test_the_model_must_be_the_profiles_and_the_same_in_every_batch() -> None:
    with pytest.raises(EmbedBlocked) as b:
        await embed(Script(ok(2, "other")), ["a", "b"])
    assert b.value.outcome.cause == "model_version_mismatch"  # type: ignore[union-attr]
    with pytest.raises(EmbedBlocked) as b2:
        await embed(Script(ok(2, "m1"), ok(2, "m2")), ["a", "b", "c", "d"])
    assert b2.value.outcome.cause == "model_version_mismatch"  # type: ignore[union-attr]


async def test_a_bad_vector_is_sent_again_alone_and_replaced_when_the_second_answer_is_good() -> (
    None
):
    e = Script(Embedded((GOOD, ZERO), "m1"), ok(1))
    out = await embed(e, ["a", "b"])
    assert e.batches == [["a", "b"], ["b"]] and out.vectors == (GOOD, GOOD)


async def test_a_vector_that_stays_bad_when_sent_alone_quarantines_the_version() -> None:
    e = Script(Embedded((GOOD, ZERO), "m1"), Embedded((ZERO,), "m1"))
    with pytest.raises(EmbedBlocked) as b:
        await embed(e, ["a", "b"])
    assert b.value.outcome.cause == "invalid_vector"  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "kw",
    [{"batch_size": 0}, {"attempts": 0}],
    ids=["batch_size", "attempts"],
)
async def test_the_numbers_must_be_positive(kw: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        await embed(Script(ok(1)), ["a"], **kw)


async def test_nothing_to_embed_and_a_count_mismatch_are_programming_errors() -> None:
    with pytest.raises(ValueError, match="nothing to embed"):
        await embed(Script(ok(1)), [])
    with pytest.raises(ValueError, match="one token count"):
        await embed_texts(
            Script(ok(1)), TENANT, ["a"], [], PROFILE, batch_size=1, attempts=1, payer="tenant"
        )


# ---- the client: what we send and how each answer is classified --------------------------------


def client_with(transport: httpx.MockTransport) -> GatewayClient:
    c = GatewayClient("http://gateway.invalid", "/v1/embeddings", 5.0)
    c._http = httpx.AsyncClient(base_url="http://gateway.invalid", transport=transport)
    return c


async def test_the_request_names_the_model_the_inputs_the_tenant_the_payer_and_the_residency() -> (
    None
):
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["headers"], seen["body"] = dict(request.headers), json.loads(request.content)
        return httpx.Response(200, json={"model": "m1", "data": [{"embedding": [1, 2, 3]}]})

    out = await client_with(httpx.MockTransport(handler)).embed(
        TENANT, ["hello"], payer="platform", residency_mode="eu", correlation_id="c-9"
    )
    assert out == Embedded(((1.0, 2.0, 3.0),), "m1")
    assert seen["body"] == {"model": MODEL, "input": ["hello"]}
    h = seen["headers"]
    assert isinstance(h, dict)
    assert (h["x-tenant-id"], h["x-payer"], h["x-residency-mode"], h["x-correlation-id"]) == (
        str(TENANT),
        "platform",
        "eu",
        "c-9",
    )


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (
            httpx.Response(429, headers={"retry-after": "7"}, json={}),
            EmbedHold(HoldReason.GATEWAY_QUOTA, 7),
        ),
        (
            httpx.Response(503, json={"error": {"code": "residency_capacity"}}),
            EmbedHold(HoldReason.RESIDENCY_CAPACITY, None),
        ),
        (
            httpx.Response(413, json={}),
            EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "token_limit_exceeded"),
        ),
        (httpx.Response(500, json={}), EmbedRetry()),
        (
            httpx.Response(418, json={}),
            EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "gateway_contract_violation"),
        ),
        (
            httpx.Response(200, content=b"not json"),
            EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "gateway_contract_violation"),
        ),
    ],
    ids=["quota", "residency", "too_long", "5xx", "other_4xx", "not_json"],
)
async def test_every_answer_becomes_an_outcome(response: httpx.Response, expected: object) -> None:
    c = client_with(httpx.MockTransport(lambda request: response))
    assert await c.embed(TENANT, ["x"], payer="tenant") == expected


async def test_no_answer_is_a_retry_and_a_bad_payer_is_refused_before_any_request() -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    c = client_with(httpx.MockTransport(down))
    assert await c.embed(TENANT, ["x"], payer="tenant") == EmbedRetry()
    with pytest.raises(ValueError, match="payer"):
        await c.embed(TENANT, ["x"], payer="somebody")
    await c.aclose()
