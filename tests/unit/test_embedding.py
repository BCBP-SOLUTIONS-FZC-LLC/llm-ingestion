"""A4.1, pure part: the Gateway answer table of EM-6, the response checks of EM-4 and R&G's real
profile record. The wire codes are R&G's client at commit 05e884e."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from ingestion.domain import embedding as em
from ingestion.domain.embedding_profile import InvalidProfile, parse_profile
from ingestion.domain.reasons import REGISTRY, HoldReason, QuarantineReason, classify, hold

OK = {"model": "nomic-embed-text", "data": [{"embedding": [1.0, 0.0]}, {"embedding": [0.0, 1.0]}]}


def test_a_200_gives_vectors_in_order_and_the_model_name() -> None:
    out = em.classify_embed(200, OK)
    assert out == em.Embedded(((1.0, 0.0), (0.0, 1.0)), "nomic-embed-text")


@pytest.mark.parametrize(
    "body",
    [None, [], {}, {"model": "m"}, {"data": []}, {"model": "", "data": []},
     {"model": 3, "data": []}, {"model": "m", "data": [{"embedding": ["x"]}]},
     {"model": "m", "data": [{}]}],
)  # fmt: skip
def test_a_200_with_a_broken_body_is_a_contract_violation(body: object) -> None:
    out = em.classify_embed(200, body)
    assert out == em.EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "gateway_contract_violation")


def test_quota_and_residency_refusals_are_holds_and_retry_after_is_capped() -> None:
    assert em.classify_embed(429, None, "7") == em.EmbedHold(HoldReason.GATEWAY_QUOTA, 7)
    assert em.classify_embed(429, None, "999999").retry_after_s == 3600  # type: ignore[union-attr]
    for bad in (None, "", "-1", "soon", "1.5", "٣"):
        assert em.classify_embed(429, None, bad).retry_after_s is None  # type: ignore[union-attr]
    body = {"error": {"code": "residency_capacity"}}
    assert em.classify_embed(503, body) == em.EmbedHold(HoldReason.RESIDENCY_CAPACITY, None)


def test_input_too_large_is_not_retryable_and_names_token_limit_exceeded() -> None:
    want = em.EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "token_limit_exceeded")
    assert em.classify_embed(413, None) == want
    assert em.classify_embed(400, {"error": {"code": "context_length_exceeded"}}) == want


@pytest.mark.parametrize("status", [None, 500, 502, 503, 504, 599])
def test_server_errors_and_no_answer_are_retried(status: int | None) -> None:
    assert em.classify_embed(status, {"error": {"code": "other"}}) == em.EmbedRetry()


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_any_other_4xx_is_our_request_or_their_contract(status: int) -> None:
    out = em.classify_embed(status, {"error": {"code": "x"}})
    assert out == em.EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "gateway_contract_violation")


def test_every_cause_embed_can_raise_survives_the_registry_and_every_hold_is_a_known_reason() -> (
    None
):
    """`quarantine_version` classifies these again; an unknown cause becomes `stage_failure`."""
    for cause in (
        "token_limit_exceeded", "gateway_contract_violation", "model_version_mismatch",
        "invalid_vector",
    ):  # fmt: skip
        c = classify("embed_failure", "embed", cause)
        assert (c.reason, c.stage, c.cause) == (QuarantineReason.EMBED_FAILURE, "embed", cause)
    assert "embed" in REGISTRY[QuarantineReason.EMBED_FAILURE].stages
    for reason in ("retries_exhausted", "gateway_quota", "residency_capacity"):
        assert hold(reason) is HoldReason(reason), reason  # not `unclassified`


def test_bad_vectors_are_wrong_size_not_finite_or_all_zero() -> None:
    v = [[1.0, 0.0], [0.0, 0.0], [math.nan, 1.0], [1.0], [1.0, math.inf], [0.5, 0.5]]
    assert em.bad_vectors(v, 2) == [1, 2, 3, 4]
    assert em.bad_vectors([], 2) == []


def test_r_and_gs_own_catalogue_record_parses_as_our_profile() -> None:
    """The record is R&G's catalogue file at merged c0ca3be (values "proposed", OQ-128)."""
    doc = json.loads(Path("tests/data/rg-embedding-profiles-c0ca3be.json").read_text())
    p = parse_profile(doc["profiles"][0])
    assert (p.profile_id, p.expected_model, p.dimension, p.distance) == (
        "en-nomic-embed-text", "nomic-embed-text", 768, "cosine",
    )  # fmt: skip
    assert p.normalised is True and p.truncation == "none" and p.instruction_mode == "prepend"
    assert (p.tokenizer, (p.model_digest or "")[:16]) == ("bert", "0a109f422b47e3a3")


def test_model_digest_and_tokenizer_are_optional_but_never_blank() -> None:
    doc = json.loads(Path("tests/data/rg-embedding-profiles-c0ca3be.json").read_text())
    rec = dict(doc["profiles"][0])
    for field in ("model_digest", "tokenizer"):
        without = {k: v for k, v in rec.items() if k != field}
        assert getattr(parse_profile(without), field) is None
        for bad in ("", "  ", 5):
            with pytest.raises(InvalidProfile, match=field):
                parse_profile({**rec, field: bad})


def test_the_embed_arguments_are_checked_before_any_call() -> None:
    import asyncio
    import uuid

    from ingestion.application.embed import embed_texts

    doc = json.loads(Path("tests/data/rg-embedding-profiles-c0ca3be.json").read_text())
    p = parse_profile(doc["profiles"][0])

    def run(texts: list[str], counts: list[int], batch_size: int = 16, attempts: int = 3) -> None:
        asyncio.run(
            embed_texts(
                None,  # type: ignore[arg-type]  # never reached: the arguments are refused first
                uuid.uuid4(), texts, counts, p, batch_size=batch_size, attempts=attempts,
                payer="tenant",
            )
        )  # fmt: skip

    with pytest.raises(ValueError, match="at least 1"):
        run(["a"], [1], batch_size=0)
    with pytest.raises(ValueError, match="at least 1"):
        run(["a"], [1], attempts=0)
    with pytest.raises(ValueError, match="nothing to embed"):
        run([], [])
    with pytest.raises(ValueError, match="one token count per text"):
        run(["a", "b"], [1])
