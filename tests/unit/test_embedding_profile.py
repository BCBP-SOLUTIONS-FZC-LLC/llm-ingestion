"""A4.2: the profile record of ID-27 and the checks it drives. The values are test inputs: the real
model, dimension and limits wait on Platform and the Gateway owner (R&G OQ-128), so this is built,
not proven on a real profile."""

from __future__ import annotations

import math

import pytest

from ingestion.domain import embedding_profile as ep

GOOD = {
    "profile_id": "en-nomic-embed-text@1", "version": 1, "expected_model": "nomic-embed-text",
    "dimension": 4, "distance": "cosine", "normalised": True, "max_input_tokens": 512,
    "truncation": "none", "document_instruction": "search_document: ", "instruction_mode": "prepend",
}  # fmt: skip


def test_a_complete_record_parses_to_every_field_of_id_27() -> None:
    p = ep.parse_profile(GOOD)
    assert (p.profile_id, p.version, p.dimension, p.distance, p.normalised) == (
        "en-nomic-embed-text@1", 1, 4, "cosine", True,
    )  # fmt: skip
    assert (p.expected_model, p.max_input_tokens, p.truncation) == ("nomic-embed-text", 512, "none")
    assert (p.document_instruction, p.instruction_mode) == ("search_document: ", "prepend")


@pytest.mark.parametrize("missing", sorted(GOOD))
def test_every_field_is_required(missing: str) -> None:
    with pytest.raises(ep.InvalidProfile, match=missing):
        ep.parse_profile({k: v for k, v in GOOD.items() if k != missing})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("version", 0), ("version", True), ("version", "1"), ("dimension", 0), ("dimension", 4.0),
        ("max_input_tokens", 0), ("distance", "manhattan"), ("instruction_mode", "append"),
        ("profile_id", ""), ("expected_model", ""), ("normalised", "yes"),
    ],
)  # fmt: skip
def test_a_wrong_value_is_refused(field: str, value: object) -> None:
    with pytest.raises(ep.InvalidProfile):
        ep.parse_profile({**GOOD, field: value})


@pytest.mark.parametrize("truncation", ["truncate", "end", "", "None", "NONE"])
def test_truncation_must_be_none_a_document_embed_is_exact(truncation: str) -> None:
    with pytest.raises(ep.InvalidProfile, match="truncation"):
        ep.parse_profile({**GOOD, "truncation": truncation})


def test_not_an_object_is_refused() -> None:
    for raw in (None, [], "x", 3):
        with pytest.raises(ep.InvalidProfile):
            ep.parse_profile(raw)


def test_a_model_mismatch_quarantines_embed_failure_model_version_mismatch() -> None:
    p = ep.parse_profile(GOOD)
    assert ep.check_model(p, "nomic-embed-text") is None
    for returned in ("nomic-embed-text-v2", "", None):
        c = ep.check_model(p, returned)
        assert c is not None and (c.reason.value, c.cause) == (
            "embed_failure", "model_version_mismatch",
        )  # fmt: skip


def test_vectors_are_checked_for_dimension_finiteness_and_unit_length() -> None:
    p = ep.parse_profile(GOOD)
    assert ep.check_vector(p, [1.0, 0.0, 0.0, 0.0]) is None
    assert ep.check_vector(p, [0.5, 0.5, 0.5, 0.5]) is None
    for bad in (
        [1.0, 0.0, 0.0],
        [1.0] * 5,
        [math.nan, 0, 0, 0],
        [math.inf, 0, 0, 0],
        [2.0, 0, 0, 0],
    ):
        c = ep.check_vector(p, bad)
        assert c is not None and c.cause == "invalid_vector", bad
    raw = ep.parse_profile({**GOOD, "normalised": False})
    assert ep.check_vector(raw, [2.0, 0.0, 0.0, 0.0]) is None, "unit length only when required"


def test_an_input_over_the_token_limit_is_a_defect_not_cut() -> None:
    p = ep.parse_profile(GOOD)
    assert ep.check_input_tokens(p, 512) is None
    c = ep.check_input_tokens(p, 513)
    assert c is not None and (c.reason.value, c.cause) == ("embed_failure", "token_limit_exceeded")
