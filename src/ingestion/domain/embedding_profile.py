"""The embedding profile record (ID-27) and the checks it drives (LLD 7.6, EM-7). Pure rules.

R&G sets the profile on generation 1 and returns its id and dimension on C-I1 and C-I2. The field
names follow R&G's own interim catalogue file at commit 05e884e
(``src/rag/infrastructure/embedding/embedding-profiles.json``), whose values are "proposed" (R&G
OQ-128). This module validates a record when one is supplied and invents none; extra keys of R&G's
file (``status``, ``language``, ``query_instruction``) are ignored; ``model_digest`` and
``tokenizer`` are read when present.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ingestion.domain.reasons import Classified, QuarantineReason, classify

DISTANCES = frozenset({"cosine", "dot", "euclid"})
MODES = frozenset({"prepend", "native"})
NORM_TOLERANCE = 1e-3
STAGE = "embed"


class InvalidProfile(ValueError):
    """The record is malformed; the cause names the first bad field."""


@dataclass(frozen=True)
class EmbeddingProfile:
    """ID-27: what a generation's vectors must be."""

    profile_id: str
    version: int
    expected_model: str
    dimension: int
    distance: str
    normalised: bool
    max_input_tokens: int
    truncation: str
    document_instruction: str
    instruction_mode: str
    model_digest: str | None = None  # optional in R&G's catalogue (c0ca3be); never blank
    tokenizer: str | None = (
        None  # the family (R&G: Ollama's tokenizer.ggml.model); not the revision
    )


def _optional(raw: Mapping[str, Any], name: str) -> str | None:
    """An optional text field: absent is None; present must be a non-blank string."""
    if name not in raw:
        return None
    v = raw[name]
    if not isinstance(v, str) or not v.strip():
        raise InvalidProfile(f"{name} must be a non-blank string when present")
    return v


def parse_profile(raw: Any) -> EmbeddingProfile:
    """Strict: a missing or wrong field raises ``InvalidProfile``; truncation must be ``none``."""
    if not isinstance(raw, Mapping):
        raise InvalidProfile("profile is not an object")

    def need(name: str, kind: type) -> Any:
        v = raw.get(name)
        if not isinstance(v, kind) or isinstance(v, bool) and kind is int:
            raise InvalidProfile(f"{name} must be {kind.__name__}")
        return v

    p = EmbeddingProfile(
        need("profile_id", str), need("version", int), need("expected_model", str),
        need("dimension", int), need("distance", str), need("normalised", bool),
        need("max_input_tokens", int), need("truncation", str), need("document_instruction", str),
        need("instruction_mode", str),
        _optional(raw, "model_digest"), _optional(raw, "tokenizer"),
    )  # fmt: skip
    if not p.profile_id or not p.expected_model:
        raise InvalidProfile("profile_id and expected_model must not be empty")
    if p.version < 1 or p.dimension < 1 or p.max_input_tokens < 1:
        raise InvalidProfile("version, dimension and max_input_tokens must be at least 1")
    if p.distance not in DISTANCES:
        raise InvalidProfile(f"distance must be one of {sorted(DISTANCES)}")
    if p.instruction_mode not in MODES:
        raise InvalidProfile(f"instruction_mode must be one of {sorted(MODES)}")
    if p.truncation != "none":
        raise InvalidProfile("truncation must be 'none': a document embed is exact (EM-7)")
    return p


def _embed_failure(cause: str) -> Classified:
    return classify(QuarantineReason.EMBED_FAILURE.value, STAGE, cause)


def check_model(profile: EmbeddingProfile, returned_model: str | None) -> Classified | None:
    """EM-7: the model name the Gateway returned must be the profile's; a mismatch quarantines.

    A name is not a version (EM-7): equal names pass this check, and the fingerprint at activation
    is a separate control that is not built here.
    """
    if returned_model != profile.expected_model:
        return _embed_failure("model_version_mismatch")
    return None


def check_vector(profile: EmbeddingProfile, vector: Sequence[float]) -> Classified | None:
    """``invalid_vector``: wrong dimension, a non-finite value, or not unit length if it must be."""
    if len(vector) != profile.dimension or not all(math.isfinite(x) for x in vector):
        return _embed_failure("invalid_vector")
    if profile.normalised:
        norm = math.sqrt(sum(x * x for x in vector))
        if abs(norm - 1.0) > NORM_TOLERANCE:
            return _embed_failure("invalid_vector")
    return None


def check_input_tokens(profile: EmbeddingProfile, tokens: int) -> Classified | None:
    """``token_limit_exceeded``: an input over the limit is a defect, never cut (EM-7)."""
    if tokens > profile.max_input_tokens:
        return _embed_failure("token_limit_exceeded")
    return None
