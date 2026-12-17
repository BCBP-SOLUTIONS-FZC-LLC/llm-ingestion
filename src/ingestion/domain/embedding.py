"""The Gateway embed answer and what Ingestion does with it (LLD 7.6, EM-4 and EM-6). Pure rules.

The wire shape is R&G's client at commit 05e884e (``src/rag/infrastructure/gateway/client.py``):
``POST /v1/embeddings {"model": "embed", "input": [...]}``, tenant in ``x-tenant-id``, answer
``data[].embedding`` with the model name in ``model``. The refusal codes are R&G's reading of the
Gateway too (``429``, ``503``/``residency_capacity``, ``413``/``context_length_exceeded``).
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from ingestion.domain.reasons import HoldReason, QuarantineReason

RETRY_AFTER_MAX = 3600
"""No caller is told to wait over an hour; a larger peer value is capped (as R&G does)."""


@dataclass(frozen=True)
class Embedded:
    """``200``: one vector per input, in order, and the model name the Gateway returned."""

    vectors: tuple[tuple[float, ...], ...]
    model: str


@dataclass(frozen=True)
class EmbedHold:
    """A hold (EM-6): quota or residency refusal; the workflow waits and starts again."""

    reason: HoldReason
    retry_after_s: int | None = None


@dataclass(frozen=True)
class EmbedQuarantine:
    """Not retryable: the input does not fit the model, or the Gateway broke its contract."""

    reason: QuarantineReason
    cause: str


@dataclass(frozen=True)
class EmbedRetry:
    """``5xx``, a timeout or no answer: retry with backoff, then hold (EM-6)."""


EmbedOutcome = Embedded | EmbedHold | EmbedQuarantine | EmbedRetry


def retry_after(value: str | None) -> int | None:
    """``Retry-After`` as whole seconds (digits only), capped at an hour; anything else is None."""
    if value and value.isascii() and value.isdigit():
        return min(int(value), RETRY_AFTER_MAX)
    return None


def _contract(cause: str) -> EmbedQuarantine:
    return EmbedQuarantine(QuarantineReason.EMBED_FAILURE, cause)


def classify_embed(
    status: int | None, body: Any, retry_after_header: str | None = None
) -> EmbedOutcome:
    """The answer table of EM-6. ``status`` None means no answer (timeout, refused connection)."""
    if status is None:
        return EmbedRetry()
    if status == 429:
        return EmbedHold(HoldReason.GATEWAY_QUOTA, retry_after(retry_after_header))
    code = None
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        code = body["error"].get("code")
    if status == 503 and code == "residency_capacity":
        return EmbedHold(HoldReason.RESIDENCY_CAPACITY, retry_after(retry_after_header))
    if status == 413 or code == "context_length_exceeded":
        return EmbedQuarantine(QuarantineReason.EMBED_FAILURE, "token_limit_exceeded")
    if status >= 500:
        return EmbedRetry()
    if status == 200:
        return _parse(body)
    return _contract("gateway_contract_violation")  # any other 4xx: our request or their contract


def _parse(body: Any) -> EmbedOutcome:
    try:
        model = body["model"]
        vectors = tuple(tuple(float(x) for x in item["embedding"]) for item in body["data"])
    except KeyError, TypeError, ValueError:
        return _contract("gateway_contract_violation")
    if not isinstance(model, str) or not model:
        return _contract("gateway_contract_violation")  # EM-4: the model name must be present
    return Embedded(vectors, model)


def bad_vectors(vectors: Sequence[Sequence[float]], dimension: int) -> list[int]:
    """Indexes of vectors that are the wrong size, not finite, or all zero (EM-4)."""
    return [
        i
        for i, v in enumerate(vectors)
        if len(v) != dimension or not all(math.isfinite(x) for x in v) or not any(v)
    ]
