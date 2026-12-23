"""Embed a version's chunks in single-tenant batches and validate every answer (LLD 7.6).

Rules EM-1 to EM-6. Returns vectors in input order and the one model name every batch agreed on.
A hold or a quarantine is raised as ``EmbedBlocked``; the engine maps it for the workflow.
Nothing is truncated here (EM-7): an input the model cannot take is the Gateway's ``400``/``413``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from uuid import UUID

from ingestion.application.ports import Embedder
from ingestion.domain.embedding import (
    Embedded,
    EmbedHold,
    EmbedOutcome,
    EmbedQuarantine,
    EmbedRetry,
    bad_vectors,
)
from ingestion.domain.embedding_profile import (
    EmbeddingProfile,
    check_input_tokens,
    check_model,
    check_vector,
)
from ingestion.domain.reasons import HoldReason, QuarantineReason

BACKOFF_CAP_S = 30


class EmbedBlocked(Exception):  # noqa: N818  (it carries the outcome, like Hold and Quarantine)
    """The stage cannot go on: ``outcome`` is a hold or a quarantine."""

    def __init__(self, outcome: EmbedHold | EmbedQuarantine) -> None:
        super().__init__(str(outcome))
        self.outcome = outcome


@dataclass(frozen=True)
class EmbedResult:
    """One vector per input text, in order, and the model name the Gateway returned."""

    vectors: tuple[tuple[float, ...], ...]
    model: str


def _quarantine(cause: str) -> EmbedBlocked:
    return EmbedBlocked(EmbedQuarantine(QuarantineReason.EMBED_FAILURE, cause))


async def embed_texts(
    embedder: Embedder,
    tenant_id: UUID,
    texts: Sequence[str],
    token_counts: Sequence[int],
    profile: EmbeddingProfile,
    *,
    batch_size: int,
    attempts: int,
    payer: str,
    residency_mode: str | None = None,
    correlation_id: str = "",
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    progress: Callable[[int, int], None] | None = None,
) -> EmbedResult:
    """Embed ``texts`` in batches of ``batch_size``; raise ``EmbedBlocked`` on a hold or stop.

    ``token_counts`` are the chunker's counts of each input (CH-4: composed prefix plus text, by the
    embedding model's tokenizer). The Gateway does not refuse an over-limit input, it cuts it
    (R&G OQ-39; seen in ``test_gateway_embed.py``), so the limit is enforced here, before any call.
    """
    if batch_size < 1 or attempts < 1:
        raise ValueError("batch_size and attempts must be at least 1")
    if not texts:
        raise ValueError("nothing to embed: a version with zero chunks is quarantined earlier (CH)")
    if len(token_counts) != len(texts):
        raise ValueError("one token count per text")
    for n in token_counts:
        if (over := check_input_tokens(profile, n)) is not None:
            raise _quarantine(over.cause or "token_limit_exceeded")

    async def call(batch: Sequence[str]) -> Embedded:
        for attempt in range(attempts):
            out: EmbedOutcome = await embedder.embed(
                tenant_id,
                batch,
                payer=payer,
                residency_mode=residency_mode,
                correlation_id=correlation_id,
            )
            if isinstance(out, Embedded):
                return out
            if isinstance(out, EmbedRetry):
                if attempt + 1 < attempts:
                    await sleep(min(BACKOFF_CAP_S, 2**attempt))
                continue
            raise EmbedBlocked(out)  # a refusal is an answer: never retried here (EM-6)
        raise EmbedBlocked(EmbedHold(HoldReason.RETRIES_EXHAUSTED))

    def valid(vectors: Sequence[Sequence[float]]) -> list[int]:
        bad = set(bad_vectors(vectors, profile.dimension))
        bad |= {i for i, v in enumerate(vectors) if i not in bad and check_vector(profile, v)}
        return sorted(bad)

    model: str | None = None
    out_vectors: list[tuple[float, ...]] = []
    for start in range(0, len(texts), batch_size):
        batch = texts[start : start + batch_size]
        got = await call(batch)
        if len(got.vectors) != len(batch):
            raise _quarantine("gateway_contract_violation")  # count must equal the request
        if model is not None and got.model != model:
            raise _quarantine("model_version_mismatch")  # one model across a version's batches
        model = got.model
        if (mismatch := check_model(profile, got.model)) is not None:
            raise _quarantine(mismatch.cause or "model_version_mismatch")
        vectors = list(got.vectors)
        for i in valid(vectors):  # isolate a bad vector by sending it alone (EM-4)
            single = await call(batch[i : i + 1])
            if single.model != model or len(single.vectors) != 1 or valid(single.vectors):
                raise _quarantine("invalid_vector")
            vectors[i] = single.vectors[0]
        out_vectors.extend(vectors)
        if progress is not None:  # after each batch; it may raise to stop the stage
            progress(start, len(batch))
    assert model is not None  # texts is not empty, so one batch ran
    return EmbedResult(tuple(out_vectors), model)
