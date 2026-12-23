"""The Gateway ``ocr`` answer and what Ingestion does with it (LLD 7.3 lane B). Pure rules.

The wire shape is R&G's answer of 22 December 2026 (local, not merged on their side): a chat call
on the OpenAI schema, ``model: "ocr"``, one user message with a text part and an ``image_url`` part
whose url is a ``data:`` JPEG. The answer is a chat completion: the text is
``choices[0].message.content`` and the model's name is ``model``. The refusal codes follow the
embed route's (``429``, ``503``/``residency_capacity``); this module reads them the same way. Not
verified against the Gateway's route files (R&G's change is not merged): the real route is the test.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ingestion.domain.embedding import retry_after
from ingestion.domain.reasons import HoldReason

PROMPT_ID = "transcribe-1"
"""Names the instruction text below. Part of the page cache key: another prompt, another answer."""
PROMPT = (
    "Transcribe all the text on this page exactly as written, in reading order. "
    "Separate paragraphs with a blank line. Write a table as one line per row with the cells "
    "separated by a tab character. Output only the transcription: no comments, no description."
)


@dataclass(frozen=True)
class OcrText:
    """``200``: the page's text and the model name the Gateway returned."""

    text: str
    model: str


@dataclass(frozen=True)
class OcrHold:
    """A hold: the route is absent, busy, over quota or out of capacity (never a failed page)."""

    reason: HoldReason
    retry_after_s: int | None = None


@dataclass(frozen=True)
class OcrRetry:
    """``5xx``, a timeout or no answer: retry with backoff, then hold."""


@dataclass(frozen=True)
class OcrRefused:
    """The Gateway refused this page or broke its contract; not retryable."""

    cause: str


OcrOutcome = OcrText | OcrHold | OcrRetry | OcrRefused


def classify_ocr(
    status: int | None, body: Any, retry_after_header: str | None = None
) -> OcrOutcome:
    """The answer table. ``status`` None means no answer (timeout, refused connection)."""
    if status is None:
        return OcrRetry()
    if status == 429:
        return OcrHold(HoldReason.GATEWAY_QUOTA, retry_after(retry_after_header))
    code = None
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        code = body["error"].get("code")
    if status == 503 and code == "residency_capacity":
        return OcrHold(HoldReason.RESIDENCY_CAPACITY, retry_after(retry_after_header))
    if status == 404:
        return OcrHold(HoldReason.OCR_UNAVAILABLE)  # no such route yet (LLD OQ-4)
    if status >= 500:
        return OcrRetry()
    if status == 200:
        try:
            text = body["choices"][0]["message"]["content"]
            model = body["model"]
        except KeyError, IndexError, TypeError:
            return OcrRefused("gateway_contract_violation")
        if not isinstance(text, str) or not isinstance(model, str) or not model:
            return OcrRefused("gateway_contract_violation")
        return OcrText(text, model)
    if status in (400, 413, 422):
        return OcrRefused("gateway_contract_violation")  # this page, not the route
    return OcrHold(HoldReason.OCR_UNAVAILABLE)  # 401, 403, 408 ...: never a failed good page
