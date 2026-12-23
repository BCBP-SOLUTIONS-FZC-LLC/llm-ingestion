"""The parse stage's logic (LLD 7.3): route the lane, read, OCR the pages that need it, build IR.

Lanes A and C are read by the sandboxed readers (``DocumentParser``). A page whose text layer fails
the text test, and every page of an image, is lane B: rendered flat on white in the sandbox, read by
the Gateway's ``ocr`` route, and its text cached before the next page is started, under a key built
from the document's hash, the page, the model version, the density, the pixel cap and the prompt
(LLD 7.3 idempotency; the prompt is an addition: another prompt is another answer). A retry, or a
pod that was killed, repeats no finished page. The loop heartbeats from a side task during a model
call, so a healthy page is never rescheduled, and polls ``stop`` to cancel the call (A7.2).

Nothing is written here but the OCR cache: the IR is written by the engine function, after the
caller has drained the verified source stream (the integrity gate, LLD 7.3).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from uuid import UUID

from ingestion.application.ports import DocumentParser, OcrReader, ParsedDoc, WorkingStore
from ingestion.application.source import SourceHold, SourceQuarantine
from ingestion.domain.blocks import text_blocks
from ingestion.domain.ir import Ir, IrPage, validate
from ingestion.domain.ocr import PROMPT_ID, OcrHold, OcrRefused, OcrRetry, OcrText
from ingestion.domain.reasons import HoldReason, QuarantineReason, classify
from ingestion.domain.sniff import Kind
from ingestion.domain.textstruct import script_of

STAGE = "parse"
BACKOFF_CAP_S = 30
_STOP_POLL_S = 0.5


class StopRequested(Exception):  # noqa: N818  (the engine maps it to ``Interrupted``)
    """``stop`` turned true at a page boundary or during a model call: the next attempt resumes."""


@dataclass(frozen=True)
class ParseSettings:
    """The numbers lane B and the empty-yield rule read (LLD 16): provisional design defaults."""

    ocr_model_version: str | None  # `parse.ocr_model_version`: part of the cache key; no default
    ocr_dpi: int
    ocr_max_pixels: int
    ocr_attempts: int = 3
    heartbeat_s: float = 10.0
    max_unreadable_page_ratio: float = 0.5  # `parse.max_unreadable_page_ratio`
    near_empty_chars: int = 20  # `parse.near_empty_chars`


@dataclass(frozen=True)
class Built:
    """The IR and what the run did (counts only: no content, no ids)."""

    ir: Ir
    kind: str
    ocr_pages: int  # pages that went through lane B (cache hits included)
    ocr_calls: int  # Gateway calls made in this run
    cache_hits: int


def refusal(code: str) -> SourceQuarantine:
    """The quarantine of a sandbox refusal or a cap (LLD 22.2): reason, stage and cause."""
    if code in ("password_protected", "corrupt_file"):
        return SourceQuarantine(classify(QuarantineReason.STAGE_FAILURE.value, STAGE, code))
    return SourceQuarantine(classify(QuarantineReason.LIMIT_EXCEEDED.value, STAGE, code))


def cache_key(prefix: str, source_sha256: str, page: int, model: str, dpi: int, pixels: int) -> str:
    """``{prefix}ocr/{sha256}.json``: the LLD's five inputs and the prompt id, hashed."""
    digest = hashlib.sha256(
        "\x1f".join([source_sha256, str(page), model, str(dpi), str(pixels), PROMPT_ID]).encode()
    ).hexdigest()
    return f"{prefix}ocr/{digest}.json"


Beat = Callable[[Mapping[str, int]], None]


async def _with_beats(
    call: Awaitable[object], beat: Callable[[], None], stop: Callable[[], bool] | None,
    every_s: float,
) -> object:  # fmt: skip
    """Await ``call``, heartbeating every ``every_s``; cancel it when ``stop`` is true."""
    task = asyncio.ensure_future(call)
    last = time.monotonic()
    try:
        while True:
            done, _ = await asyncio.wait({task}, timeout=_STOP_POLL_S)
            if done:
                return task.result()
            if stop is not None and stop():
                raise StopRequested
            if time.monotonic() - last >= every_s:
                beat()
                last = time.monotonic()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _read_page(
    tenant_id: UUID, jpeg: bytes, ocr: OcrReader, s: ParseSettings, *, payer: str,
    correlation_id: str, beat: Callable[[], None], stop: Callable[[], bool] | None,
    sleep: Callable[[float], Awaitable[None]],
) -> OcrText | OcrRefused:  # fmt: skip
    for attempt in range(s.ocr_attempts):
        out = await _with_beats(
            ocr.read(tenant_id, jpeg, payer=payer, correlation_id=correlation_id), beat, stop,
            s.heartbeat_s,
        )  # fmt: skip
        if isinstance(out, OcrText | OcrRefused):
            return out
        if isinstance(out, OcrHold):
            raise SourceHold(out.reason)
        assert isinstance(out, OcrRetry)
        if attempt + 1 < s.ocr_attempts:
            await sleep(min(BACKOFF_CAP_S, 2**attempt))
    raise SourceHold(HoldReason.OCR_UNAVAILABLE)  # the route did not answer: wait, never fail


def _ocr_page(number: int, text: str, model: str, s: ParseSettings) -> IrPage:
    blocks = tuple(text_blocks(text))
    letters = sum(c.isalpha() for c in text)
    lang, direction = script_of(text)
    empty = letters < s.near_empty_chars
    return IrPage(
        number, "B", "T3", f"ocr:{model}", s.ocr_model_version or model, lang, direction,
        () if empty else blocks, empty, "ocr_empty" if empty else None,
    )  # fmt: skip


async def build_ir(
    tenant_id: UUID,
    source_sha256: str,
    data: bytes,
    media_type: str,
    extension: str | None,
    *,
    parser: DocumentParser,
    ocr: OcrReader | None,
    cache: WorkingStore,
    prefix: str,
    settings: ParseSettings,
    payer: str = "tenant",
    correlation_id: str = "",
    heartbeat: Beat | None = None,
    stop: Callable[[], bool] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> Built:
    """Parse ``data`` (already verified) into an IR.

    Raises ``SourceQuarantine``, ``SourceHold``, ``StopRequested`` or a sandbox ``LimitExceeded``.

    ``prefix`` is ``{tenant}/ingestion/{version}/``; the OCR cache lives under ``prefix + "ocr/"``.
    """
    beat: Beat = heartbeat or (lambda _counts: None)
    doc = await parser.parse(data, media_type, extension, stop)
    if doc.kind == Kind.LEGACY.value:
        raise SourceQuarantine(classify("unsupported_format", STAGE, "legacy_format"))
    if doc.kind == Kind.NO_LANE.value:
        raise SourceQuarantine(classify("unsupported_format", STAGE, "no_lane"))
    pages: dict[int, IrPage] = {p.page: p for p in doc.pages if p.page is not None}
    counts = {"pages_total": doc.count or len(doc.pages), "pages_done": len(doc.pages),
              "ocr_pages_done": 0}  # fmt: skip
    calls = hits = 0
    if doc.ocr:
        if ocr is None or not settings.ocr_model_version:
            raise SourceHold(HoldReason.OCR_UNAVAILABLE)  # lane B has nowhere to go yet
        beat(counts)
        for number, _why in doc.ocr:
            if stop is not None and stop():
                raise StopRequested
            key = cache_key(
                prefix, source_sha256, number, settings.ocr_model_version, settings.ocr_dpi,
                settings.ocr_max_pixels,
            )  # fmt: skip
            cached = await cache.get(key)
            known: tuple[str, str] | None = None
            if cached is not None:
                try:
                    answer = json.loads(cached)
                    known = (str(answer["text"]), str(answer["model"]))
                except ValueError, KeyError, TypeError:
                    known = None  # a damaged entry is a miss: the page is read again
            if known is not None:
                hits += 1
                text, model = known
            else:
                jpeg = await parser.render(data, number, stop)
                out = await _read_page(
                    tenant_id, jpeg, ocr, settings, payer=payer, correlation_id=correlation_id,
                    beat=lambda: beat(counts), stop=stop, sleep=sleep,
                )  # fmt: skip
                calls += 1
                if isinstance(out, OcrRefused):
                    pages[number] = IrPage(
                        number, "B", "T3", "ocr", settings.ocr_model_version, "und", "ltr", (),
                        True, out.cause,
                    )  # fmt: skip
                    counts["pages_done"] += 1
                    beat(counts)
                    continue
                if out.model != settings.ocr_model_version:
                    # A name that is not the configured one would poison the cache key: stop.
                    raise SourceHold(HoldReason.UNCLASSIFIED)
                text, model = out.text, out.model
                await cache.put(key, json.dumps({"text": text, "model": model}).encode())
            pages[number] = _ocr_page(number, text, model, settings)
            counts["pages_done"] += 1
            counts["ocr_pages_done"] += 1
            beat(counts)
    ordered = _ordered(doc, pages)
    ir = validate(Ir(doc.kind, tuple(ordered)))
    _yield_check(ir, settings)
    return Built(ir, doc.kind, len(doc.ocr), calls, hits)


def _ordered(doc: ParsedDoc, pages: dict[int, IrPage]) -> list[IrPage]:
    if doc.count is None:  # an unpaginated source: the pages in the order they were read
        return list(doc.pages)
    missing = [n for n in range(1, doc.count + 1) if n not in pages]
    if missing:  # the reader handed back neither text nor an OCR request for a page: a defect
        raise SourceQuarantine(classify("stage_failure", STAGE, "corrupt_file"))
    return [pages[n] for n in range(1, doc.count + 1)]


def _yield_check(ir: Ir, s: ParseSettings) -> None:
    """PC-7: too many unreadable pages, or next to no text, is ``empty_extraction``."""
    letters = sum(
        sum(c.isalpha() for c in b.text) + sum(c.isalpha() for r in b.rows for x in r for c in x)
        for p in ir.pages
        for b in p.blocks
    )
    unreadable = ir.needs_review / len(ir.pages)
    if letters < s.near_empty_chars or unreadable > s.max_unreadable_page_ratio:
        raise SourceQuarantine(
            classify(QuarantineReason.EMPTY_EXTRACTION.value, STAGE, "near_empty_yield")
        )
