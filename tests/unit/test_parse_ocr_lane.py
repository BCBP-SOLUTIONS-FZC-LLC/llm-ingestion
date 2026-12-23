"""Lane B of ``build_ir`` (LLD 7.3): the page cache, the holds, the stop and the heartbeat.

The OCR answers here are scripted, so this proves our own orchestration only: when a page is read,
cached, refused, held or retried, and what the run counts. It proves nothing about any OCR model or
about R&G's route (``tests/realmodel/test_ingest_gateway.py`` runs against the real route where it
exists, and R&G's route is not on GitHub: tracker 4b, open item B5). The pages are rendered by the
real parser readers (in this process, see ``support_inprocess_child``) from a public scanned
document, and the cache is a plain mapping behind the working-store port.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path

import httpx
import pytest

from ingestion.application.parse import (
    ParseSettings,
    StopRequested,
    build_ir,
    cache_key,
)
from ingestion.application.source import SourceHold
from ingestion.domain.ocr import OcrHold, OcrRefused, OcrRetry, OcrText
from ingestion.domain.reasons import HoldReason
from ingestion.infrastructure.ocr_client import MODEL, GatewayOcrClient
from ingestion.infrastructure.sandbox import Limits
from ingestion.infrastructure.sandbox_parser import SandboxParser
from tests.support_inprocess_child import run_child_in_process

SCAN = (
    Path(__file__).parents[2]
    / "docs/test-documents/04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"
)
PAGES = 8
TENANT = uuid.uuid4()
SHA = "ab" * 32
PREFIX = f"{TENANT}/ingestion/{uuid.uuid4()}/"
TEXT = "SPECIFICATIONS FOR FRAME HOUSES\n\nExcavation and masonry, as the architect directs."
SETTINGS = ParseSettings(ocr_model_version="m1", ocr_dpi=40, ocr_max_pixels=300_000)
LIMITS = Limits(
    max_pages=500, max_decompressed_bytes=1 << 30, max_expansion_ratio=100.0,
    max_child_seconds=120, child_memory_bytes=4 << 30, max_output_bytes=64 << 20,
)  # fmt: skip


class Mem:
    """The working store as a mapping: ``get`` and ``put`` are all lane B uses."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    async def put(self, key: str, body: bytes) -> None:
        self.objects[key] = body

    async def get(self, key: str) -> bytes | None:
        return self.objects.get(key)


class Script:
    """An ``OcrReader`` that answers from a list and records its calls."""

    def __init__(self, *answers: object, delay_s: float = 0.0) -> None:
        self.answers = list(answers)
        self.calls = 0
        self.delay_s = delay_s

    async def read(
        self, tenant_id: uuid.UUID, jpeg: bytes, *, payer: str, correlation_id: str = ""
    ):  # type: ignore[no-untyped-def]
        self.calls += 1
        assert jpeg[:3] == b"\xff\xd8\xff", "a JPEG goes to the route"
        if self.delay_s:
            await asyncio.sleep(self.delay_s)
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


@pytest.fixture
def parser(monkeypatch: pytest.MonkeyPatch) -> SandboxParser:
    monkeypatch.setattr("ingestion.infrastructure.sandbox_parser.run_child", run_child_in_process)
    return SandboxParser(LIMITS, ocr_dpi=SETTINGS.ocr_dpi, ocr_max_pixels=SETTINGS.ocr_max_pixels)


async def no_sleep(_s: float) -> None:
    return None


async def run(parser: SandboxParser, ocr: object, cache: Mem | None = None, **kw: object):  # type: ignore[no-untyped-def]
    args: dict[str, object] = {
        "parser": parser, "ocr": ocr, "cache": cache if cache is not None else Mem(),
        "prefix": PREFIX, "settings": SETTINGS, "sleep": no_sleep,
    }  # fmt: skip
    args.update(kw)
    return await build_ir(TENANT, SHA, SCAN.read_bytes(), "application/pdf", None, **args)  # type: ignore[arg-type]


async def test_every_page_is_read_once_then_a_second_run_reads_none_from_the_route(
    parser: SandboxParser,
) -> None:
    cache = Mem()
    first = await run(parser, Script(OcrText(TEXT, "m1")), cache)
    assert (first.ocr_pages, first.ocr_calls, first.cache_hits) == (PAGES, PAGES, 0)
    assert len(cache.objects) == PAGES
    again = Script(OcrText(TEXT, "m1"))
    second = await run(parser, again, cache)
    assert (second.ocr_calls, second.cache_hits, again.calls) == (0, PAGES, 0)
    assert [p.page for p in second.ir.pages] == list(range(1, PAGES + 1))


async def test_a_damaged_cache_entry_is_a_miss_and_the_page_is_read_again(
    parser: SandboxParser,
) -> None:
    cache = Mem()
    await run(parser, Script(OcrText(TEXT, "m1")), cache)
    key = cache_key(PREFIX, SHA, 3, "m1", SETTINGS.ocr_dpi, SETTINGS.ocr_max_pixels)
    cache.objects[key] = b"{not json"
    again = Script(OcrText(TEXT, "m1"))
    out = await run(parser, again, cache)
    assert (out.ocr_calls, out.cache_hits) == (1, PAGES - 1)
    assert json.loads(cache.objects[key])["text"] == TEXT, "the entry is rewritten"


async def test_a_page_the_route_refuses_is_flagged_for_review_and_the_rest_are_read(
    parser: SandboxParser,
) -> None:
    out = await run(
        parser,
        Script(
            OcrText(TEXT, "m1"),
            OcrText(TEXT, "m1"),
            OcrRefused("gateway_contract_violation"),
            OcrText(TEXT, "m1"),
        ),
    )
    refused = [p for p in out.ir.pages if p.needs_review]
    assert [p.page for p in refused] == [3]


async def test_a_hold_from_the_route_is_a_hold_never_a_failed_page(parser: SandboxParser) -> None:
    with pytest.raises(SourceHold) as e:
        await run(parser, Script(OcrHold(HoldReason.GATEWAY_QUOTA, 5)))
    assert e.value.reason is HoldReason.GATEWAY_QUOTA


async def test_no_answer_is_retried_with_backoff_then_held(parser: SandboxParser) -> None:
    slept: list[float] = []

    async def sleep(s: float) -> None:
        slept.append(s)

    ocr = Script(OcrRetry())
    with pytest.raises(SourceHold) as e:
        await run(parser, ocr, sleep=sleep)
    assert e.value.reason is HoldReason.OCR_UNAVAILABLE
    assert (ocr.calls, slept) == (SETTINGS.ocr_attempts, [1, 2]), "three attempts, two waits"


async def test_a_model_name_that_is_not_the_configured_one_holds_before_it_poisons_the_cache(
    parser: SandboxParser,
) -> None:
    cache = Mem()
    with pytest.raises(SourceHold) as e:
        await run(parser, Script(OcrText(TEXT, "another-model")), cache)
    assert e.value.reason is HoldReason.UNCLASSIFIED
    assert cache.objects == {}


async def test_no_route_or_no_model_version_holds_before_any_page_is_rendered(
    parser: SandboxParser,
) -> None:
    with pytest.raises(SourceHold) as e:
        await run(parser, None)
    assert e.value.reason is HoldReason.OCR_UNAVAILABLE
    with pytest.raises(SourceHold):
        await run(parser, Script(OcrText(TEXT, "m1")), settings=ParseSettings(None, 40, 300_000))


async def test_a_stop_between_pages_ends_the_run_and_keeps_what_was_read(
    parser: SandboxParser,
) -> None:
    cache, ocr = Mem(), Script(OcrText(TEXT, "m1"))

    with pytest.raises(StopRequested):
        await run(parser, ocr, cache, stop=lambda: ocr.calls >= 2)
    assert ocr.calls == 2 and len(cache.objects) == 2, "the finished pages are in the cache"


async def test_a_slow_call_heartbeats_and_a_stop_cancels_it(parser: SandboxParser) -> None:
    beats: list[dict[str, int]] = []
    slow = Script(OcrText(TEXT, "m1"), delay_s=1.3)
    fast_beats = ParseSettings("m1", 40, 300_000, heartbeat_s=0.2)
    with pytest.raises(StopRequested):
        await run(
            parser,
            slow,
            settings=fast_beats,
            heartbeat=lambda c: beats.append(dict(c)),
            stop=lambda: len(beats) >= 3,
        )
    assert len(beats) >= 3, "the heartbeat fires while the call is in flight"
    assert beats[0]["pages_total"] == PAGES


# ---- the client: one request, the contract of R&G's answer of 22 December 2026 ----------------


def client_with(handler: httpx.MockTransport) -> GatewayOcrClient:
    c = GatewayOcrClient("http://gateway.invalid", "/v1/chat/completions", 5.0)
    c._http = httpx.AsyncClient(base_url="http://gateway.invalid", transport=handler)
    return c


async def test_the_request_is_a_chat_call_with_a_jpeg_data_url_and_the_tenant_headers() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["headers"] = dict(request.headers)
        seen["body"] = json.loads(request.content)
        return httpx.Response(
            200, json={"model": "m1", "choices": [{"message": {"content": "page text"}}]}
        )

    out = await client_with(httpx.MockTransport(handler)).read(
        TENANT, b"\xff\xd8\xff-jpeg", payer="tenant", correlation_id="c-1"
    )
    assert out == OcrText("page text", "m1")
    body = seen["body"]
    assert isinstance(body, dict) and body["model"] == MODEL
    parts = body["messages"][0]["content"]  # type: ignore[index]
    assert [p["type"] for p in parts] == ["text", "image_url"]
    assert parts[1]["image_url"]["url"].startswith("data:image/jpeg;base64,")
    headers = seen["headers"]
    assert isinstance(headers, dict)
    assert (headers["x-tenant-id"], headers["x-payer"], headers["x-correlation-id"]) == (
        str(TENANT),
        "tenant",
        "c-1",
    )


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (
            httpx.Response(429, headers={"retry-after": "7"}, json={}),
            OcrHold(HoldReason.GATEWAY_QUOTA, 7),
        ),
        (httpx.Response(404, json={}), OcrHold(HoldReason.OCR_UNAVAILABLE)),
        (httpx.Response(403, json={}), OcrHold(HoldReason.OCR_UNAVAILABLE)),
        (httpx.Response(503, json={}), OcrRetry()),
        (httpx.Response(400, json={}), OcrRefused("gateway_contract_violation")),
        (httpx.Response(200, json={"choices": []}), OcrRefused("gateway_contract_violation")),
        (httpx.Response(200, content=b"not json"), OcrRefused("gateway_contract_violation")),
    ],
    ids=["quota", "no_route", "forbidden", "5xx", "bad_page", "empty_choices", "not_json"],
)
async def test_every_answer_becomes_an_outcome(response: httpx.Response, expected: object) -> None:
    c = client_with(httpx.MockTransport(lambda request: response))
    assert await c.read(TENANT, b"\xff\xd8\xff", payer="platform") == expected


async def test_no_answer_is_a_retry_and_a_bad_payer_is_refused_before_any_request() -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    c = client_with(httpx.MockTransport(down))
    assert await c.read(TENANT, b"\xff\xd8\xff", payer="tenant") == OcrRetry()
    with pytest.raises(ValueError, match="payer"):
        await c.read(TENANT, b"\xff\xd8\xff", payer="somebody")
    await c.aclose()
