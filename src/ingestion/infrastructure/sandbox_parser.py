"""``DocumentParser`` over the parser sandbox: the child process of ``parsing.child`` (SEC-18).

The parent never opens the bytes. It checks a zip's central directory against the caps, starts
``python -I -m ingestion.infrastructure.parsing.child`` through ``sandbox.run_child`` (empty
environment, rlimits, a private empty working directory, no stdin but the document) and reads one
JSON or JPEG result from its stdout. The caps are the caller's (``Limits`` has no defaults).
"""

from __future__ import annotations

import asyncio
import json
import re
import sys
from collections.abc import Callable
from typing import Any

from ingestion.application.ports import ParsedDoc, ParseRefusal
from ingestion.domain.ir import InvalidIr, page_from_dict
from ingestion.domain.sniff import Kind
from ingestion.infrastructure.sandbox import Limits, check_zip, run_child

_MODULE = "ingestion.infrastructure.parsing.child"
_ERR = re.compile(r"ERR (\w+)")
_CODES = frozenset({"password_protected", "corrupt_file", "page_cap", "decompressed_bytes",
                    "expansion_ratio", "child_time", "child_memory"})  # fmt: skip


class SandboxParser:
    """Runs the readers and the page renderer in the sandbox child."""

    def __init__(
        self, limits: Limits, *, ocr_dpi: int, ocr_max_pixels: int, near_empty_chars: int = 20,
        max_cells: int = 2_000_000,
    ) -> None:  # fmt: skip
        """``limits`` are ``parse.max_*``; the rest are ``parse.ocr_dpi`` and friends (LLD 16)."""
        self._limits = limits
        self._dpi, self._max_pixels = ocr_dpi, ocr_max_pixels
        self._near_empty, self._max_cells = near_empty_chars, max_cells

    def _argv(self, *args: object) -> list[str]:
        return [sys.executable, "-I", "-m", _MODULE, *map(str, args)]

    async def _run(self, argv: list[str], data: bytes, stop: Callable[[], bool] | None) -> bytes:
        try:
            return await asyncio.to_thread(run_child, argv, data, self._limits, stop)
        except RuntimeError as exc:  # the child's own refusal is ``ERR <code>`` on its stderr
            m = _ERR.search(str(exc)) if "child exited 3:" in str(exc) else None
            code = m[1] if m and m[1] in _CODES else "corrupt_file"  # a crash is a bad document
            raise ParseRefusal(code) from None

    async def parse(
        self, data: bytes, media_type: str, extension: str | None,
        stop: Callable[[], bool] | None = None,
    ) -> ParsedDoc:  # fmt: skip
        """See ``DocumentParser.parse``."""
        await asyncio.to_thread(check_zip, data, self._limits)  # raises LimitExceeded
        argv = self._argv(
            "parse", media_type or "-", extension or "-", self._limits.max_pages,
            self._near_empty, self._max_cells,
        )  # fmt: skip
        raw = await self._run(argv, data, stop)
        try:
            body: dict[str, Any] = json.loads(raw)
            pages = tuple(page_from_dict(p) for p in body.get("pages", ()))
            ocr = tuple(sorted((int(k), str(v)) for k, v in body.get("ocr", {}).items()))
            count = body.get("count")
            top = self._limits.max_pages
            if (
                body["kind"] not in {k.value for k in Kind}
                or (count is not None and not 0 <= count <= top)
                or len(pages) > max(top, 1_000_000)
                or any(not 1 <= n <= (count or 0) for n, _ in ocr)
            ):
                raise ValueError("the child's answer is out of bounds")
            return ParsedDoc(
                str(body["kind"]), body.get("lane"), body.get("count"), pages, ocr,
                bool(body.get("mismatch", False)),
            )  # fmt: skip
        except ValueError, KeyError, TypeError, InvalidIr:
            raise ParseRefusal("corrupt_file") from None  # the child broke its own contract

    async def render(self, data: bytes, page: int, stop: Callable[[], bool] | None = None) -> bytes:
        """See ``DocumentParser.render``."""
        argv = self._argv("render", page, self._dpi, self._max_pixels)
        return await self._run(argv, data, stop)
