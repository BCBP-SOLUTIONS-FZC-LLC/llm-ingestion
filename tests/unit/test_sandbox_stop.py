"""The parent's side of the sandbox: a stop kills the child, and a child that ignores its input
does not break the parent. Real child processes (the same `run_child` the parser uses)."""

from __future__ import annotations

import sys
import time

import pytest

from ingestion.infrastructure.sandbox import ChildStopped, Limits, run_child

L = Limits(
    max_pages=100, max_decompressed_bytes=10**6, max_expansion_ratio=50.0, max_child_seconds=20,
    child_memory_bytes=512 * 1024 * 1024, max_output_bytes=100_000,
)  # fmt: skip


def py(code: str) -> list[str]:
    return [sys.executable, "-I", "-c", code]


def test_a_stop_asked_while_the_child_runs_kills_it_and_is_not_a_limit() -> None:
    started = time.monotonic()
    asked = iter([False, False, True])
    with pytest.raises(ChildStopped):
        run_child(py("import time; time.sleep(60)"), b"", L, stop=lambda: next(asked, True))
    assert time.monotonic() - started < 15, "killed at the stop, not at the 20 s time cap"


def test_a_child_that_exits_without_reading_its_input_is_its_own_exit_status() -> None:
    out = run_child(py("pass"), b"z" * 20_000_000, L)  # far more than a pipe holds
    assert out == b"", (
        "the broken pipe on our write is not an error: the exit status is the verdict"
    )
    with pytest.raises(RuntimeError, match="child exited 4"):
        run_child(py("import sys; sys.exit(4)"), b"z" * 20_000_000, L)
