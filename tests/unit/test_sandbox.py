"""A3.2: hostile inputs are stopped by the caps and each says which cap (LLD 7.3, 22.2).

The hostile files and child programs are test inputs we write. Memory is enforced by the kernel on
Linux only (macOS ignores RLIMIT_AS), so that case is checked as applied, not as enforced, here.
Not proven on a real node: the network namespace, seccomp and read-only root are Platform's."""

from __future__ import annotations

import io
import sys
import zipfile

import pytest

from ingestion.infrastructure.sandbox import (
    LimitExceeded,
    Limits,
    check_pages,
    check_zip,
    run_child,
)

L = Limits(
    max_pages=100,
    max_decompressed_bytes=1_000_000,
    max_expansion_ratio=50.0,
    max_child_seconds=2,
    child_memory_bytes=512 * 1024 * 1024,
    max_output_bytes=100_000,
)


def zipped(files: dict[str, bytes], method: int = zipfile.ZIP_DEFLATED) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", method) as z:
        for name, data in files.items():
            z.writestr(name, data)
    return buf.getvalue()


def py(code: str) -> list[str]:
    return [sys.executable, "-I", "-c", code]


def test_page_cap() -> None:
    check_pages(100, L)
    with pytest.raises(LimitExceeded) as e:
        check_pages(101, L)
    assert e.value.cause == "page_cap"


def test_a_zip_bomb_is_refused_by_ratio_before_anything_is_inflated() -> None:
    bomb = zipped({"word/document.xml": b"0" * 900_000})  # ~900 KB of zeros deflates to < 1 KB
    with pytest.raises(LimitExceeded) as e:
        check_zip(bomb, L)
    assert e.value.cause == "expansion_ratio"


def test_a_zip_over_the_decompressed_total_is_refused() -> None:
    import os

    noisy = {f"f{i}": os.urandom(400_000) for i in range(3)}  # incompressible: ratio ~1
    with pytest.raises(LimitExceeded) as e:
        check_zip(zipped(noisy, zipfile.ZIP_STORED), L)
    assert e.value.cause == "decompressed_bytes"


def test_an_ordinary_zip_and_a_non_zip_pass() -> None:
    check_zip(zipped({"a.xml": b"<a>hello world</a>" * 3}), L)
    check_zip(b"%PDF-1.7 not a zip", L)


def test_a_child_that_never_stops_is_killed_at_the_time_cap() -> None:
    with pytest.raises(LimitExceeded) as e:
        run_child(py("while True: pass"), b"", L)
    assert e.value.cause == "child_time"
    with pytest.raises(LimitExceeded) as e:
        run_child(py("import time; time.sleep(30)"), b"", L)
    assert e.value.cause == "child_time", "a sleeper is stopped by the wall clock"


def test_a_child_cannot_make_the_parent_hold_more_than_the_output_cap() -> None:
    with pytest.raises(LimitExceeded) as e:
        run_child(py("import sys\nwhile True: sys.stdout.buffer.write(b'x' * 65536)"), b"", L)
    assert e.value.cause == "decompressed_bytes", "the bounded read fired, not the time cap"


def test_a_large_input_does_not_block_the_child_or_the_parent() -> None:
    big = b"y" * 3_000_000
    code = "import sys; sys.stdout.write(str(len(sys.stdin.buffer.read())))"
    assert run_child(py(code), big, L) == b"3000000"


def test_a_child_has_the_caps_an_empty_environment_and_a_private_directory() -> None:
    probe = (
        "import os, resource, sys, json;"
        "print(json.dumps({'cpu': resource.getrlimit(resource.RLIMIT_CPU),"
        " 'nofile': resource.getrlimit(resource.RLIMIT_NOFILE),"
        " 'fsize': resource.getrlimit(resource.RLIMIT_FSIZE),"
        " 'env': dict(os.environ), 'cwd': os.getcwd()}))"
    )
    import json

    got = json.loads(run_child(py(probe), b"", L))
    assert got["cpu"] == [2, 3] and got["nofile"] == [64, 64] and got["fsize"] == [100_000] * 2
    assert not {k for k in got["env"] if k not in {"LC_CTYPE", "__CF_USER_TEXT_ENCODING"}}, got[
        "env"
    ]
    assert "parse-" in got["cwd"]


def test_the_input_reaches_the_child_and_a_failure_is_loud() -> None:
    assert (
        run_child(py("import sys; sys.stdout.write(sys.stdin.read().upper())"), b"abc", L) == b"ABC"
    )
    with pytest.raises(RuntimeError, match="child exited 3"):
        run_child(py("import sys; sys.exit(3)"), b"", L)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="RLIMIT_AS is enforced on Linux")
def test_a_child_over_its_memory_is_stopped() -> None:
    small = Limits(100, 10**6, 50.0, 5, 64 * 1024 * 1024, 10**5)
    with pytest.raises(LimitExceeded) as e:
        run_child(py("x = bytearray(512 * 1024 * 1024)"), b"", small)
    assert e.value.cause == "child_memory"
