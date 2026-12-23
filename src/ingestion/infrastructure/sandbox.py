"""Parser sandbox limits (LLD 7.3, SEC-18): the part a process can enforce on its own.

Caps are *to be measured* (LLD 16), so ``Limits`` has no defaults: the caller passes the
configured values. A breach raises ``LimitExceeded`` whose ``cause`` is a ``limit_exceeded`` cause
of LLD 22.2, never retried and never silent. Not here: the network namespace, the read-only root,
the seccomp profile and the non-root user; those belong to the node and are Platform's (OQ-2).
"""

from __future__ import annotations

import io
import os
import resource
import signal
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class Limits:
    """The hard caps of one parse. Every field is required: none is invented here."""

    max_pages: int
    max_decompressed_bytes: int
    max_expansion_ratio: float
    max_child_seconds: int
    child_memory_bytes: int
    max_output_bytes: int
    max_open_files: int = 64


class LimitExceeded(Exception):
    """A cap was hit. ``cause`` is one of the five of LLD 22.2 (``limit_exceeded`` reason)."""

    def __init__(self, cause: str, detail: str = "") -> None:
        super().__init__(f"{cause}: {detail}" if detail else cause)
        self.cause = cause


class ChildStopped(Exception):  # noqa: N818  (the caller maps it to ``Interrupted``)
    """The caller's ``stop`` became true while the child ran; the child was killed."""


def check_pages(pages: int, limits: Limits) -> None:
    """``page_cap``: more pages than the cap."""
    if pages > limits.max_pages:
        raise LimitExceeded("page_cap", f"{pages} pages, cap {limits.max_pages}")


def check_zip(data: bytes, limits: Limits) -> None:
    """``decompressed_bytes`` and ``expansion_ratio`` of a zip, from its central directory.

    Nothing is inflated. A file that is not a zip is not this check's business.
    """
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        return
    with zf:
        total = 0
        for info in zf.infolist():
            total += info.file_size
            if total > limits.max_decompressed_bytes:
                raise LimitExceeded("decompressed_bytes", f"over {limits.max_decompressed_bytes}")
            if (
                info.compress_size
                and info.file_size / info.compress_size > limits.max_expansion_ratio
            ):
                raise LimitExceeded("expansion_ratio", f"{info.filename} over the ratio cap")
            if not info.compress_size and info.file_size > 0:
                raise LimitExceeded("expansion_ratio", f"{info.filename} has no compressed size")


def _apply(limits: Limits) -> None:
    """Runs in the child before exec: rlimits on CPU time, open files, file size and memory."""
    cpu = limits.max_child_seconds  # soft: SIGXCPU; hard one second later: SIGKILL
    resource.setrlimit(resource.RLIMIT_CPU, (cpu, cpu + 1))
    resource.setrlimit(resource.RLIMIT_NOFILE, (limits.max_open_files, limits.max_open_files))
    resource.setrlimit(resource.RLIMIT_FSIZE, (limits.max_output_bytes, limits.max_output_bytes))
    if sys.platform.startswith("linux"):  # macOS does not enforce RLIMIT_AS
        resource.setrlimit(resource.RLIMIT_AS, (limits.child_memory_bytes,) * 2)
    os.setsid()


def run_child(
    argv: list[str], stdin: bytes, limits: Limits, stop: Callable[[], bool] | None = None
) -> bytes:
    """Run ``argv`` with the caps, an empty environment and a private working directory.

    Output is read with a bound: past ``max_output_bytes`` the child's whole process group is
    killed, so the parent never holds more than the cap plus one read. Wall-clock time is
    ``max_child_seconds`` plus one second over the CPU cap. A non-zero exit that is not a cap is a
    plain ``RuntimeError``. ``stop`` is polled while the child runs (from this thread: it must be
    cheap and thread-safe); when it turns true the child is killed and ``ChildStopped`` is raised.
    """
    out = bytearray()
    err = bytearray()
    overflow = threading.Event()
    with tempfile.TemporaryDirectory(prefix="parse-") as work:
        proc = subprocess.Popen(  # noqa: S603  (argv is the parser's own, never user input)
            argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            cwd=work, env={}, preexec_fn=lambda: _apply(limits),
        )  # fmt: skip
        assert proc.stdin and proc.stdout and proc.stderr

        def feed() -> None:
            try:
                proc.stdin.write(stdin)  # type: ignore[union-attr]
                proc.stdin.close()  # type: ignore[union-attr]
            except BrokenPipeError, ValueError:
                pass  # the child stopped reading: its exit says why

        def drain_out() -> None:
            while chunk := proc.stdout.read(65536):  # type: ignore[union-attr]
                out.extend(chunk)
                if len(out) > limits.max_output_bytes:
                    overflow.set()
                    _kill(proc)
                    return

        def drain_err() -> None:
            while chunk := proc.stderr.read(4096):  # type: ignore[union-attr]
                err.extend(chunk)
                del err[:-4096]  # only the tail is kept

        threads = [threading.Thread(target=f, daemon=True) for f in (feed, drain_out, drain_err)]
        for t in threads:
            t.start()
        deadline = time.monotonic() + limits.max_child_seconds + 1
        try:
            while True:
                try:
                    proc.wait(timeout=0.2)
                    break
                except subprocess.TimeoutExpired:
                    if stop is not None and stop():
                        _kill(proc)
                        proc.wait()
                        raise ChildStopped from None
                    if time.monotonic() >= deadline:
                        _kill(proc)
                        proc.wait()
                        raise LimitExceeded(
                            "child_time", f"over {limits.max_child_seconds} s"
                        ) from None
        finally:
            for t in threads:
                t.join(timeout=5)
    if overflow.is_set():
        raise LimitExceeded("decompressed_bytes", f"output over {limits.max_output_bytes} bytes")
    if proc.returncode == -signal.SIGXCPU:
        raise LimitExceeded("child_time", "stopped at the CPU cap")
    if proc.returncode != 0:
        msg = bytes(err).decode(errors="replace")
        if "MemoryError" in msg:
            raise LimitExceeded("child_memory", "the child ran out of its address space")
        raise RuntimeError(f"child exited {proc.returncode}: {msg[-200:]}")
    return bytes(out)


def _kill(proc: subprocess.Popen[bytes]) -> None:
    """Kill the child's whole process group (it is its own session leader, ``_apply``)."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
