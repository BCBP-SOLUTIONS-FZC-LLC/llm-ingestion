"""Run the parser child's own code in this process, so coverage can see it.

The readers in ``ingestion.infrastructure.parsing`` run only inside the sandbox child, a separate
process that coverage does not measure (and that has an empty environment on purpose). This
replaces ``sandbox.run_child`` for one test variant: the same ``child.main`` with the same stdin
and stdout, no process boundary, no rlimits. It proves the readers, not the isolation; every test
that uses it also has a variant through the real sandbox.
"""

from __future__ import annotations

import io
import sys
from collections.abc import Callable

from ingestion.infrastructure.parsing import child
from ingestion.infrastructure.sandbox import Limits

MODULE = "ingestion.infrastructure.parsing.child"


def run_child_in_process(
    argv: list[str], stdin: bytes, limits: Limits, stop: Callable[[], bool] | None = None
) -> bytes:
    """Same contract as ``sandbox.run_child``: the child's stdout, or ``RuntimeError`` on a non-zero exit."""
    args = argv[argv.index(MODULE) + 1 :]
    out, err = io.BytesIO(), io.StringIO()
    stdout = io.TextIOWrapper(out, encoding="utf-8", write_through=True)
    real = sys.stdin, sys.stdout, sys.stderr
    sys.stdin = io.TextIOWrapper(io.BytesIO(stdin))
    sys.stdout, sys.stderr = stdout, err
    try:
        code = child.main(args)
    except Exception as exc:  # the real child dies with a traceback and a non-zero status
        raise RuntimeError(f"child exited 1: {type(exc).__name__}") from None
    finally:
        sys.stdin, sys.stdout, sys.stderr = real
    stdout.flush()
    if code != 0:
        raise RuntimeError(f"child exited {code}: {err.getvalue().strip()}")
    return out.getvalue()
