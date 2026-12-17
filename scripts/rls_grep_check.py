"""CI-2: no session-wide ``app.tenant_id`` anywhere in ``src`` or ``migrations``.

Forbidden: ``SET app.tenant_id`` and ``SET SESSION app.tenant_id`` (any spelling of case or
whitespace), and ``set_config('app.tenant_id', ..., false)``. Allowed: ``SET LOCAL`` and
``set_config(..., true)``. A call that passes the third argument through a variable cannot be
seen by a text check; the transaction-local binding is done by ``pgcommon``, and the tenant-binding
probe at start-up covers the rest.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

SET_FORM = re.compile(r"\bset\s+(session\s+)?app\.tenant_id\b", re.IGNORECASE)
CONFIG_FORM = re.compile(
    r"set_config\s*\(\s*['\"]app\.tenant_id['\"][^;]*?,\s*(false|'false'|\"false\"|'f'|0)\s*\)",
    re.IGNORECASE | re.DOTALL,
)


def scan_text(name: str, text: str) -> list[str]:
    """Violations in one file's text, as ``name:line: reason``."""
    found = []
    for pattern, why in (
        (SET_FORM, "session-wide SET"),
        (CONFIG_FORM, "set_config with is_local false"),
    ):
        for m in pattern.finditer(text):
            found.append(f"{name}:{text.count(chr(10), 0, m.start()) + 1}: {why} of app.tenant_id")
    return found


def main(roots: list[str]) -> int:
    """Scan every ``.py`` and ``.sql`` file under ``roots``; print violations; return the exit code."""
    found: list[str] = []
    for root in roots:
        for path in sorted(Path(root).rglob("*")):
            if path.suffix in {".py", ".sql"}:
                found += scan_text(str(path), path.read_text(encoding="utf-8"))
    for line in found:
        print(f"rls-check: {line}")
    if not found:
        print("rls-check ok")
    return 1 if found else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:] or ["src", "migrations"]))
