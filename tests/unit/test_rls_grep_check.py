"""CI-2: the gate fires on every session-wide form and passes the transaction-local ones."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "rls_grep_check", Path(__file__).resolve().parents[2] / "scripts" / "rls_grep_check.py"
)
assert spec and spec.loader
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

BAD = [
    "SET app.tenant_id = 'x';",
    "set app.tenant_id TO 'x'",
    "SET SESSION app.tenant_id = 'x'",
    "SET   session   app.tenant_id = 'x'",
    "SELECT set_config('app.tenant_id', $1, false)",
    "select set_config( 'app.tenant_id' , t , FALSE )",
    "await c.execute(\"SELECT set_config('app.tenant_id', $1, false)\", t)",
    "SELECT set_config('app.tenant_id',\n  $1,\n  false)",
]
GOOD = [
    "SET LOCAL app.tenant_id = 'x';",
    "set local app.tenant_id TO 'x'",
    "SELECT set_config('app.tenant_id', $1, true)",
    "-- the policy reads current_setting('app.tenant_id', true)",
    "tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid",
]


@pytest.mark.parametrize("text", BAD)
def test_a_session_wide_form_is_caught(text: str) -> None:
    assert mod.scan_text("f", text), text


@pytest.mark.parametrize("text", GOOD)
def test_a_transaction_local_form_passes(text: str) -> None:
    assert mod.scan_text("f", text) == [], text


def test_the_real_tree_is_clean() -> None:
    root = Path(__file__).resolve().parents[2]
    assert mod.main([str(root / "src"), str(root / "migrations")]) == 0
