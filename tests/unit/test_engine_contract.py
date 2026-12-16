"""A2.5: the engine's shape is checked in and moves only with ``ENGINE_API_VERSION`` (LLD 9.2).

The same rule R&G keeps (``tests/unit/test_engine_contract.py``): change a function, model or
error and this fails until the version is bumped and ``make engine-snapshot`` is run.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import ingestion.engine as engine
from ingestion.engine.shape import shape

SNAPSHOT = Path(engine.__file__).parent / "api_snapshot.json"


def test_the_shape_matches_the_snapshot() -> None:
    snap = json.loads(SNAPSHOT.read_text())
    assert snap["shape"] == shape(), (
        "the engine's public shape moved: bump ENGINE_API_VERSION, then run `make engine-snapshot`"
    )


def test_the_snapshot_names_the_current_version() -> None:
    assert json.loads(SNAPSHOT.read_text())["version"] == engine.ENGINE_API_VERSION


def test_the_version_is_semantic() -> None:
    assert re.fullmatch(r"\d+\.\d+\.\d+", engine.ENGINE_API_VERSION)


def test_a_moved_shape_would_be_caught(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    """The check is not vacuous: change one signature and the comparison differs."""
    before = shape()
    monkeypatch.setattr(engine, "__all__", [n for n in engine.__all__ if n != "release_hold"])
    assert shape() != before


def test_the_engine_names_every_control_function_of_this_slice() -> None:
    for name in ("admit_version", "version_state", "record_hold", "release_hold",
                 "quarantine_version"):  # fmt: skip
        assert name in engine.__all__


def test_no_temporal_in_the_engine() -> None:
    import ast

    for py in Path(engine.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(py.read_text())):
            names = (
                [a.name for a in node.names] if isinstance(node, ast.Import)
                else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            )  # fmt: skip
            assert not [n for n in names if n.split(".")[0] == "temporalio"], py.name


def test_the_shape_refuses_a_public_name_that_is_not_a_function_model_or_error(monkeypatch) -> None:  # type: ignore[no-untyped-def]
    monkeypatch.setattr(engine, "NOT_PUBLIC_API", 3, raising=False)
    monkeypatch.setattr(engine, "__all__", [*engine.__all__, "NOT_PUBLIC_API"])
    import pytest

    with pytest.raises(TypeError, match="NOT_PUBLIC_API"):
        shape()
