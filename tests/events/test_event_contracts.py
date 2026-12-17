"""A1.10: the event schemas in ``schemas/events`` are the ones ``api/asyncapi.yaml`` declares, and
every message the file names has a schema (LLD 11.6: AsyncAPI is the source of truth)."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[2]
ASYNC = yaml.safe_load((ROOT / "api/asyncapi.yaml").read_text())
META = {"$schema", "$id", "title", "description"}


def strip(d: dict[str, object]) -> dict[str, object]:
    return {k: v for k, v in d.items() if k not in META}


def test_every_schema_file_equals_its_asyncapi_schema() -> None:
    files = sorted((ROOT / "schemas/events").glob("*.json"))
    assert files
    for f in files:
        doc = json.loads(f.read_text())
        assert strip(doc) == strip(ASYNC["components"]["schemas"][doc["title"]]), f.name


def test_every_asyncapi_schema_has_a_file_and_every_message_a_schema() -> None:
    titles = {json.loads(f.read_text())["title"] for f in (ROOT / "schemas/events").glob("*.json")}
    assert titles == set(ASYNC["components"]["schemas"])
    for name, msg in ASYNC["components"]["messages"].items():
        assert msg["payload"]["$ref"] == f"#/components/schemas/{name}", name
