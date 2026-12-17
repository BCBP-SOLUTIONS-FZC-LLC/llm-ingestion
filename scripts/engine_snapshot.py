"""Write ``src/ingestion/engine/api_snapshot.json`` from the current shape (run after a bump)."""

import json
from pathlib import Path

from ingestion.engine import ENGINE_API_VERSION
from ingestion.engine.shape import shape

path = Path(__file__).parents[1] / "src/ingestion/engine/api_snapshot.json"
path.write_text(json.dumps({"version": ENGINE_API_VERSION, "shape": shape()}, indent=2) + "\n")
print(f"wrote {path} for engine {ENGINE_API_VERSION}")
