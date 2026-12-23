"""The embedding profile catalogue: R&G's own interim file, read by profile id (ID-27).

Read once at start. The file is R&G's (`embedding-profiles.json`, a catalogue of profile records
whose values are "proposed", R&G OQ-128); this module validates each record with
``parse_profile`` and invents none. A bad record fails loudly at start, never at the first chunk.
"""

from __future__ import annotations

import json
from pathlib import Path

from ingestion.domain.embedding_profile import EmbeddingProfile, parse_profile


class FileProfileCatalogue:
    """``ProfileCatalogue`` over one JSON file with a ``profiles`` list."""

    def __init__(self, path: str | Path) -> None:
        """Read and validate the file now."""
        body = json.loads(Path(path).read_text(encoding="utf-8"))
        self._by_id = {p.profile_id: p for p in map(parse_profile, body["profiles"])}

    def get(self, profile_id: str) -> EmbeddingProfile | None:
        """The record for ``profile_id``, or None."""
        return self._by_id.get(profile_id)
