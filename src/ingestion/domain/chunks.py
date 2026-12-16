"""Chunk records, the point id and the Qdrant payload (LLD 4.3.2, 4.5). Pure rules."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

NS_CHUNK = UUID("6c6c6d2d-696e-4765-8374-2d6368756e6b")
"""Namespace of the point-id formula (ID-6). A constant in the code, never configuration: changing
it changes every point id, which breaks every retry and every erase that recomputes ids."""

HEADING_SEPARATOR = " > "


def point_id(document_version_id: UUID, chunk_ordinal: int, index_generation: int) -> str:
    """``uuid5(NS_CHUNK, "{version}:{ordinal}/{generation}")`` as a lowercase string (LLD 4.5)."""
    return str(uuid.uuid5(NS_CHUNK, f"{document_version_id}:{chunk_ordinal}/{index_generation}"))


def chunk_id(document_version_id: UUID, chunk_ordinal: int) -> str:
    """``{document_version_id}:{chunk_ordinal}``, the value of the generated column ``chunk_id``."""
    return f"{document_version_id}:{chunk_ordinal}"


@dataclass(frozen=True)
class Chunk:
    """One chunk as the store step receives it: the row fields and the vector (LLD 4.3.2)."""

    document_version_id: UUID
    chunk_ordinal: int
    index_generation: int
    collection_id: UUID
    tenant_id: UUID
    tender_id: UUID
    document_id: UUID
    document_version: int
    knowledge_level: str
    language: str
    script_direction: str
    document_role: str
    document_title: str
    text: str
    lane: str
    parser_id: str
    parser_version: str
    chunker_version: str
    embedding_model_version: str
    profile_version: str
    profile_ingestion_version: str
    language_config_version: str
    vector: tuple[float, ...] = ()
    heading_path: tuple[str, ...] = ()
    clause_ref: str | None = None
    page_number: int | None = None
    entity_types: tuple[str, ...] = ()
    is_sub_span: bool = False
    parent_chunk_id: str | None = None
    bbox: dict[str, Any] | None = field(default=None, compare=False)
    references: tuple[str, ...] = field(default=(), compare=False)

    @property
    def point_id(self) -> str:
        """The Qdrant point id of this chunk at its generation."""
        return point_id(self.document_version_id, self.chunk_ordinal, self.index_generation)

    @property
    def chunk_id(self) -> str:
        """The chunk id carried in the payload."""
        return chunk_id(self.document_version_id, self.chunk_ordinal)


PAYLOAD_FIELDS = (
    # the twenty fields of LLD 4.5
    "tenant_id", "tender_id", "collection_id", "index_generation", "is_current", "document_role",
    "language", "entity_types", "chunk_id", "knowledge_level", "document_id", "document_version_id",
    "document_version", "heading_path", "clause_ref", "document_title", "page_number", "text",
    "is_sub_span", "parent_chunk_id",
)  # fmt: skip
EXTRA_PAYLOAD_FIELDS = (
    # Ingestion's nine additions (LLD 4.5, OQ-15: R&G is asked to confirm it ignores them)
    "script_direction", "lane", "parser_id", "parser_version", "chunker_version",
    "embedding_model_version", "profile_version", "profile_ingestion_version",
    "language_config_version",
)  # fmt: skip


def payload(c: Chunk, *, is_current: bool = False) -> dict[str, Any]:
    """The point payload; UUIDs lowercase strings, ``is_current`` false when written (LLD 4.5)."""
    return {
        "tenant_id": str(c.tenant_id),
        "tender_id": str(c.tender_id),
        "collection_id": str(c.collection_id),
        "index_generation": c.index_generation,
        "is_current": is_current,
        "document_role": c.document_role,
        "language": c.language,
        "entity_types": list(c.entity_types),
        "chunk_id": c.chunk_id,
        "knowledge_level": c.knowledge_level,
        "document_id": str(c.document_id),
        "document_version_id": str(c.document_version_id),
        "document_version": c.document_version,
        "heading_path": HEADING_SEPARATOR.join(c.heading_path),
        "clause_ref": c.clause_ref,
        "document_title": c.document_title,
        "page_number": c.page_number,
        "text": c.text,
        "is_sub_span": c.is_sub_span,
        "parent_chunk_id": c.parent_chunk_id,
        "script_direction": c.script_direction,
        "lane": c.lane,
        "parser_id": c.parser_id,
        "parser_version": c.parser_version,
        "chunker_version": c.chunker_version,
        "embedding_model_version": c.embedding_model_version,
        "profile_version": c.profile_version,
        "profile_ingestion_version": c.profile_ingestion_version,
        "language_config_version": c.language_config_version,
    }
