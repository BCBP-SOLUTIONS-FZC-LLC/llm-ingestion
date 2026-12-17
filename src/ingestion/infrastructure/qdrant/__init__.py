"""Qdrant adapter: with ``corpusscope``, the only importer of the Qdrant client (DEP-1)."""

from ingestion.infrastructure.qdrant.adapter import QdrantIndex

__all__ = ["QdrantIndex"]
