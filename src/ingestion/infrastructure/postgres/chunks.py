"""``chunk`` repository (LLD 4.3.2).

Every statement filters on the tenant (row security) and on
``(document_version_id, index_generation, collection_id)``; the primary key includes all of them.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from uuid import UUID

from ingestion.application.ports import Tx
from ingestion.domain.chunks import Chunk
from langconfig import normalise, primary_subtag, text_search_config

BATCH = 200  # rows per executemany; the batch size is *to be measured* (LLD 16)

_INSERT = """
INSERT INTO ingestion.chunk (
  document_version_id, chunk_ordinal, index_generation, collection_id, tenant_id, tender_id,
  document_id, document_version, knowledge_level, language, script_direction, document_role,
  document_title, heading_path, clause_ref, page_number, bbox, "references", entity_types,
  is_sub_span, parent_chunk_id, lane, parser_id, parser_version, chunker_version,
  embedding_model_version, profile_version, profile_ingestion_version, language_config_version,
  text, tsv, is_current)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::ingestion.knowledge_level, $10,
        $11::ingestion.script_direction, $12, $13, $14, $15, $16, $17::jsonb, $18, $19, $20, $21,
        $22, $23, $24, $25, $26, $27, $28, $29, $30, to_tsvector($31::regconfig, $32), false)
"""


def lexical(c: Chunk) -> tuple[str, str]:
    """The text-search configuration and the folded text ``tsv`` is built from (A3.8, OQ-11).

    The query side calls the same ``normalise`` with the same version (R&G's ``langconfig``), so
    both sides fold alike. The stored ``text`` stays as written. An unknown language or version
    raises; there is no silent fallback.
    """
    lang = primary_subtag(c.language)
    v = c.language_config_version
    return text_search_config(lang, v), normalise(c.text, lang, v)


def _row(c: Chunk) -> tuple[object, ...]:
    cfg, folded = lexical(c)
    return (
        c.document_version_id, c.chunk_ordinal, c.index_generation, c.collection_id, c.tenant_id,
        c.tender_id, c.document_id, c.document_version, c.knowledge_level, c.language,
        c.script_direction, c.document_role, c.document_title, list(c.heading_path), c.clause_ref,
        c.page_number, None if c.bbox is None else json.dumps(c.bbox), list(c.references),
        list(c.entity_types), c.is_sub_span, c.parent_chunk_id, c.lane, c.parser_id,
        c.parser_version, c.chunker_version, c.embedding_model_version, c.profile_version,
        c.profile_ingestion_version, c.language_config_version, c.text, cfg, folded,
    )  # fmt: skip


async def replace_hidden(tx: Tx, chunks: Sequence[Chunk]) -> None:
    """Write the version's rows with ``is_current = false``, replacing any earlier attempt.

    A retry can carry a different chunk set (a quarantined version re-run after a parser fix), and
    TRG-5 forbids updating content, so ordinals below N are deleted and written again. Only hidden
    rows are deleted: a visible row survives and the insert then fails loudly on the primary key.
    Ordinals at or above N are the tail, left for the points-first trim (LLD 7.7 step 6).
    """
    first = chunks[0]
    await tx.execute(
        "DELETE FROM ingestion.chunk WHERE document_version_id = $1 AND index_generation = $2 "
        "AND collection_id = $3 AND chunk_ordinal < $4 AND NOT is_current",
        first.document_version_id, first.index_generation, first.collection_id, len(chunks),
    )  # fmt: skip
    for i in range(0, len(chunks), BATCH):
        await tx.executemany(_INSERT, [_row(c) for c in chunks[i : i + BATCH]])


async def count_rows(tx: Tx, version: UUID, generation: int, collection: UUID) -> int:
    """Rows of one version at one generation that carry a ``tsv`` (all of them, NOT NULL)."""
    return int(
        await tx.fetchval(
            "SELECT count(*) FROM ingestion.chunk WHERE document_version_id = $1 "
            "AND index_generation = $2 AND collection_id = $3 AND tsv IS NOT NULL",
            version,
            generation,
            collection,
        )  # fmt: skip
    )


async def ordinals_from(
    tx: Tx, version: UUID, generation: int, collection: UUID, n: int
) -> list[int]:
    """Ordinals at or above ``n`` left by an earlier run (the tail, LLD 7.7 step 6)."""
    rows = await tx.fetch(
        "SELECT chunk_ordinal FROM ingestion.chunk WHERE document_version_id = $1 "
        "AND index_generation = $2 AND collection_id = $3 AND chunk_ordinal >= $4 "
        "ORDER BY chunk_ordinal",
        version, generation, collection, n,
    )  # fmt: skip
    return [int(r["chunk_ordinal"]) for r in rows]


async def delete_ordinals_from(
    tx: Tx, version: UUID, generation: int, collection: UUID, n: int
) -> int:
    """Delete the tail rows; points go first (LLD 7.7 cleanup order)."""
    tag = await tx.execute(
        "DELETE FROM ingestion.chunk WHERE document_version_id = $1 AND index_generation = $2 "
        "AND collection_id = $3 AND chunk_ordinal >= $4",
        version, generation, collection, n,
    )  # fmt: skip
    return int(tag.split()[-1])


async def set_current(
    tx: Tx, version: UUID, generation: int, collection: UUID, is_current: bool
) -> None:
    """Flip ``is_current`` on a version's rows (after Qdrant, LLD 6.4 step 3)."""
    await tx.execute(
        "UPDATE ingestion.chunk SET is_current = $4 WHERE document_version_id = $1 "
        "AND index_generation = $2 AND collection_id = $3 AND is_current IS DISTINCT FROM $4",
        version, generation, collection, is_current,
    )  # fmt: skip


class PgChunks:
    """The ``Chunks`` port over this module's functions."""

    replace_hidden = staticmethod(replace_hidden)
    count_rows = staticmethod(count_rows)
    ordinals_from = staticmethod(ordinals_from)
    delete_ordinals_from = staticmethod(delete_ordinals_from)
    set_current = staticmethod(set_current)
