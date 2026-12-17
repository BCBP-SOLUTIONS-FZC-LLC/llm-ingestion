"""Row builders and tenant binding for repository and isolation tests."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any

import asyncpg

T_A = uuid.UUID("11111111-1111-7111-8111-111111111111")
T_B = uuid.UUID("22222222-2222-7222-8222-222222222222")


@contextlib.asynccontextmanager
async def as_tenant(conn: asyncpg.Connection, tenant: uuid.UUID | None) -> AsyncIterator[None]:
    """One transaction with ``app.tenant_id`` bound locally (RLS-1); None binds nothing."""
    async with conn.transaction():
        if tenant is not None:
            await conn.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant))
        yield


async def add_version(
    conn: asyncpg.Connection, tenant: uuid.UUID, *, state: str = "received", **over: Any
) -> uuid.UUID:
    """Insert one document_version (caller binds the tenant); returns its id."""
    vid = over.pop("document_version_id", uuid.uuid4())
    row: dict[str, Any] = {
        "document_version_id": vid,
        "tenant_id": tenant,
        "tender_id": uuid.uuid4(),
        "document_id": uuid.uuid4(),
        "version_number": 1,
        "object_key": f"{tenant}/obj",
        "object_version_id": "v1",
        "wrapped_data_key": "k",
        "data_key_version": 1,
        "media_type": "application/pdf",
        "size_bytes": 10,
        "sha256": "0" * 64,
        "document_role": "specification",
        "role_confidence": 0.9,
        "role_set_by_person": False,
        "role_version": 1,
        "tender_restricted": False,
        "is_replacement": False,
        "state": state,
    }
    row.update(over)
    cols = ", ".join(row)
    ph = ", ".join(
        f"${i + 1}" + ("::ingestion.version_state" if c == "state" else "")
        for i, c in enumerate(row)
    )
    await conn.execute(
        f"INSERT INTO ingestion.document_version ({cols}) VALUES ({ph})", *row.values()
    )
    return vid  # type: ignore[no-any-return]


async def add_chunk(
    conn: asyncpg.Connection, tenant: uuid.UUID, version: uuid.UUID, ordinal: int = 0, **over: Any
) -> None:
    """Insert one chunk row for ``version`` (caller binds the tenant)."""
    row: dict[str, Any] = {
        "document_version_id": version,
        "chunk_ordinal": ordinal,
        "index_generation": 1,
        "collection_id": uuid.uuid4(),
        "tenant_id": tenant,
        "tender_id": uuid.uuid4(),
        "document_id": uuid.uuid4(),
        "document_version": 1,
        "knowledge_level": "TENDER",
        "language": "en",
        "script_direction": "ltr",
        "document_role": "specification",
        "document_title": "t.pdf",
        "lane": "text",
        "parser_id": "p",
        "parser_version": "1",
        "chunker_version": "1",
        "embedding_model_version": "m1",
        "profile_version": "1",
        "profile_ingestion_version": "1",
        "language_config_version": "1",
        "text": "hello world",
    }
    row.update(over)
    cols = ", ".join(row)
    ph = ", ".join(
        f"${i + 1}"
        + {
            "knowledge_level": "::ingestion.knowledge_level",
            "script_direction": "::ingestion.script_direction",
        }.get(c, "")
        for i, c in enumerate(row)
    )
    await conn.execute(
        f"INSERT INTO ingestion.chunk ({cols}, tsv) VALUES ({ph}, to_tsvector('simple', ${len(row) + 1}))",
        *row.values(),
        str(row["text"]),
    )
