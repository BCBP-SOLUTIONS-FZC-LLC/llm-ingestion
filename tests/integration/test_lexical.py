"""A3.8: R&G's own lexical statement finds what the store wrote, through the read view.

R&G's ``build_sql`` is imported read-only from the local clone at ``RG_DIR`` (commit 7fbd2fc); the
statement is run as R&G's login role with the tenant bound. The query is folded with
``langconfig.normalise`` first, as R&G's pipeline does (`pipeline.py` lines 383 to 393, commit 7fbd2fc).
"""

from __future__ import annotations

import os
import sys
import uuid
from dataclasses import replace

import pytest

from langconfig import normalise
from tests.support_rows import as_tenant
from tests.support_stack import (
    Doc,
    Env,
    add_ver,
    chunks_of,
    new_doc,
)

pytestmark = pytest.mark.integration
if "RG_DIR" in os.environ:  # R&G's statement builder, imported read-only from the local clone
    sys.path.insert(0, os.path.join(os.environ["RG_DIR"], "src"))


async def search(env: Env, d: Doc, query: str, language: str | None = None) -> set[str]:
    from rag.infrastructure.retrieval.lexical import build_sql

    sql = build_sql(
        "ingestion.v_chunk_read_v1", with_roles=False, with_language=language is not None
    )
    args: list[object] = [
        normalise(query, "en"), [d.tenant], [d.tender], [d.collection], [d.generation],
    ]  # fmt: skip
    if language:
        args.append(language)
    args.append(20)
    c = await env.db.connect("rag_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return {r["chunk_id"] for r in await c.fetch(sql, *args)}
    finally:
        await c.close()


TEXTS = [
    "Bid​ Bond   must be ADEQUATE",  # zero-width space, repeated spaces, upper case
    "The ﬁnal ﬁne is payable",  # fi ligatures fold under NFKC
    "Retention of ten percent applies",
]


async def test_r_and_g_lexical_search_finds_folded_text_and_nothing_across_tenants(
    env: Env,
) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    cs = [replace(c, text=TEXTS[c.chunk_ordinal]) for c in chunks_of(d, v, 3)]
    await env.stage.run(d.tenant, v, cs, dimension=8, role_version=1)
    ids = {c.chunk_id for c in cs}
    assert await search(env, d, "bid bond") == {cs[0].chunk_id}
    assert await search(env, d, "ADEQUATE") == {cs[0].chunk_id}
    assert await search(env, d, "final fine") == {cs[1].chunk_id}
    assert await search(env, d, "retention") == {cs[2].chunk_id}
    assert await search(env, d, "payable OR adequate OR retention") == ids
    assert await search(env, d, "retention", language="en") == {cs[2].chunk_id}
    assert await search(env, d, "retention", language="ar") == set()
    other = replace(d, tenant=uuid.uuid4())  # another tenant's scope sees none of it
    assert await search(env, other, "retention") == set()


async def test_the_stored_text_stays_as_written(env: Env) -> None:
    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    cs = [replace(c, text=TEXTS[c.chunk_ordinal]) for c in chunks_of(d, v, 3)]
    await env.stage.run(d.tenant, v, cs, dimension=8, role_version=1)
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            got = [
                r["text"]
                for r in await c.fetch(
                    "SELECT text FROM ingestion.chunk WHERE document_version_id=$1 ORDER BY chunk_ordinal",
                    v,
                )
            ]
    finally:
        await c.close()
    assert got == TEXTS
