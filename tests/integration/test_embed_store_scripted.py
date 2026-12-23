"""`embed_store` (LLD 7.6, 7.7) end to end, with the Gateway's answers SCRIPTED.

Our logic only, proves nothing about the Gateway or any embedding model: the embedder is a script
(a port of ours; `tests/realmodel/test_ingest_gateway.py` runs the same function against R&G's real
Gateway and a real model, where one is present). Everything else is real: Postgres with row-level
security, Qdrant, OpenBao (the tenant key), the sandbox child, floci (Built only) as the working
bucket, and R&G's own service (C-I1, C-I2, C-I4), which GitHub's Test job also has. Faults of the
store are injected by wrapping the real index or R&G's real client; neither is replaced.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import uuid
from collections.abc import Callable
from typing import Any

import pytest

from ingestion.domain.collections import Hold as ResolveHold
from ingestion.domain.collections import Placed
from ingestion.domain.collections import Quarantine as ResolveQuarantine
from ingestion.domain.embedding import Embedded, EmbedHold
from ingestion.domain.lifecycle import State
from ingestion.domain.reasons import HoldReason, QuarantineReason
from ingestion.engine import Cancelled, Gone, Hold, Quarantine, chunk, embed_store, parse
from ingestion.infrastructure.postgres.engine_repo import PgSweepQueries
from ingestion.infrastructure.postgres.versions import PgVersions
from tests.support_engine import version
from tests.support_ingest import PROFILES, Ingest
from tests.support_rows import as_tenant
from tests.support_stack import Env, new_doc, row_flags, sql, state_of

pytestmark = pytest.mark.integration
DIM = 768  # the dimension of the catalogue's profile `en-nomic-embed-text`
MODEL = "nomic-embed-text"
TEXT = "".join(
    f"{i}.{j} The supplier shall deliver clause {i}.{j} of the schedule within {j + 3} days of "
    f"the order and keep the records for {i + 2} years.\n"
    for i in range(1, 6)
    for j in range(1, 5)
).encode()


def unit(seed: str) -> tuple[float, ...]:
    """A unit vector of the profile's dimension that depends on ``seed``."""
    h = int(hashlib.sha256(seed.encode()).hexdigest(), 16)
    v = [0.0] * DIM
    v[h % DIM], v[(h >> 16) % DIM] = 1.0, 0.5
    n = math.sqrt(sum(x * x for x in v))
    return tuple(x / n for x in v)


class Script:
    """An ``Embedder`` that returns unit vectors, or what ``answer`` says, and records its calls."""

    def __init__(self, answer: Callable[[list[str]], object] | None = None) -> None:
        self.calls: list[list[str]] = []
        self.answer = answer

    async def embed(self, tenant_id, texts, **kw):  # type: ignore[no-untyped-def]
        self.calls.append(list(texts))
        if self.answer is not None:
            return self.answer(list(texts))
        return Embedded(tuple(unit(t) for t in texts), MODEL)


@pytest.fixture
async def rg_ingest(ingest: Ingest, env: Env) -> Ingest:
    """The ingest rig with a placement from R&G's real C-I1 and R&G as the resolver."""
    ingest.doc = await new_doc(env, ingest.doc.tenant)
    ingest.full.ctx = dataclasses.replace(ingest.full.ctx, resolver=env.rg)
    return ingest


async def enriched(
    i: Ingest, mutate: Callable[[dict[str, Any]], None] | None = None, *, number_of: bytes = TEXT
) -> tuple[uuid.UUID, str]:
    """Parse and chunk a text, then add the `profile` block enrich would write (test data)."""
    v = await i.add(number_of, "text/plain", "txt")
    return v, await enrich_set(i, v, mutate)


async def enrich_set(
    i: Ingest, v: uuid.UUID, mutate: Callable[[dict[str, Any]], None] | None = None
) -> str:
    t = i.doc.tenant
    parsed = await parse(i.full.ctx, t, v)
    out = await chunk(i.full.ctx, t, v, parsed.ir_key)
    body = json.loads(await i.full.ctx.objects.get(out.chunk_set_key))  # type: ignore[union-attr,arg-type]
    body["profile"] = {"version": "test-profile-1", "ingestion_version": "test-ing-1"}
    if mutate:
        mutate(body)
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    key = f"{t}/ingestion/{v}/chunks/{hashlib.sha256(raw).hexdigest()}.json"
    await i.full.ctx.objects.put(key, raw)  # type: ignore[union-attr]
    return key


def use(i: Ingest, **over: Any) -> Any:
    return dataclasses.replace(i.full.ctx, **over)


async def chunk_rows(i: Ingest, v: uuid.UUID) -> int:
    c = await i.env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, i.doc.tenant):
            return int(
                await c.fetchval(
                    "SELECT count(*) FROM ingestion.chunk WHERE document_version_id = $1", v
                )
            )
    finally:
        await c.close()


async def test_a_scripted_embedder_takes_a_chunk_set_to_indexed(rg_ingest: Ingest) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    gw = Script()
    beats: list[dict[str, int]] = []
    out = await embed_store(
        use(i, embedder=gw), t, v, key, heartbeat=lambda c: beats.append(dict(c))
    )
    body = json.loads(await i.full.ctx.objects.get(key))  # type: ignore[union-attr,arg-type]
    n = len(body["chunks"])
    assert n > 4, "more than one batch, or the batching is not tested"
    assert (out.chunks, out.committed, out.cancel_ids) == (n, True, ())
    sent = [x for c in gw.calls for x in c]
    assert len(sent) == n and all(x.startswith("search_document: ") for x in sent)
    assert all(len(c) <= 4 for c in gw.calls), "batches of at most EMBED_BATCH_SIZE"
    assert beats[-1]["batches_done"] == beats[-1]["batches"] == len(gw.calls)
    assert await state_of(i.env, i.doc, v) == "indexed"
    assert await chunk_rows(i, v) == n and await row_flags(i.env, i.doc, v) == [True] * n


async def test_a_lower_version_still_being_parsed_is_named_for_cancellation(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    lower = await version(i.env, i.doc, 90, state="parsing")
    low_attempt = await i.env.runner.run(t, lambda tx: PgSweepQueries().ingest_attempt(tx, lower))
    i.number = 100  # this version is number 101: 90 and 91 are below it
    v, key = await enriched(i)
    await version(i.env, i.doc, 91, state="indexed")  # not lower, not open: never named
    out = await embed_store(use(i, embedder=Script()), t, v, key)
    assert out.cancel_ids == (f"ingest:{lower}:{low_attempt}",)


async def test_a_wrong_model_is_an_embed_failure_quarantine_and_a_hold_is_a_hold(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    other = Script(lambda texts: Embedded(tuple(unit(x) for x in texts), "some-other-model"))
    with pytest.raises(Hold) as h:
        await embed_store(
            use(i, embedder=Script(lambda _t: EmbedHold(HoldReason.GATEWAY_QUOTA, 5))), t, v, key
        )
    assert h.value.reason == HoldReason.GATEWAY_QUOTA.value
    assert await state_of(i.env, i.doc, v) == "parsing", "a hold writes nothing"
    with pytest.raises(Quarantine) as q:
        await embed_store(use(i, embedder=other), t, v, key)
    assert (q.value.reason, q.value.stage, q.value.cause) == (
        QuarantineReason.EMBED_FAILURE.value, "embed", "model_version_mismatch",
    )  # fmt: skip
    assert await state_of(i.env, i.doc, v) == "quarantined"
    assert await chunk_rows(i, v) == 0


async def test_a_stop_after_a_batch_cancels_before_anything_is_stored(rg_ingest: Ingest) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    gw = Script()
    with pytest.raises(Cancelled):
        await embed_store(use(i, embedder=gw), t, v, key, stop=lambda: True)
    assert len(gw.calls) == 1, "stopped at the first batch boundary"
    assert await state_of(i.env, i.doc, v) == "parsing" and await chunk_rows(i, v) == 0


def moved(body: dict[str, Any]) -> None:
    body["index_generation"] += 1


def unknown_version(body: dict[str, Any]) -> None:
    body["chunk_set_version"] = 99


def unenriched(body: dict[str, Any]) -> None:
    del body["profile"]


def half_enriched(body: dict[str, Any]) -> None:
    body["profile"] = {"version": "v1", "ingestion_version": ""}


@pytest.mark.parametrize(
    ("mutate", "error", "match"),
    [
        (moved, Hold, "unclassified"),
        (unknown_version, ValueError, "unknown chunk set version"),
        (unenriched, ValueError, "not been enriched"),
        (half_enriched, ValueError, "not been enriched"),
    ],
)
async def test_a_chunk_set_the_stage_cannot_use_is_refused_before_any_call(
    rg_ingest: Ingest, mutate: Callable[[dict[str, Any]], None], error: type[Exception], match: str
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i, mutate)
    gw = Script()
    with pytest.raises(error, match=match):
        await embed_store(use(i, embedder=gw), t, v, key)
    assert gw.calls == [] and await state_of(i.env, i.doc, v) == "parsing"


async def test_a_chunk_set_that_is_not_the_object_its_key_names_is_refused(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    other = key.rsplit("/", 1)[0] + "/" + "0" * 64 + ".json"
    with pytest.raises(ValueError, match="not in the working bucket"):
        await embed_store(use(i, embedder=Script()), t, v, other)
    await i.full.ctx.objects.put(other, b"{}")  # type: ignore[union-attr]
    with pytest.raises(ValueError, match="not the object its key names"):
        await embed_store(use(i, embedder=Script()), t, v, other)
    elsewhere = key.replace(f"/{v}/", f"/{uuid.uuid4()}/")  # right hash, another version's prefix
    await i.full.ctx.objects.put(elsewhere, await i.full.ctx.objects.get(key))  # type: ignore[union-attr,arg-type]
    with pytest.raises(ValueError, match="not the object its key names"):
        await embed_store(use(i, embedder=Script()), t, v, elsewhere)


async def test_the_stage_refuses_what_its_settings_and_profile_do_not_allow(
    rg_ingest: Ingest, tmp_path: Any
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    ctx = use(i, embedder=Script())
    no_batch = dataclasses.replace(
        ctx, stages=dataclasses.replace(ctx.stages, embed_batch_size=None)
    )
    with pytest.raises(ValueError, match="EMBED_BATCH_SIZE"):
        await embed_store(no_batch, t, v, key)
    with pytest.raises(Hold) as h:
        await embed_store(dataclasses.replace(ctx, count_tokens=None), t, v, key)
    assert h.value.reason == "profile_unavailable"
    with pytest.raises(Hold):
        await embed_store(dataclasses.replace(ctx, profiles=None), t, v, key)
    # a catalogue that does not know the version's profile id
    from ingestion.infrastructure.profiles import FileProfileCatalogue

    cat = json.loads(PROFILES.read_text())
    native = dict(cat["profiles"][0], instruction_mode="native")
    other = dict(cat["profiles"][0], profile_id="another-profile")
    (tmp_path / "unknown.json").write_text(json.dumps({"profiles": [other]}))
    (tmp_path / "native.json").write_text(json.dumps({"profiles": [native]}))
    with pytest.raises(Hold) as h2:
        await embed_store(
            dataclasses.replace(ctx, profiles=FileProfileCatalogue(tmp_path / "unknown.json")),
            t, v, key,
        )  # fmt: skip
    assert h2.value.reason == "profile_unavailable"
    with pytest.raises(ValueError, match="native"):
        await embed_store(
            dataclasses.replace(ctx, profiles=FileProfileCatalogue(tmp_path / "native.json")),
            t, v, key,
        )  # fmt: skip
    # a version that was placed with no embedding profile at all
    bare = await version(i.env, i.doc, 70, state="parsing", embedding_profile=None)
    with pytest.raises(Hold) as h3:
        await embed_store(ctx, t, bare, key)
    assert h3.value.reason == "profile_unavailable"


async def test_a_chunk_set_with_a_gap_in_its_ordinals_is_a_store_failure(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant

    def gap(body: dict[str, Any]) -> None:
        body["chunks"][-1]["ordinal"] += 1

    v, key = await enriched(i, gap)
    with pytest.raises(Quarantine) as q:
        await embed_store(use(i, embedder=Script()), t, v, key)
    assert (q.value.reason, q.value.stage, q.value.cause) == (
        "store_failure", "store", "db_rejection",
    )  # fmt: skip
    assert await state_of(i.env, i.doc, v) == "quarantined"


class FaultyIndex:
    """The real Qdrant index with one hook on ``upsert``; everything else is the real thing."""

    def __init__(self, inner: Any, on_upsert: Callable[[Any], Any]) -> None:
        self._inner, self._on = inner, on_upsert
        self.upserts = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def upsert(self, physical, shard, chunks, *, is_current):  # type: ignore[no-untyped-def]
        self.upserts += 1
        chunks = await self._on(chunks)
        await self._inner.upsert(physical, shard, chunks, is_current=is_current)


async def test_points_that_never_arrive_end_in_a_verify_shortfall_quarantine(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)

    async def drop_last(chunks: Any) -> Any:
        return chunks[:-1]

    idx = FaultyIndex(i.env.index, drop_last)
    with pytest.raises(Quarantine) as q:
        await embed_store(use(i, embedder=Script(), index=idx), t, v, key)
    assert (q.value.reason, q.value.cause) == ("store_failure", "verify_shortfall")
    assert idx.upserts == 3, "the store repeats its writes three times before it gives up"
    assert await state_of(i.env, i.doc, v) == "quarantined"


async def test_a_role_changed_during_the_embed_is_applied_once_and_stored(
    rg_ingest: Ingest,
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)

    class Bumping(Script):
        done = False

        async def embed(self, tenant_id, texts, **kw):  # type: ignore[no-untyped-def]
            if not self.done:
                self.done = True
                await set_role_version(i, v, 2)  # the role changes while the batches run
            return await super().embed(tenant_id, texts, **kw)

    out = await embed_store(use(i, embedder=Bumping()), t, v, key)
    assert out.committed and await state_of(i.env, i.doc, v) == "indexed"


async def set_role_version(i: Ingest, v: uuid.UUID, n: int) -> None:
    await sql(
        i.env, i.doc,
        "UPDATE ingestion.document_version SET role_version = $2 WHERE document_version_id = $1",
        v, n,
    )  # fmt: skip


async def test_a_role_that_keeps_changing_holds_after_one_retry(rg_ingest: Ingest) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)
    nth = 1

    async def change(chunks: Any) -> Any:
        nonlocal nth
        nth += 1
        await set_role_version(i, v, nth)
        return chunks

    idx = FaultyIndex(i.env.index, change)
    with pytest.raises(Hold) as h:
        await embed_store(use(i, embedder=Script(), index=idx), t, v, key)
    assert h.value.reason == "unclassified"
    assert await state_of(i.env, i.doc, v) == "parsing", "nothing was committed"


async def test_a_version_that_ends_during_the_store_is_gone(rg_ingest: Ingest) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)

    async def end_it(chunks: Any) -> Any:
        await i.env.runner.run(
            t, lambda tx: PgVersions().move(tx, v, State.PARSING, State.QUARANTINED)
        )
        return chunks

    with pytest.raises(Gone):
        await embed_store(
            use(i, embedder=Script(), index=FaultyIndex(i.env.index, end_it)), t, v, key
        )


class ScriptedResolver:
    """R&G's real client, except that `resolve` answers what the test says (our logic only)."""

    def __init__(self, inner: Any, answer: Callable[[Any], Any]) -> None:
        self._inner, self._answer = inner, answer

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def resolve(self, tenant_id, tender_id, *a):  # type: ignore[no-untyped-def]
        return self._answer(await self._inner.resolve(tenant_id, tender_id, *a))


@pytest.mark.parametrize("answer", ["hold", "quarantine", "moved_collection", "moved_generation"])
async def test_what_r_and_g_answers_at_the_store_decides_hold_quarantine_or_restart(
    rg_ingest: Ingest, answer: str
) -> None:
    i, t = rg_ingest, rg_ingest.doc.tenant
    v, key = await enriched(i)

    def script(real: Any) -> Any:
        assert isinstance(real, Placed), "R&G's real answer is the base of every case"
        p = real.placement
        return {
            "hold": ResolveHold(HoldReason.RG_UNAVAILABLE),
            "quarantine": ResolveQuarantine(QuarantineReason.INPUT_CONTRACT_VIOLATION, "bad", True),
            "moved_collection": Placed(dataclasses.replace(p, collection_id=uuid.uuid4())),
            "moved_generation": Placed(
                dataclasses.replace(p, active_index_generation=p.active_index_generation + 1)
            ),
        }[answer]

    ctx = use(i, embedder=Script(), resolver=ScriptedResolver(i.env.rg, script))
    if answer == "quarantine":
        with pytest.raises(Quarantine) as q:
            await embed_store(ctx, t, v, key)
        assert (q.value.reason, q.value.stage) == ("stage_failure", "store")
        assert await state_of(i.env, i.doc, v) == "quarantined"
        return
    with pytest.raises(Hold) as h:
        await embed_store(ctx, t, v, key)
    assert h.value.reason == ("rg_unavailable" if answer == "hold" else "unclassified")
    assert await state_of(i.env, i.doc, v) == "parsing" and await chunk_rows(i, v) == 0
