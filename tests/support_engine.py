"""Fixtures for the engine's tests that must not reach R&G: a placement of our own on the real
Postgres and Qdrant, and a context whose R&G client points at a closed port, so a call that should
not happen fails instead of writing to R&G's service."""

from __future__ import annotations

import json
import uuid
from typing import Any

from ingestion.application.engine_queries import TenantStatus
from ingestion.domain.lifecycle import State
from ingestion.engine import EngineContext
from ingestion.infrastructure.outbox import PgOutbox
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.engine_repo import PgEngineQueries
from ingestion.infrastructure.postgres.erase import PgTenderErase, PgVersionErase
from ingestion.infrastructure.postgres.holds import PgHolds
from ingestion.infrastructure.postgres.intake import PgIntake
from ingestion.infrastructure.postgres.intents import PgIntents
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.rg_client import RgClient
from tests.support_rows import add_version, as_tenant
from tests.support_stack import DIM, Doc, Env, chunks_of

CLOSED_PORT_RG = "http://127.0.0.1:1"


def engine_ctx(env: Env, iam: TenantStatus | None = None) -> tuple[EngineContext, RgClient]:
    """The engine's context on the stack's worker role; R&G is a closed port. Close the client."""
    rg = RgClient(CLOSED_PORT_RG, 1.0)
    ctx = EngineContext(
        env.runner, PgVersions(), PgHolds(), PgIntake(), PgVersionErase(), env.index,
        PgOutbox(), rg, queries=PgEngineQueries(), iam=iam, chunks=PgChunks(), intents=PgIntents(),
        tender_erase=PgTenderErase(),
    )  # fmt: skip
    return ctx, rg


async def local_doc(env: Env) -> Doc:
    """A placement of our own: a real Qdrant collection and shard key, no R&G."""
    tenant = uuid.uuid4()
    d = Doc(tenant, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), f"ing_eng_{uuid.uuid4().hex[:12]}",
            f"s_{tenant.hex[:12]}", 1)  # fmt: skip
    await env.index.ensure_collection(d.physical, d.shard, DIM)
    env.collections.append(d.physical)
    return d


async def version(
    env: Env, d: Doc, n: int, state: str = "parsing", placed: bool = True, **over: Any
) -> uuid.UUID:
    """One version of ``d``'s document, with or without its placement."""
    if placed:
        over |= dict(collection_id=d.collection, physical_collection=d.physical,
                     shard_key=d.shard, knowledge_level="TENDER",
                     index_generation=d.generation)  # fmt: skip
    over.setdefault("object_key", f"tenants/{d.tenant}/obj")
    c = await env.db.connect("ing_app_login")
    try:
        async with as_tenant(c, d.tenant):
            return await add_version(
                c, d.tenant, state=state, tender_id=d.tender, document_id=d.document,
                version_number=n, **over,
            )  # fmt: skip
    finally:
        await c.close()


async def write_partial(env: Env, d: Doc, v: uuid.UUID, n: int, number: int = 1) -> None:
    """Steps 4 and 5 of the store: hidden rows and hidden points, nothing committed."""
    chunks = chunks_of(d, v, n, number)
    await env.runner.run(d.tenant, lambda tx: PgChunks().replace_hidden(tx, chunks))
    await env.index.upsert(d.physical, d.shard, chunks, is_current=False)


async def make_indexed(env: Env, d: Doc, v: uuid.UUID, n: int, number: int) -> None:
    """A version that finished its store: data written, then ``parsing`` to ``indexed``."""
    await write_partial(env, d, v, n, number)
    await env.runner.run(
        d.tenant, lambda tx: PgVersions().move(tx, v, State.PARSING, State.INDEXED)
    )


async def save_placement(env: Env, d: Doc, scope: str, target: uuid.UUID) -> None:
    """The ledger row `read_placement` leaves, written with the same repository call. R&G's C-I2
    is the one input it adds; the tests of the later steps start from the saved row."""
    body = json.dumps(
        {
            "tender_id": str(d.tender),
            "collections": [
                {"collection_id": str(d.collection), "physical_collection": d.physical,
                 "shard_key": d.shard, "generations": [d.generation]}
            ],
        }
    )  # fmt: skip
    await env.runner.run(
        d.tenant,
        lambda tx: PgEngineQueries().save_placement(
            tx, d.tenant, scope, target, [d.collection], body
        ),
    )


# --- the engine with S3, Valkey, the S3 ledger and Temporal (floci, the stack's Valkey) -------

import dataclasses  # noqa: E402
import os  # noqa: E402
from collections.abc import Awaitable, Callable  # noqa: E402
from dataclasses import dataclass, field  # noqa: E402

from valkey.asyncio import Valkey  # noqa: E402

from ingestion.engine import Limits  # noqa: E402
from ingestion.infrastructure.cache import ValkeyCaches  # noqa: E402
from ingestion.infrastructure.postgres.engine_repo import PgSweepQueries  # noqa: E402
from ingestion.infrastructure.postgres.roles import PgRoles  # noqa: E402
from ingestion.infrastructure.storage.ledger import S3Ledger  # noqa: E402
from ingestion.infrastructure.storage.s3 import S3Store  # noqa: E402
from ingestion.infrastructure.storage.working import WorkingBucket  # noqa: E402
from ingestion.infrastructure.temporal import TemporalStarter  # noqa: E402
from tests.support_floci import LEDGER_BUCKET, WORKING_BUCKET  # noqa: E402

VALKEY_URL = f"redis://localhost:{os.environ.get('ING_VALKEY_PORT', '26381')}"


@dataclass
class Full:
    """The engine's context with every store, and what to close."""

    ctx: EngineContext
    valkey: Valkey
    s3: S3Store
    closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list)

    async def aclose(self) -> None:
        await self.valkey.aclose()
        for c in self.closers:
            await c()


def full_ctx(
    env: Env,
    s3: S3Store,
    *,
    iam: TenantStatus | None = None,
    starter: TemporalStarter | None = None,
    limits: Limits = Limits(),  # noqa: B008
    lock_mode: str = "COMPLIANCE",
    ledger_bucket: str = LEDGER_BUCKET,
) -> Full:
    """The context of ``engine_ctx`` plus working bucket, caches, S3 ledger, sweeps and starter.

    R&G is a closed port here too: a call that reaches it fails instead of touching R&G's service.
    """
    ctx, rg = engine_ctx(env, iam)
    valkey = Valkey.from_url(VALKEY_URL)
    full = dataclasses.replace(
        ctx,
        objects=WorkingBucket(s3, WORKING_BUCKET),
        caches=ValkeyCaches(valkey),
        durable=S3Ledger(s3, ledger_bucket, mode=lock_mode),
        starter=starter,
        sweeps=PgSweepQueries(),
        roles=PgRoles(),
        limits=limits,
    )
    return Full(full, valkey, s3, [rg.aclose])


async def purge_intent(env: Env, tenant: uuid.UUID, *, age_s: float = 4 * 86_400) -> None:
    """What the consumer commits on ``TenantMembershipsPurged``: the registry flipped to `purging`
    and the ledger intent, whose ``started_at`` is ``age_s`` ago (the default is past the 3 day
    soak; the gate counts the soak from this row)."""
    from ingestion.domain.ledger import ledger_id  # noqa: PLC0415

    c = await env.db.connect()
    try:
        await c.execute(
            "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging') "
            "ON CONFLICT (tenant_id) DO UPDATE SET status = 'purging'",
            tenant,
        )
        await c.execute(
            "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, "
            "started_at) VALUES ($1, $2, 'tenant', $2, now() - make_interval(secs => $3)) "
            "ON CONFLICT (scope, target_id) DO UPDATE SET started_at = EXCLUDED.started_at",
            ledger_id("tenant", tenant), tenant, float(age_s),
        )  # fmt: skip
    finally:
        await c.close()
