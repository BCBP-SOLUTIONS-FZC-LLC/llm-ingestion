"""A4.2: a model-name mismatch on the real Gateway ends as `embed_failure` in the row and the event.

It is a real-model test: it calls the Gateway's embedding route at its own address, which GitHub's
job does not have (`make test-ci` runs it). The engine function under test is `quarantine_version`.
"""

from __future__ import annotations

import json

import pytest

from ingestion.engine import Quarantine, quarantine_version
from tests.integration.test_engine_control import ctx
from tests.support_stack import Env, add_ver, events, new_doc, state_of

pytestmark = pytest.mark.integration


async def test_a_model_name_mismatch_on_the_real_gateway_ends_as_embed_failure_in_the_row(
    env: Env,
) -> None:
    """A4.2: the stopped embed maps to the engine's `Quarantine`, `quarantine_version` writes it,
    and the row and the event say `embed_failure`/`model_version_mismatch` (stage `embed`)."""
    from ingestion.application.embed import EmbedBlocked
    from ingestion.domain.embedding import Embedded
    from ingestion.engine.control import embed_blocked_error
    from ingestion.infrastructure.gateway_client import GatewayClient
    from tests.realmodel.test_gateway_embed import TEXTS, run

    real = GatewayClient("http://127.0.0.1:1975", "/v1/embeddings", 60)

    class OtherModel:
        async def embed(self, *a, **k):  # type: ignore[no-untyped-def]
            out = await real.embed(*a, **k)
            assert isinstance(out, Embedded)
            return Embedded(out.vectors, "some-other-model")

    d = await new_doc(env)
    v = await add_ver(env, d, 1)
    try:
        with pytest.raises(EmbedBlocked) as b:
            await run(OtherModel(), TEXTS[:1], batch=1)
    finally:
        await real.aclose()
    err = embed_blocked_error(b.value)
    assert isinstance(err, Quarantine)
    r = await quarantine_version(ctx(env), d.tenant, v, err.reason, err.stage, err.cause)
    assert (r.reason, r.klass, r.stage, r.cause) == (
        "embed_failure", "platform", "embed", "model_version_mismatch",
    )  # fmt: skip
    assert await state_of(env, d, v) == "quarantined"
    got = [e for e in await events(env, v) if e["event_type"] == "DocumentQuarantined"]
    assert len(got) == 1 and json.loads(str(got[0]["payload"]))["data"]["reason"] == "embed_failure"
