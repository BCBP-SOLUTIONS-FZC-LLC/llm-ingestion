"""A rig for the ingest stages: a real tenant key in the dev OpenBao, a source object sealed by
Platform's own library into floci, a `parsing` version row that names it, and an engine context
with the real decryptor, the real sandbox, floci's working bucket and R&G on a closed port."""

from __future__ import annotations

import dataclasses
import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from platform_encryption import transit

from ingestion.application.parse import ParseSettings
from ingestion.domain.embedding_profile import parse_profile
from ingestion.engine import StageConfig
from ingestion.infrastructure.decrypt import PlatformDecryptor
from ingestion.infrastructure.profiles import FileProfileCatalogue
from ingestion.infrastructure.sandbox import Limits
from ingestion.infrastructure.sandbox_parser import SandboxParser
from ingestion.infrastructure.storage.s3 import S3Store
from tests import support_encryption as enc
from tests.support_engine import Full, full_ctx, local_doc, version
from tests.support_floci import SOURCE_BUCKET
from tests.support_stack import Doc, Env

DOCS = Path(__file__).parent.parent / "docs" / "test-documents"
PROFILES = Path(__file__).parent / "data" / "rg-embedding-profiles-c0ca3be.json"
PROFILE_ID = parse_profile(json.loads(PROFILES.read_text())["profiles"][0]).profile_id
LIMITS = Limits(
    max_pages=500, max_decompressed_bytes=1 << 30, max_expansion_ratio=100.0,
    max_child_seconds=300, child_memory_bytes=4 << 30, max_output_bytes=128 << 20,
)  # fmt: skip


@dataclass
class Ingest:
    """One tenant's context and a way to add source documents for it."""

    full: Full
    doc: Doc
    writer: transit.AsyncClient
    s3: S3Store
    env: Env
    number: int = 0

    async def add(self, plaintext: bytes, media: str, ext: str, *, sha256: str | None = None):  # type: ignore[no-untyped-def]
        """Seal ``plaintext``, upload it, add a `parsing` version that names it; its id."""
        o = await enc.seal(self.writer, plaintext, self.doc.tenant)
        vid = await self.s3.put(SOURCE_BUCKET, o.object_key, o.body)
        self.number += 1
        return await version(
            self.env, self.doc, self.number, object_key=o.object_key, object_version_id=vid,
            wrapped_data_key=o.wrapped_key, size_bytes=o.size, sha256=sha256 or o.sha256,
            media_type=media, extension=ext, embedding_profile=PROFILE_ID,
        )  # fmt: skip


@pytest.fixture
async def ingest(env: Env, s3: S3Store, tmp_path: Path) -> AsyncIterator[Ingest]:
    d = await local_doc(env)
    enc.make_tenant_key(d.tenant)
    writer = transit.new_async_client(enc.config(token=enc.token_file(tmp_path)))
    ro = tmp_path / "ro"
    ro.mkdir()
    dec = PlatformDecryptor(
        transit.new_async_client(enc.config(token=enc.token_file(ro, enc.decrypt_only_policy())))
    )
    f = full_ctx(env, s3)
    ctx = dataclasses.replace(
        f.ctx, sources=s3, source_bucket=SOURCE_BUCKET, decryptor=dec,
        parser=SandboxParser(LIMITS, ocr_dpi=100, ocr_max_pixels=1_000_000),
        profiles=FileProfileCatalogue(PROFILES),
        stages=StageConfig(ParseSettings(None, 100, 1_000_000), embed_batch_size=4),
    )  # fmt: skip
    from ingestion.domain.tokens import upper_bound_tokens

    ctx = dataclasses.replace(ctx, count_tokens=upper_bound_tokens)
    f.ctx = ctx
    try:
        yield Ingest(f, d, writer, s3, env)
    finally:
        await dec.aclose()
        await writer.aclose()
        await f.aclose()


def new_id() -> uuid.UUID:
    return uuid.uuid4()
