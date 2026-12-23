"""The Glue schema-registry lookup behind ``eventcommon.codec.new_glue_codec`` (LLD 11.2).

``eventcommon`` frames the payload (``[0x03][0x00][16-byte schema version][JSON]``) and leaves the
registry call to the service; this is that call, ``glue:GetSchemaByDefinition``. It registers
nothing: schemas are the platform pipeline's (``schemagov``, LLD 11.6).
"""

from __future__ import annotations

from contextlib import AsyncExitStack
from typing import Any

import aioboto3
from eventcommon.codec import GlueSchemaVersion


class GlueAdapter:
    """A ``GlueClient`` over an aioboto3 Glue client; use it as an async context manager."""

    def __init__(self, region: str | None, endpoint_url: str | None) -> None:
        """``endpoint_url`` is an emulator's address, local only."""
        self._region, self._endpoint = region, endpoint_url
        self._stack = AsyncExitStack()
        self._glue: Any = None

    async def __aenter__(self) -> GlueAdapter:
        session = aioboto3.Session(region_name=self._region)
        self._glue = await self._stack.enter_async_context(
            session.client("glue", endpoint_url=self._endpoint)
        )
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self._stack.aclose()

    async def schema_version_by_definition(
        self, registry_name: str, schema_name: str, definition: str
    ) -> GlueSchemaVersion:
        """The version id and status of ``definition`` under the schema named ``schema_name``."""
        out = await self._glue.get_schema_by_definition(
            SchemaId={"RegistryName": registry_name, "SchemaName": schema_name},
            SchemaDefinition=definition,
        )
        return GlueSchemaVersion(id=out["SchemaVersionId"], status=out["Status"])
