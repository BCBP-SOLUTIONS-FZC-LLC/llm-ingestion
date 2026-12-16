"""Authentication of internal routes (LLD 5.1).

The mesh is trusted for who calls, never for which tenant: ``x-tenant-id`` alone identifies the
tenant, and absent, repeated or not a uuid is a 401.
"""

from __future__ import annotations

import re
from uuid import UUID

from fastapicommon.context import get_request_context
from fastapicommon.exceptions import UnauthorizedException

_CANONICAL_UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.IGNORECASE | re.ASCII)


def require_tenant() -> UUID:
    """Dependency of every internal route; returns the request's tenant."""
    context = get_request_context()
    value = context.tenant_id
    if context.identity_rejection is not None or value is None:
        raise UnauthorizedException("x-tenant-id is required.")
    if not _CANONICAL_UUID.fullmatch(value):
        raise UnauthorizedException("x-tenant-id must be a uuid.")
    return UUID(value)
