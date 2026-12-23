"""The erasure ledger's identity (LLD 8.6): one id per ``(scope, target)``.

The id is a pure function of the two, so the S3 object key ``ledger/{ledger_id}.json`` and the
database row agree, a redelivered event reuses the same key, and a replay after a restore finds the
entry without the database.
"""

from __future__ import annotations

import uuid

NS_LEDGER = uuid.UUID("b3f0a0c4-6a1e-5e57-9a52-1d0c4b9e7a10")  # ours, fixed for ever
SCOPES = ("document_version", "tender", "tenant")


def ledger_id(scope: str, target_id: uuid.UUID) -> uuid.UUID:
    """``uuid5(NS_LEDGER, "{scope}:{target_id}")``."""
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of {SCOPES}")
    return uuid.uuid5(NS_LEDGER, f"{scope}:{target_id}")
