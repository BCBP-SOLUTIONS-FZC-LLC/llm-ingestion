"""Routes I-1 to I-5 as use cases (LLD 5.2, 5.3): one status read, lists, counts, one request."""

from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from ingestion.application.ports import Reindex, StatusRepo, Tx, TxRunner

STATES = ("received", "parsing", "indexed", "quarantined", "superseded", "purged")
MAX_LIMIT = 500


class NotFound(Exception):
    """Absent, or not this tenant's: one answer for both (LLD 5.1)."""


class Refused(Exception):
    """A state refuses the call; ``code`` is the 409 code of LLD 22.1."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class BadRequest(Exception):
    """A query value is out of bounds or malformed (400 VALIDATION_FAILED)."""


def encode_cursor(when: datetime, ident: UUID) -> str:
    """Opaque resume point: the last row's time and id."""
    return base64.urlsafe_b64encode(f"{when.isoformat()}|{ident}".encode()).decode()


def decode_cursor(cursor: str | None) -> tuple[datetime, UUID] | None:
    """Back to (time, id); anything else is a 400, never a guess."""
    if cursor is None:
        return None
    try:
        when, _, ident = base64.urlsafe_b64decode(cursor.encode()).decode().partition("|")
        return datetime.fromisoformat(when), UUID(ident)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise BadRequest("cursor is not one this service issued") from exc


def check_limit(limit: int) -> int:
    """1 to 500 (LLD 5.4)."""
    if not 1 <= limit <= MAX_LIMIT:
        raise BadRequest(f"limit must be between 1 and {MAX_LIMIT}")
    return limit


@dataclass(frozen=True)
class Page:
    """``items`` and the cursor of the next page, or None at the end."""

    items: list[dict[str, Any]]
    next_cursor: str | None


async def version_status(
    runner: TxRunner, repo: StatusRepo, tenant: UUID, vid: UUID
) -> dict[str, Any]:
    """I-2: one version's status."""
    row = await runner.run(tenant, lambda tx: repo.status(tx, vid))
    if row is None:
        raise NotFound
    return row


async def list_versions(
    runner: TxRunner,
    repo: StatusRepo,
    tenant: UUID,
    states: tuple[str, ...],
    updated_after: datetime | None,
    cursor: str | None,
    limit: int,
) -> Page:
    """I-3: by state, ordered by ``(updated_at, document_version_id)`` so a recovery can resume."""
    if bad := [s for s in states if s not in STATES]:
        raise BadRequest(f"unknown state {bad[0]!r}")
    after, n = decode_cursor(cursor), check_limit(limit)
    rows = await runner.run(
        tenant, lambda tx: repo.by_state(tx, states or STATES, updated_after, after, n + 1)
    )
    more = len(rows) > n
    rows = rows[:n]
    nxt = encode_cursor(rows[-1]["_at"], UUID(rows[-1]["document_version_id"])) if more else None
    return Page([{k: v for k, v in r.items() if k != "_at"} for r in rows], nxt)


async def collection_counts(
    runner: TxRunner, repo: StatusRepo, tenant: UUID, collection_id: UUID
) -> dict[str, Any]:
    """I-4: counts by state; 404 when the collection has no version of this tenant's."""
    counts = await runner.run(tenant, lambda tx: repo.counts(tx, collection_id))
    if not counts:
        raise NotFound
    return {
        "collection_id": str(collection_id),
        "counts": {s: counts.get(s, 0) for s in STATES if s != "purged"},
    }


async def quarantine_list(
    runner: TxRunner,
    repo: StatusRepo,
    tenant: UUID,
    collection_id: UUID | None,
    cursor: str | None,
    limit: int,
) -> Page:
    """I-5: quarantined versions, newest first, without ``details``."""
    after, n = decode_cursor(cursor), check_limit(limit)
    rows = await runner.run(tenant, lambda tx: repo.quarantined(tx, collection_id, after, n + 1))
    more = len(rows) > n
    rows = rows[:n]
    nxt = encode_cursor(rows[-1]["_at"], UUID(rows[-1]["_id"])) if more else None
    return Page([{k: v for k, v in r.items() if not k.startswith("_")} for r in rows], nxt)


async def request_reindex(
    runner: TxRunner, repo: StatusRepo, reindex: Reindex, tenant: UUID, vid: UUID
) -> None:
    """I-1: accept a retry of a quarantined version. S-06 is the worker's ``prepare_reindex``."""

    async def work(tx: Tx) -> None:
        row = await repo.guard(tx, vid)
        if row is None:
            raise NotFound
        state, tombstone = row
        if tombstone in ("deleted", "purged") or state == "purged":
            raise Refused("DOCUMENT_DELETED")
        if state != "quarantined":
            raise Refused("VERSION_NOT_QUARANTINED")
        if not await reindex.open_request(tx, tenant, vid, "manual_retry", None, "tender"):
            raise Refused("REINDEX_IN_PROGRESS")

    await runner.run(tenant, work)
