"""Reads behind routes I-1 to I-5 and the ``reindex_request`` insert (LLD 5.3)."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from ingestion.application.ports import Tx

_BODY = """
SELECT dv.document_version_id, dv.state::text AS state, dv.hold_reason, dv.held_since,
       (SELECT count(*) FROM ingestion.quarantine q
         WHERE q.document_version_id = dv.document_version_id) AS failure_count,
       lq.reason::text AS q_reason, lq.cause AS q_cause,
       dv.collection_id, dv.index_generation, dv.role_version, dv.pages_needs_review,
       dv.updated_at,
       EXISTS (SELECT 1 FROM ingestion.chunk c
                WHERE c.document_version_id = dv.document_version_id AND c.is_current) AS is_current
FROM ingestion.document_version dv
LEFT JOIN LATERAL (SELECT reason, cause FROM ingestion.quarantine q
                    WHERE q.document_version_id = dv.document_version_id
                    ORDER BY created_at DESC, quarantine_id DESC LIMIT 1) lq ON true
"""


def _body(r: Any) -> dict[str, Any]:
    return {
        "document_version_id": str(r["document_version_id"]),
        "state": r["state"],
        "hold_reason": r["hold_reason"],
        "held_since": r["held_since"].isoformat() if r["held_since"] else None,
        "failure_count": int(r["failure_count"]),
        "last_quarantine": {"reason": r["q_reason"], "stage": None, "cause": r["q_cause"]},
        "collection_id": str(r["collection_id"]) if r["collection_id"] else None,
        "index_generation": r["index_generation"],
        "role_version": r["role_version"],
        "is_current": bool(r["is_current"]),
        "pages_needs_review": r["pages_needs_review"],
    }


async def status(tx: Tx, version_id: UUID) -> dict[str, Any] | None:
    """The I-2 body."""
    r = await tx.fetchrow(_BODY + " WHERE dv.document_version_id = $1", version_id)
    return None if r is None else _body(r)


async def by_state(
    tx: Tx,
    states: tuple[str, ...],
    updated_after: datetime | None,
    after: tuple[datetime, UUID] | None,
    limit: int,
) -> list[dict[str, Any]]:
    """I-3 rows in ``(updated_at, document_version_id)`` order."""
    rows = await tx.fetch(
        _BODY + " WHERE dv.state::text = ANY($1::text[]) "
        "AND ($2::timestamptz IS NULL OR dv.updated_at > $2) "
        "AND ($3::timestamptz IS NULL OR (dv.updated_at, dv.document_version_id) > ($3, $4::uuid)) "
        "ORDER BY dv.updated_at, dv.document_version_id LIMIT $5",
        list(states), updated_after, after[0] if after else None,
        after[1] if after else None, limit,
    )  # fmt: skip
    return [{**_body(r), "_at": r["updated_at"]} for r in rows]


async def counts(tx: Tx, collection_id: UUID) -> dict[str, int]:
    """Versions by state in one collection."""
    rows = await tx.fetch(
        "SELECT state::text AS s, count(*) AS n FROM ingestion.document_version "
        "WHERE collection_id = $1 GROUP BY state",
        collection_id,
    )
    return {r["s"]: int(r["n"]) for r in rows}


async def quarantined(
    tx: Tx, collection_id: UUID | None, after: tuple[datetime, UUID] | None, limit: int
) -> list[dict[str, Any]]:
    """I-5 rows, newest first, one per quarantine record; never ``details``."""
    rows = await tx.fetch(
        "SELECT q.quarantine_id, q.document_version_id, q.reason::text AS reason, "
        "q.class::text AS class, q.stage_failed, q.cause, q.created_at, "
        "(SELECT count(*) FROM ingestion.quarantine x "
        "  WHERE x.document_version_id = q.document_version_id) AS failure_count "
        "FROM ingestion.quarantine q JOIN ingestion.document_version dv "
        "  ON dv.document_version_id = q.document_version_id AND dv.state = 'quarantined' "
        "WHERE ($1::uuid IS NULL OR dv.collection_id = $1) "
        "AND ($2::timestamptz IS NULL OR (q.created_at, q.quarantine_id) < ($2, $3::uuid)) "
        "AND q.quarantine_id = (SELECT y.quarantine_id FROM ingestion.quarantine y "
        "  WHERE y.document_version_id = q.document_version_id "
        "  ORDER BY y.created_at DESC, y.quarantine_id DESC LIMIT 1) "
        "ORDER BY q.created_at DESC, q.quarantine_id DESC LIMIT $4",
        collection_id, after[0] if after else None, after[1] if after else None, limit,
    )  # fmt: skip
    return [
        {
            "document_version_id": str(r["document_version_id"]),
            "reason": r["reason"],
            "class": r["class"],
            "stage_failed": r["stage_failed"],
            "cause": r["cause"],
            "failure_count": int(r["failure_count"]),
            "created_at": r["created_at"].isoformat(),
            "_at": r["created_at"],
            "_id": str(r["quarantine_id"]),
        }
        for r in rows
    ]


async def guard(tx: Tx, version_id: UUID) -> tuple[str, str | None] | None:
    """(state, tombstone status) of a version, row locked for the decision."""
    r = await tx.fetchrow(
        "SELECT dv.state::text AS state, t.status::text AS tombstone "
        "FROM ingestion.document_version dv "
        "LEFT JOIN ingestion.version_tombstone t ON t.document_version_id = dv.document_version_id "
        "WHERE dv.document_version_id = $1 FOR UPDATE OF dv",
        version_id,
    )
    return None if r is None else (r["state"], r["tombstone"])


async def open_request(
    tx: Tx,
    tenant_id: UUID,
    version_id: UUID,
    reason: str,
    role_version: int | None,
    requested_by: str,
) -> bool:
    """A ``pending`` request; the partial unique index refuses a second open one."""
    tag = await tx.execute(
        "INSERT INTO ingestion.reindex_request (request_id, tenant_id, document_version_id, "
        "reason, role_version, requested_by) "
        "VALUES ($1, $2, $3, $4::ingestion.reindex_reason, $5, $6) "
        "ON CONFLICT (tenant_id, document_version_id) WHERE status IN ('pending', 'running') "
        "DO NOTHING",
        uuid4(), tenant_id, version_id, reason, role_version, requested_by,
    )  # fmt: skip
    return tag == "INSERT 0 1"


class PgStatus:
    """The ``StatusRepo`` port over this module."""

    status = staticmethod(status)
    by_state = staticmethod(by_state)
    counts = staticmethod(counts)
    quarantined = staticmethod(quarantined)
    guard = staticmethod(guard)


class PgReindex:
    """The ``Reindex`` port over this module."""

    open_request = staticmethod(open_request)
