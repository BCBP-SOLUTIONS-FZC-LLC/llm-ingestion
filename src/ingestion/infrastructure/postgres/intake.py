"""Rows the intake consumer reads and writes in its transaction (LLD 7.1, 4.3.1, 4.3.3)."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID, uuid4

from ingestion.application.ports import Tx
from ingestion.domain.intake import Existing, VersionReceived

TENDER_NONE = UUID("00000000-0000-7000-8000-4c4c4d000001")  # the sentinel of uq_dv_logical


async def tenant_status(tx: Tx, tenant_id: UUID) -> str | None:
    """The tenant's registry status, inserting ``active`` on its first event (LLD 7.1.1)."""
    await tx.execute(
        "INSERT INTO ingestion.tenant_registry (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING",
        tenant_id,
    )
    return str(
        await tx.fetchval(
            "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id = $1", tenant_id
        )
    )


async def peek_tenant(tx: Tx, tenant_id: UUID) -> str | None:
    """The tenant's registry status, or None when it has never been seen (no insert)."""
    v = await tx.fetchval(
        "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id = $1", tenant_id
    )
    return None if v is None else str(v)


async def tombstone_status(tx: Tx, version_id: UUID) -> str | None:
    """The tombstone of this version, if one arrived first."""
    v = await tx.fetchval(
        "SELECT status::text FROM ingestion.version_tombstone WHERE document_version_id = $1",
        version_id,
    )
    return None if v is None else str(v)


async def existing(tx: Tx, version_id: UUID) -> Existing | None:
    """The stored row for this id, as the redelivery check needs it."""
    r = await tx.fetchrow(
        "SELECT state::text AS state, sha256, object_version_id FROM ingestion.document_version "
        "WHERE document_version_id = $1",
        version_id,
    )
    return None if r is None else Existing(r["state"], r["sha256"], r["object_version_id"])


async def live_key_conflict(tx: Tx, m: VersionReceived) -> bool:
    """Another live row has this logical key (the rows the partial unique index covers)."""
    return bool(
        await tx.fetchval(
            "SELECT EXISTS (SELECT 1 FROM ingestion.document_version WHERE document_id = $1 "
            "AND version_number = $2 AND tender_id IS NOT DISTINCT FROM $3 "
            "AND state NOT IN ('quarantined', 'purged'))",
            m.document_id,
            m.version_number,
            m.tender_id,
        )  # fmt: skip
    )


async def higher_indexed(tx: Tx, m: VersionReceived) -> UUID | None:
    """The highest `indexed` version above this one, if any (LLD 7.1.3 check 6)."""
    v = await tx.fetchval(
        "SELECT document_version_id FROM ingestion.document_version WHERE document_id = $1 "
        "AND tender_id IS NOT DISTINCT FROM $2 AND state = 'indexed' AND version_number > $3 "
        "ORDER BY version_number DESC LIMIT 1",
        m.document_id, m.tender_id, m.version_number,
    )  # fmt: skip
    return None if v is None else UUID(str(v))


async def insert_version(tx: Tx, m: VersionReceived, state: str) -> None:
    """Insert the row (S-01, or already quarantined or superseded). The collection stays empty."""
    await tx.execute(
        "INSERT INTO ingestion.document_version (document_version_id, tenant_id, tender_id, "
        "document_id, version_number, object_key, object_version_id, wrapped_data_key, "
        "data_key_version, media_type, extension, size_bytes, sha256, document_role, "
        "role_confidence, role_set_by_person, role_version, tender_restricted, "
        "duplicate_of_version_id, is_replacement, state) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,"
        "$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21::ingestion.version_state)",
        m.document_version_id, m.tenant_id, m.tender_id, m.document_id, m.version_number,
        m.object_key, m.object_version_id, m.wrapped_data_key, m.data_key_version, m.media_type,
        m.extension, m.size_bytes, m.sha256, m.claimed_role, m.role_confidence,
        m.role_set_by_person, m.role_version, m.tender_restricted, m.duplicate_of_version_id,
        m.is_replacement, state,
    )  # fmt: skip


async def insert_quarantine(
    tx: Tx,
    tenant_id: UUID,
    version_id: UUID,
    reason: str,
    klass: str,
    stage: str,
    cause: str | None,
    details: dict[str, Any] | None = None,
) -> int:
    """Append one quarantine row (ids and codes only, INT-8); returns the failure count."""
    await tx.execute(
        "INSERT INTO ingestion.quarantine (quarantine_id, tenant_id, document_version_id, reason, "
        "class, stage_failed, cause, details) VALUES ($1,$2,$3,$4::ingestion.quarantine_reason,"
        "$5::ingestion.quarantine_class,$6,$7,$8::jsonb)",
        uuid4(), tenant_id, version_id, reason, klass, stage, cause, json.dumps(details or {}),
    )  # fmt: skip
    return int(
        await tx.fetchval(
            "SELECT count(*) FROM ingestion.quarantine WHERE document_version_id = $1", version_id
        )
    )


async def last_quarantine(tx: Tx, version_id: UUID) -> tuple[str, str, str, str | None, int] | None:
    """The newest quarantine row of a version and how many there are."""
    r = await tx.fetchrow(
        "SELECT reason::text AS reason, class::text AS class, stage_failed, cause, "
        "(SELECT count(*) FROM ingestion.quarantine x WHERE x.document_version_id = $1) AS n "
        "FROM ingestion.quarantine WHERE document_version_id = $1 "
        "ORDER BY created_at DESC, quarantine_id DESC LIMIT 1",
        version_id,
    )
    if r is None:
        return None
    return r["reason"], r["class"], r["stage_failed"], r["cause"], int(r["n"])


class PgIntake:
    """The ``IntakeRepo`` port over this module's functions."""

    tenant_status = staticmethod(tenant_status)
    peek_tenant = staticmethod(peek_tenant)
    tombstone_status = staticmethod(tombstone_status)
    existing = staticmethod(existing)
    live_key_conflict = staticmethod(live_key_conflict)
    higher_indexed = staticmethod(higher_indexed)
    insert_version = staticmethod(insert_version)
    insert_quarantine = staticmethod(insert_quarantine)
    last_quarantine = staticmethod(last_quarantine)
