-- LLD 4.2 types used by the first tables, 4.4 TRG-1 and the document-lock helpers.
SET ROLE ing_owner;

CREATE TYPE ingestion.version_state AS ENUM
  ('received', 'parsing', 'indexed', 'quarantined', 'superseded', 'purged');
CREATE TYPE ingestion.knowledge_level AS ENUM ('TENDER', 'TENANT_WIDE', 'REFERENCE');
CREATE TYPE ingestion.script_direction AS ENUM ('ltr', 'rtl', 'mixed');
CREATE TYPE ingestion.tenant_status AS ENUM ('active', 'purging', 'purged');

-- TRG-1: updated_at and record_version, skipped when nothing changed.
CREATE FUNCTION ingestion.touch_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF ROW(NEW.*) IS NOT DISTINCT FROM ROW(OLD.*) THEN RETURN NEW; END IF;
  NEW.updated_at := now();
  NEW.record_version := OLD.record_version + 1;
  RETURN NEW;
END $$;

-- The document lock (LLD 4.4): pg_advisory_xact_lock on this key, never a session lock.
-- The tenant-wide sentinel is R&G's TENANT_WIDE value (LLD 4.3.1).
CREATE FUNCTION ingestion.doc_lock_key(p_tenant uuid, p_tender uuid, p_doc uuid)
RETURNS bigint LANGUAGE sql IMMUTABLE AS $$
  SELECT hashtextextended(
    p_tenant::text || ':' ||
    COALESCE(p_tender, '00000000-0000-7000-8000-4c4c4d000001'::uuid)::text || ':' ||
    p_doc::text, 0)
$$;

-- True when this transaction's backend holds the advisory lock on `p_key` (used by TRG-3 for S-09).
CREATE FUNCTION ingestion.holds_doc_lock(p_key bigint) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT EXISTS (
    SELECT 1 FROM pg_locks
    WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted AND objsubid = 1
      AND ((classid::bigint << 32) | objid::bigint) = p_key)
$$;
RESET ROLE;
