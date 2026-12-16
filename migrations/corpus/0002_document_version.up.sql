-- LLD 4.3.1 document_version, 4.4 RLS and triggers TRG-1, TRG-3 and the placement rule.
SET ROLE ing_owner;

CREATE TABLE ingestion.document_version (
  document_version_id   uuid PRIMARY KEY,
  tenant_id             uuid NOT NULL,
  tender_id             uuid,
  document_id           uuid NOT NULL,
  version_number        integer NOT NULL,
  object_key            text,
  object_version_id     text NOT NULL,
  wrapped_data_key      text,
  data_key_version      integer NOT NULL,
  media_type            text NOT NULL,
  extension             text,
  size_bytes            bigint NOT NULL,
  sha256                text NOT NULL,
  document_role         text,
  role_confidence       numeric NOT NULL,
  role_set_by_person    boolean NOT NULL,
  role_version          integer NOT NULL,
  tender_restricted     boolean NOT NULL,
  duplicate_of_version_id uuid,
  is_replacement        boolean NOT NULL,
  majority_language     text,
  pages_needs_review    integer NOT NULL DEFAULT 0,
  pages_parsed          integer,
  ocr_pages             integer,
  state                 ingestion.version_state NOT NULL DEFAULT 'received',
  hold_reason           text,
  held_since            timestamptz,
  hold_seconds          integer NOT NULL DEFAULT 0,
  indexed_notified_at   timestamptz,
  collection_id         uuid,
  promoted_from_collection_id uuid,
  physical_collection   text,
  shard_key             text,
  knowledge_level       ingestion.knowledge_level,
  index_generation      integer,
  embedding_profile     text,
  domain_profile_version text,
  language_config_version text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  record_version integer NOT NULL DEFAULT 1,
  UNIQUE (tenant_id, document_version_id),
  CHECK ((collection_id IS NULL) = (knowledge_level IS NULL)),
  CHECK (state NOT IN ('parsing', 'indexed') OR collection_id IS NOT NULL),
  CHECK (document_role IS NOT NULL OR state IN ('received', 'quarantined', 'purged'))
);
CREATE UNIQUE INDEX uq_dv_logical ON ingestion.document_version
  (tenant_id, COALESCE(tender_id, '00000000-0000-7000-8000-4c4c4d000001'::uuid), document_id, version_number)
  WHERE state NOT IN ('quarantined', 'purged');

ALTER TABLE ingestion.document_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion.document_version FORCE ROW LEVEL SECURITY;
REVOKE ALL ON ingestion.document_version FROM PUBLIC;
CREATE POLICY tenant_isolation ON ingestion.document_version
  USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT, UPDATE ON ingestion.document_version TO ing_activity;

CREATE TRIGGER trg_dv_touch BEFORE UPDATE ON ingestion.document_version
  FOR EACH ROW EXECUTE FUNCTION ingestion.touch_row();

-- TRG-3 and ST-3, plus the immutable identity and the write-once placement (LLD 4.3.1 rules).
CREATE FUNCTION ingestion.guard_version_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.document_version_id <> OLD.document_version_id OR NEW.tenant_id <> OLD.tenant_id
     OR NEW.tender_id IS DISTINCT FROM OLD.tender_id OR NEW.document_id <> OLD.document_id
     OR NEW.version_number <> OLD.version_number THEN
    RAISE EXCEPTION 'document_version identity is immutable' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF OLD.collection_id IS NOT NULL AND (
       NEW.collection_id IS DISTINCT FROM OLD.collection_id
    OR NEW.physical_collection IS DISTINCT FROM OLD.physical_collection
    OR NEW.shard_key IS DISTINCT FROM OLD.shard_key
    OR NEW.knowledge_level IS DISTINCT FROM OLD.knowledge_level) THEN
    RAISE EXCEPTION 'placement is written once' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF NEW.state IS DISTINCT FROM OLD.state THEN
    IF OLD.state = 'purged' THEN
      RAISE EXCEPTION 'no move out of purged' USING ERRCODE = 'integrity_constraint_violation';
    ELSIF OLD.state = 'superseded' AND NEW.state NOT IN ('purged', 'indexed') THEN
      RAISE EXCEPTION 'superseded moves only to purged or indexed' USING ERRCODE = 'integrity_constraint_violation';
    ELSIF OLD.state = 'superseded' AND NEW.state = 'indexed'
          AND NOT ingestion.holds_doc_lock(ingestion.doc_lock_key(OLD.tenant_id, OLD.tender_id, OLD.document_id)) THEN
      RAISE EXCEPTION 'superseded to indexed needs the document lock' USING ERRCODE = 'integrity_constraint_violation';
    ELSIF OLD.state = 'indexed' AND NEW.state IN ('parsing', 'quarantined') THEN
      RAISE EXCEPTION 'indexed never moves to parsing or quarantined' USING ERRCODE = 'integrity_constraint_violation';
    END IF;
  ELSIF OLD.state = 'purged' THEN
    RAISE EXCEPTION 'a purged row accepts no change' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER trg_dv_guard BEFORE UPDATE ON ingestion.document_version
  FOR EACH ROW EXECUTE FUNCTION ingestion.guard_version_update();
RESET ROLE;
