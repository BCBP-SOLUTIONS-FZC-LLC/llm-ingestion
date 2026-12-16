-- LLD 4.3.3: quarantine (append-only), pending_role, reindex_request, c_i6_intent.
SET ROLE ing_owner;

CREATE TYPE ingestion.reindex_status AS ENUM ('pending', 'running', 'done', 'failed');
CREATE TYPE ingestion.reindex_reason AS ENUM ('manual_retry', 'role_corrected');
CREATE TYPE ingestion.quarantine_class AS ENUM ('document', 'contract', 'platform');
CREATE TYPE ingestion.quarantine_reason AS ENUM ('unsupported_format', 'size_exceeded',
  'virus_scan_failure', 'out_of_taxonomy', 'empty_extraction', 'parse_timeout', 'embed_failure',
  'store_failure', 'collection_contract_violation', 'collection_purging',
  'input_contract_violation', 'limit_exceeded', 'stage_failure');

CREATE TABLE ingestion.quarantine (
  quarantine_id       uuid PRIMARY KEY,
  tenant_id           uuid NOT NULL,
  document_version_id uuid NOT NULL,
  reason              ingestion.quarantine_reason NOT NULL,
  class               ingestion.quarantine_class NOT NULL,
  stage_failed        text NOT NULL,
  cause               text,
  details             jsonb NOT NULL DEFAULT '{}'::jsonb,   -- ids and codes, never content (INT-8)
  created_at          timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (tenant_id, document_version_id)
    REFERENCES ingestion.document_version (tenant_id, document_version_id)
);
CREATE INDEX quarantine_version ON ingestion.quarantine (tenant_id, document_version_id);

CREATE TABLE ingestion.pending_role (
  document_version_id uuid PRIMARY KEY,
  tenant_id           uuid NOT NULL,
  document_role       text NOT NULL,
  role_version        integer NOT NULL,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  record_version      integer NOT NULL DEFAULT 1
);

CREATE TABLE ingestion.reindex_request (
  request_id          uuid PRIMARY KEY,
  tenant_id           uuid NOT NULL,
  document_version_id uuid NOT NULL,
  reason              ingestion.reindex_reason NOT NULL,
  role_version        integer,
  status              ingestion.reindex_status NOT NULL DEFAULT 'pending',
  requested_by        text NOT NULL,
  completed_at        timestamptz,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  record_version      integer NOT NULL DEFAULT 1,
  CHECK (reason <> 'role_corrected'::ingestion.reindex_reason OR role_version IS NOT NULL)
);
CREATE UNIQUE INDEX uq_reindex_open ON ingestion.reindex_request (tenant_id, document_version_id)
  WHERE status IN ('pending', 'running');

CREATE TABLE ingestion.c_i6_intent (
  intent_id     uuid PRIMARY KEY,
  tenant_id     uuid NOT NULL,
  collection_id uuid NOT NULL,
  reason        text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  done_at       timestamptz
);

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['quarantine','pending_role','reindex_request','c_i6_intent'] LOOP
    EXECUTE format('ALTER TABLE ingestion.%I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('ALTER TABLE ingestion.%I FORCE ROW LEVEL SECURITY', t);
    EXECUTE format('REVOKE ALL ON ingestion.%I FROM PUBLIC', t);
    EXECUTE format($p$CREATE POLICY tenant_isolation ON ingestion.%I
      USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
      WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)$p$, t);
    EXECUTE format('GRANT SELECT, INSERT ON ingestion.%I TO ing_app, ing_activity', t);
  END LOOP;
END $$;
GRANT UPDATE ON ingestion.pending_role, ingestion.reindex_request, ingestion.c_i6_intent
  TO ing_app, ing_activity;
GRANT DELETE ON ingestion.quarantine, ingestion.pending_role, ingestion.reindex_request,
  ingestion.c_i6_intent TO ing_activity;  -- the erase worker (LLD 8.5)

CREATE TRIGGER trg_pending_touch BEFORE UPDATE ON ingestion.pending_role
  FOR EACH ROW EXECUTE FUNCTION ingestion.touch_row();
CREATE TRIGGER trg_reindex_touch BEFORE UPDATE ON ingestion.reindex_request
  FOR EACH ROW EXECUTE FUNCTION ingestion.touch_row();

-- The quarantine table is append-only (LLD 4.3.3).
CREATE FUNCTION ingestion.refuse_quarantine_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'quarantine is append-only' USING ERRCODE = 'integrity_constraint_violation';
END $$;
CREATE TRIGGER trg_quarantine_append_only BEFORE UPDATE ON ingestion.quarantine
  FOR EACH ROW EXECUTE FUNCTION ingestion.refuse_quarantine_change();
RESET ROLE;
