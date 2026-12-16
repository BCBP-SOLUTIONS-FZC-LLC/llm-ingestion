-- LLD 4.3.3, 8.6: the working copy of the erasure ledger. Ids, counts and times only (ID-14).
-- The durable copy is in S3 (not built here). The row is also the marker that refuses a later
-- trigger for the same target (LLD 7.1.3 check 1, 8.3).
SET ROLE ing_owner;
CREATE TYPE ingestion.erasure_scope AS ENUM ('document_version', 'tender', 'tenant');
CREATE TYPE ingestion.erasure_status AS ENUM ('intent', 'running', 'completed');

CREATE TABLE ingestion.erasure_ledger (
  ledger_id      uuid PRIMARY KEY,
  tenant_id      uuid NOT NULL,
  scope          ingestion.erasure_scope NOT NULL,
  target_id      uuid NOT NULL,
  collection_ids uuid[] NOT NULL DEFAULT '{}',
  placement      jsonb NOT NULL DEFAULT '{}'::jsonb,
  status         ingestion.erasure_status NOT NULL DEFAULT 'intent',
  started_at     timestamptz NOT NULL DEFAULT now(),
  completed_at   timestamptz,
  counts         jsonb NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE (scope, target_id)
);
ALTER TABLE ingestion.erasure_ledger ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion.erasure_ledger FORCE ROW LEVEL SECURITY;
REVOKE ALL ON ingestion.erasure_ledger FROM PUBLIC;
CREATE POLICY tenant_isolation ON ingestion.erasure_ledger
  USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT ON ingestion.erasure_ledger TO ing_app;
GRANT SELECT, INSERT, UPDATE ON ingestion.erasure_ledger TO ing_activity;
-- No DELETE for anyone: the ledger stays (LLD 8.5).
RESET ROLE;
