-- LLD 4.3.3 tenant_registry: ids only, no row security (RLS-4). processed_events and the outbox
-- are eventcommon's tables, applied into this schema by the migrate module before this set.
SET ROLE ing_owner;
CREATE TABLE ingestion.tenant_registry (
  tenant_id  uuid PRIMARY KEY,
  status     ingestion.tenant_status NOT NULL DEFAULT 'active',
  changed_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON ingestion.tenant_registry FROM PUBLIC;
RESET ROLE;
