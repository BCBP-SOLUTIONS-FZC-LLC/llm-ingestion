-- LLD 4.3.3, 11.4: written first when a delete, restore or purge arrives, even before the version.
-- TRG-4: a purged row accepts no other status.
SET ROLE ing_owner;
CREATE TYPE ingestion.tombstone_status AS ENUM ('deleted', 'restored', 'purged');

CREATE TABLE ingestion.version_tombstone (
  document_version_id uuid PRIMARY KEY,
  tenant_id           uuid NOT NULL,
  status              ingestion.tombstone_status NOT NULL,
  event_time          timestamptz NOT NULL,
  event_id            uuid NOT NULL,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  record_version      integer NOT NULL DEFAULT 1
);
ALTER TABLE ingestion.version_tombstone ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion.version_tombstone FORCE ROW LEVEL SECURITY;
REVOKE ALL ON ingestion.version_tombstone FROM PUBLIC;
CREATE POLICY tenant_isolation ON ingestion.version_tombstone
  USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
-- The consumers (ing_app) write tombstones first; the erase worker only reads them and deletes
-- them at a tender or tenant erase (0007).
GRANT SELECT, INSERT, UPDATE ON ingestion.version_tombstone TO ing_app;
GRANT SELECT ON ingestion.version_tombstone TO ing_activity;

CREATE TRIGGER trg_tomb_touch BEFORE UPDATE ON ingestion.version_tombstone
  FOR EACH ROW EXECUTE FUNCTION ingestion.touch_row();

CREATE FUNCTION ingestion.guard_tombstone_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.status = 'purged' AND ROW(NEW.*) IS DISTINCT FROM ROW(OLD.*) THEN
    RAISE EXCEPTION 'a purged tombstone accepts no change' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF NEW.document_version_id <> OLD.document_version_id OR NEW.tenant_id <> OLD.tenant_id THEN
    RAISE EXCEPTION 'tombstone identity is immutable' USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER trg_tomb_guard BEFORE UPDATE ON ingestion.version_tombstone
  FOR EACH ROW EXECUTE FUNCTION ingestion.guard_tombstone_update();
RESET ROLE;
