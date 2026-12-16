-- Restores what 0012 up removed: the default privilege of ing_app on new tables, UPDATE on the
-- ledger and quarantine, and ing_app's SELECT, INSERT and UPDATE on the partitions, without the
-- row security 0012 added to them. This is the state with the bypass; it exists so the migrations
-- round-trip.

ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  GRANT SELECT, INSERT, UPDATE ON TABLES TO ing_app;

GRANT UPDATE ON ingestion.erasure_ledger, ingestion.quarantine TO ing_app;

DO $$
DECLARE part record;
BEGIN
  FOR part IN
    SELECT n.nspname, c.relname
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE i.inhparent = 'ingestion.chunk'::regclass
  LOOP
    EXECUTE format('DROP POLICY tenant_isolation ON %I.%I', part.nspname, part.relname);
    EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', part.nspname, part.relname);
    EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', part.nspname, part.relname);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON %I.%I TO ing_app', part.nspname, part.relname);
  END LOOP;
END $$;
