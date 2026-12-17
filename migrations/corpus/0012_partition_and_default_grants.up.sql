-- LLD 4.4: close direct access to the chunk partitions and the excess default grants.
--
-- 0000 set ALTER DEFAULT PRIVILEGES so that every new table of ing_owner in this schema grants
-- SELECT, INSERT and UPDATE to ing_app. A narrower GRANT written later does not take that away,
-- and a partition is a new table. Two results:
--   1. Each chunk_pN gave ing_app SELECT, INSERT and UPDATE, and has no row security. A query
--      through ``chunk`` applies only the parent's policy, but a query that names a partition
--      applies the partition's own (none), so ing_app could read every tenant's chunks.
--   2. erasure_ledger (0009 grants ing_app SELECT, INSERT) and quarantine (0008 grants SELECT,
--      INSERT; append-only, LLD 4.3) both kept UPDATE for ing_app.
-- Fix: nothing on the partitions for any runtime role, row security forced on them as well (so a
-- later grant cannot reopen the way round), the two UPDATEs revoked, and the default privilege
-- removed so a new table or partition holds nothing until a migration grants it, as for
-- ing_activity and R&G's roles. Access through the parent needs no privilege on a partition.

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
    EXECUTE format('REVOKE ALL ON %I.%I FROM PUBLIC, ing_app, ing_activity, rag_app, rag_activity',
                   part.nspname, part.relname);
    EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', part.nspname, part.relname);
    EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', part.nspname, part.relname);
    EXECUTE format($p$CREATE POLICY tenant_isolation ON %I.%I
      USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
      WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)$p$,
                   part.nspname, part.relname);
  END LOOP;
END $$;

REVOKE UPDATE ON ingestion.erasure_ledger, ingestion.quarantine FROM ing_app;

ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  REVOKE SELECT, INSERT, UPDATE ON TABLES FROM ing_app;
