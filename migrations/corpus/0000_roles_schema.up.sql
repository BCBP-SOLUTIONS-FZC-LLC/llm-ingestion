-- LLD 4.1, 4.7: roles and schema `ingestion` of llm_corpus. R&G's migrations run first and create
-- rag_app / rag_activity; this one refuses to run without them (it grants them the read view).
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rag_app')
     OR NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rag_activity') THEN
    RAISE EXCEPTION 'roles rag_app and rag_activity missing: apply R&G''s corpus migrations first (LLD 4.7)';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ing_owner') THEN CREATE ROLE ing_owner NOLOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ing_app') THEN CREATE ROLE ing_app NOLOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ing_activity') THEN CREATE ROLE ing_activity NOLOGIN; END IF;
END $$;

-- ing_owner owns every object; nothing logs in as it. The migration role may SET ROLE to it.
-- No role is BYPASSRLS (LLD 4.1), so FORCE ROW LEVEL SECURITY binds the owner too.
GRANT ing_owner TO CURRENT_USER;
CREATE SCHEMA IF NOT EXISTS ingestion AUTHORIZATION ing_owner;
ALTER SCHEMA ingestion OWNER TO ing_owner;  -- the migrate module may have created it first
GRANT USAGE ON SCHEMA ingestion TO ing_app, ing_activity, rag_app, rag_activity;

-- Baseline for the API and consumers. ing_activity and R&G's roles get explicit grants per table.
ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  GRANT SELECT, INSERT, UPDATE ON TABLES TO ing_app;
ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  GRANT USAGE, SELECT ON SEQUENCES TO ing_app;
