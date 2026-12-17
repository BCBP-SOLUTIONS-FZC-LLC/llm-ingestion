-- Local dev bootstrap, run once by the postgres image (as superuser ing_admin).
-- Migrations create the NOLOGIN group roles; here they are pre-created only to hang login roles off.
-- R&G's roles are included because llm_corpus is shared and R&G's migrations (run first) reuse them.
-- R&G's second database (its migrations create the tables); R&G's service runs on our stack in tests.
SELECT 'CREATE DATABASE llm_generation'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'llm_generation')\gexec

DO $$
DECLARE r text;
BEGIN
  FOREACH r IN ARRAY ARRAY['ing_app','ing_activity','rag_app','rag_activity'] LOOP
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r || '_login') THEN
      EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L IN ROLE %I', r || '_login', 'devpassword', r);
    END IF;
  END LOOP;
END
$$;

-- eventcommon's outbox and inbox use fixed, unqualified table names, so the runtime logins resolve
-- them in our schema (LLD 4.7). A role setting reaches every pooled server connection, which a
-- startup option would not through PgBouncer. Platform provisions the same setting in staging.
ALTER ROLE ing_app_login SET search_path = ingestion;
ALTER ROLE ing_activity_login SET search_path = ingestion;
