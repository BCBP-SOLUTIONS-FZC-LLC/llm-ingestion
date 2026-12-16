ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion REVOKE ALL ON TABLES FROM ing_app;
ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion REVOKE ALL ON SEQUENCES FROM ing_app;
REVOKE USAGE ON SCHEMA ingestion FROM ing_app, ing_activity, rag_app, rag_activity;
-- The schema stays: eventcommon's outbox and inbox tables and both ledgers live in it (LLD 4.7).
