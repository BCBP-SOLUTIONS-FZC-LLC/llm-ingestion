-- LLD 4.4 (RLS-8): finish "every table is granted by name", found by the review of migration 0012.
--
-- 0012 removed the default privilege that gave ing_app SELECT, INSERT and UPDATE on every new
-- table, but three things still held their privilege only because that default fired when they
-- were created (0000 to 0003):
--   * ingestion.document_version for ing_app (0002 grants ing_activity only);
--   * ingestion.chunk SELECT for ing_app (0003 revokes INSERT, UPDATE and DELETE and leaves the
--     default SELECT);
--   * the read view v_chunk_read_v1, which the default also gave ing_app SELECT, INSERT and UPDATE
--     on. R&G reads the view as rag_app and rag_activity; nothing here reads it as ing_app.
-- The first two are named now, which changes nothing in effect. The view is taken from ing_app.
-- The default privilege on sequences (USAGE, SELECT) goes too: 0005 already grants USAGE on the
-- existing sequences by name, and a future one is granted when it is created.
--
-- Not changed, on purpose: UPDATE for ing_app on reindex_request, c_i6_intent and pending_role is
-- granted by name in 0008. No statement in src updates the first two today (the worker and the
-- sweeps will), but which role the sweeps run as is not decided, so it stays until it is.

GRANT SELECT, INSERT, UPDATE ON ingestion.document_version TO ing_app;
GRANT SELECT ON ingestion.chunk TO ing_app;

REVOKE ALL ON ingestion.v_chunk_read_v1 FROM ing_app;

ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  REVOKE USAGE, SELECT ON SEQUENCES FROM ing_app;
