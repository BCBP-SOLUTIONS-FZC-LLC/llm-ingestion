-- The outbox and processed_events are eventcommon's tables (applied by the migrate module as the
-- migration role, so default privileges do not reach them). Grants as in LLD 4.3.3 and R&G's 0003.
GRANT SELECT, INSERT, UPDATE, DELETE ON ingestion.outbox_events, ingestion.outbox_dead_letters,
  ingestion.processed_events TO ing_app;
-- An ordered enqueue also reads the table (its ordering key and unpublished head), so SELECT too.
-- Found by running the store as the worker role.
GRANT SELECT, INSERT ON ingestion.outbox_events TO ing_activity;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA ingestion TO ing_app, ing_activity;
GRANT SELECT, INSERT, UPDATE ON ingestion.tenant_registry TO ing_app;
