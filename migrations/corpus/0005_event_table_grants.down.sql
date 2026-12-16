REVOKE ALL ON ingestion.outbox_events, ingestion.outbox_dead_letters, ingestion.processed_events
  FROM ing_app, ing_activity;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA ingestion FROM ing_app, ing_activity;
REVOKE ALL ON ingestion.tenant_registry FROM ing_app;
