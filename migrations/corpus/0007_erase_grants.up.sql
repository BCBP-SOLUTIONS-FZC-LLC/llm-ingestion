-- The erase worker (ing_activity) deletes a tender's version rows and tombstones (LLD 8.3 step 4,
-- 8.5); chunk DELETE was granted in 0003. The service role (ing_app) writes intents only.
GRANT DELETE ON ingestion.document_version, ingestion.version_tombstone TO ing_activity;
