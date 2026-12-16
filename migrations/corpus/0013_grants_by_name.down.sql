-- Restores what 0013 up removed: ing_app's access to the read view and the default privilege on
-- sequences. The two GRANTs of the up (document_version, chunk) named privileges ing_app already
-- held, so there is nothing of them to take back.

GRANT SELECT, INSERT, UPDATE ON ingestion.v_chunk_read_v1 TO ing_app;

ALTER DEFAULT PRIVILEGES FOR ROLE ing_owner IN SCHEMA ingestion
  GRANT USAGE, SELECT ON SEQUENCES TO ing_app;
