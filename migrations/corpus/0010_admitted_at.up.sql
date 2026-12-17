-- LLD 17.3 (ID-23): a version admitted to run but still `received` counts against its tenant's
-- cap with the versions in `parsing`, so two admissions at once cannot exceed it.
SET ROLE ing_owner;
ALTER TABLE ingestion.document_version ADD COLUMN admitted_at timestamptz;
RESET ROLE;
