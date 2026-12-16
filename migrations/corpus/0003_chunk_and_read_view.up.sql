-- LLD 4.3.2 chunk (hash-partitioned by tenant), TRG-5, and the versioned read view for R&G (ID-29).
SET ROLE ing_owner;

CREATE TABLE ingestion.chunk (
  document_version_id uuid NOT NULL,
  chunk_ordinal       integer NOT NULL,
  index_generation    integer NOT NULL,
  collection_id       uuid NOT NULL,
  tenant_id           uuid NOT NULL,
  tender_id           uuid NOT NULL,
  chunk_id            text GENERATED ALWAYS AS (document_version_id::text || ':' || chunk_ordinal::text) STORED,
  document_id         uuid NOT NULL,
  document_version    integer NOT NULL,
  knowledge_level     ingestion.knowledge_level NOT NULL,
  language            text NOT NULL,
  script_direction    ingestion.script_direction NOT NULL,
  document_role       text NOT NULL CHECK (document_role <> ''),
  document_title      text NOT NULL CHECK (document_title <> ''),
  heading_path        text[] NOT NULL DEFAULT '{}',
  clause_ref          text,
  page_number         integer,
  bbox                jsonb,
  "references"        text[] NOT NULL DEFAULT '{}',
  entity_types        text[] NOT NULL DEFAULT '{}',
  is_sub_span         boolean NOT NULL DEFAULT false,
  parent_chunk_id     text,
  lane                text NOT NULL,
  parser_id           text NOT NULL,
  parser_version      text NOT NULL,
  chunker_version     text NOT NULL,
  embedding_model_version text NOT NULL,
  profile_version     text NOT NULL,
  profile_ingestion_version text NOT NULL,
  language_config_version text NOT NULL,
  text                text NOT NULL CHECK (text <> ''),
  tsv                 tsvector NOT NULL,
  is_current          boolean NOT NULL DEFAULT false,
  created_at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, document_version_id, chunk_ordinal, index_generation, collection_id),
  FOREIGN KEY (tenant_id, document_version_id)
    REFERENCES ingestion.document_version (tenant_id, document_version_id)
) PARTITION BY HASH (tenant_id);

-- Partition count is *to be measured* (LLD 4.3.2); eight is the working value until then.
DO $$
BEGIN
  FOR i IN 0..7 LOOP
    EXECUTE format(
      'CREATE TABLE ingestion.chunk_p%s PARTITION OF ingestion.chunk FOR VALUES WITH (MODULUS 8, REMAINDER %s)',
      i, i);
  END LOOP;
END $$;

CREATE INDEX ix_chunk_scope ON ingestion.chunk
  (tenant_id, tender_id, collection_id, index_generation, is_current);
CREATE INDEX ix_chunk_tsv ON ingestion.chunk USING gin (tsv);

ALTER TABLE ingestion.chunk ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion.chunk FORCE ROW LEVEL SECURITY;
REVOKE ALL ON ingestion.chunk FROM PUBLIC;
CREATE POLICY tenant_isolation ON ingestion.chunk
  USING      (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
  WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
-- Chunks are written and deleted by the worker role only; the service role (API, consumers) reads.
REVOKE INSERT, UPDATE, DELETE ON ingestion.chunk FROM ing_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ingestion.chunk TO ing_activity;

-- TRG-5: immutable after write except is_current and document_role.
CREATE FUNCTION ingestion.guard_chunk_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- chunk_id is generated: it is not yet computed in NEW inside a BEFORE trigger, so it is left out.
  IF (to_jsonb(NEW) - 'is_current' - 'document_role' - 'chunk_id') IS DISTINCT FROM
     (to_jsonb(OLD) - 'is_current' - 'document_role' - 'chunk_id') THEN
    RAISE EXCEPTION 'chunk is immutable except is_current and document_role'
      USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER trg_chunk_guard BEFORE UPDATE ON ingestion.chunk
  FOR EACH ROW EXECUTE FUNCTION ingestion.guard_chunk_update();

-- ID-29: R&G reads only this view. security_invoker, so the reader's own row security applies and
-- the reader needs privileges on the columns below, and only those columns.
CREATE VIEW ingestion.v_chunk_read_v1 WITH (security_invoker = true) AS
SELECT tenant_id, tender_id, collection_id, index_generation, is_current, chunk_id, document_id,
       document_version, document_title, document_role, language,
       array_to_string(heading_path, ' > ') AS heading_path,
       clause_ref, parent_chunk_id, text, tsv,
       'simple'::text AS lexical_config,
       language_config_version
FROM ingestion.chunk;
GRANT SELECT ON ingestion.v_chunk_read_v1 TO rag_app, rag_activity;
GRANT SELECT (tenant_id, tender_id, collection_id, index_generation, is_current, chunk_id,
              document_id, document_version, document_title, document_role, language, heading_path,
              clause_ref, parent_chunk_id, text, tsv, language_config_version)
  ON ingestion.chunk TO rag_app, rag_activity;
RESET ROLE;
