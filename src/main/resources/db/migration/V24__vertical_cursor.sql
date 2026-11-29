-- task-61g, ouf.delta-position.v1: vertical-source-v1 position, event register and transport lane.
-- D-080 expand only: new tables, no change to V1-V23 objects. The V23 predecessor never reads or writes them.
CREATE TABLE ouf_ingestion.api_cursor (
  scope_id uuid PRIMARY KEY,
  tenant_id text NOT NULL,
  source_id text NOT NULL,
  collection text NOT NULL,
  epoch text NOT NULL,
  binding_ref text NOT NULL,
  generation bigint NOT NULL DEFAULT 0,
  writer_run uuid REFERENCES ouf_ingestion.ing_run,
  lease_until timestamptz,
  confirmed_page bigint NOT NULL DEFAULT 0,
  confirmed_cursor text,
  last_page bigint NOT NULL DEFAULT 0,
  outcome_after bigint NOT NULL DEFAULT 0,
  block_code text,
  incident_id uuid,
  notice_id uuid,
  retry_started_at timestamptz,
  retry_attempts integer NOT NULL DEFAULT 0,
  retry_limit integer NOT NULL DEFAULT 128,
  retry_seconds bigint NOT NULL DEFAULT 86400,
  exhausted_run uuid REFERENCES ouf_ingestion.ing_run,
  recovery_session uuid REFERENCES ouf_ingestion.run_recovery_session,
  retry_at timestamptz,
  retry_run uuid REFERENCES ouf_ingestion.ing_run,
  UNIQUE (tenant_id, source_id, collection),
  CHECK (confirmed_page <= last_page)
);
CREATE INDEX api_cursor_retry_run ON ouf_ingestion.api_cursor(retry_run) WHERE retry_run IS NOT NULL;

CREATE TABLE ouf_ingestion.api_page (
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  page_no bigint NOT NULL,
  run_id uuid NOT NULL REFERENCES ouf_ingestion.ing_run,
  publication_ref text NOT NULL,
  from_cursor text,
  next_cursor text NOT NULL,
  has_more boolean NOT NULL,
  item_count integer NOT NULL CHECK (item_count BETWEEN 0 AND 1000),
  next_index integer NOT NULL DEFAULT 0 CHECK (next_index BETWEEN 0 AND item_count),
  item_run uuid REFERENCES ouf_ingestion.ing_run,
  quarantine_id uuid REFERENCES ouf_ingestion.ing_quarantine,
  quarantine_index integer CHECK (quarantine_index = next_index),
  page_body bytea NOT NULL,
  schema_fields jsonb,
  position_expires_at timestamptz,
  rendered_schema text NOT NULL,
  fields_sha256 text NOT NULL CHECK (fields_sha256 ~ '^[0-9a-f]{64}$'),
  confirmed_at timestamptz,
  PRIMARY KEY (scope_id, page_no)
);

CREATE TABLE ouf_ingestion.api_event (
  handoff_id text PRIMARY KEY,
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  source_object_id text NOT NULL,
  revision bigint NOT NULL,
  publication_ref text NOT NULL,
  rendered_schema text NOT NULL,
  item_sha256 text NOT NULL,
  lineage_id uuid NOT NULL UNIQUE REFERENCES ouf_ingestion.ing_lineage,
  first_envelope jsonb NOT NULL,
  retain_until timestamptz NOT NULL,
  outcome text CHECK (outcome IN ('APPLIED','DUPLICATE','DUPLICATE_REPUBLISHED','SUPERSEDED','RETIRED','REACTIVATED','SEEN','CONFLICT')),
  UNIQUE (scope_id, source_object_id, revision, publication_ref)
);
CREATE INDEX api_event_by_rendering ON ouf_ingestion.api_event(scope_id,source_object_id,revision,rendered_schema);
CREATE TRIGGER api_first_admission_immutable BEFORE UPDATE OF handoff_id,scope_id,source_object_id,revision,
  publication_ref,rendered_schema,item_sha256,lineage_id,first_envelope ON ouf_ingestion.api_event
  FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.reject_history_mutation();

-- V23 workers only claim handoff_outbox. New wire identities stay in this transport lane.
CREATE TABLE ouf_ingestion.api_delivery (
  handoff_id text PRIMARY KEY REFERENCES ouf_ingestion.api_event,
  local_id uuid NOT NULL UNIQUE,
  run_id uuid NOT NULL REFERENCES ouf_ingestion.ing_run,
  sequence_no bigint NOT NULL,
  owner_run uuid NOT NULL REFERENCES ouf_ingestion.ing_run,
  receipt_ref text,
  attempts integer NOT NULL DEFAULT 0,
  started_at timestamptz,
  retry_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_id uuid,
  stop_code text,
  delivery_session_id uuid REFERENCES ouf_ingestion.run_recovery_session,
  UNIQUE (run_id,sequence_no)
);
CREATE INDEX api_delivery_owner ON ouf_ingestion.api_delivery(owner_run) WHERE receipt_ref IS NULL;
CREATE INDEX api_delivery_due ON ouf_ingestion.api_delivery(retry_at) WHERE receipt_ref IS NULL AND stop_code IS NULL;
CREATE TABLE ouf_ingestion.api_occurrence (
  scope_id uuid NOT NULL,
  page_no bigint NOT NULL,
  item_index integer NOT NULL,
  original_handoff text NOT NULL REFERENCES ouf_ingestion.api_event,
  quarantine_id uuid REFERENCES ouf_ingestion.ing_quarantine,
  PRIMARY KEY (scope_id,page_no,item_index),
  FOREIGN KEY (scope_id,page_no) REFERENCES ouf_ingestion.api_page
);
CREATE INDEX api_occurrence_original ON ouf_ingestion.api_occurrence(original_handoff);

CREATE TABLE ouf_ingestion.api_schema_notice (
  notice_id uuid PRIMARY KEY,
  producer_run uuid NOT NULL REFERENCES ouf_ingestion.ing_run,
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  publication_ref text NOT NULL,
  frozen_page bigint NOT NULL,
  frozen_cursor text,
  resume_page bigint NOT NULL,
  incident_key text NOT NULL UNIQUE,
  open_payload jsonb NOT NULL,
  payload jsonb NOT NULL,
  observation_polls bigint NOT NULL,
  delivered_version bigint NOT NULL DEFAULT 0,
  version bigint NOT NULL DEFAULT 1,
  attempts integer NOT NULL DEFAULT 0,
  started_at timestamptz,
  retry_at timestamptz,
  stopped boolean NOT NULL DEFAULT false
);
