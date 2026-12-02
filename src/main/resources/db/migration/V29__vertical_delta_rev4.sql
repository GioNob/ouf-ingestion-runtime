-- Expand the vertical lane. Historical admissions and predecessor wire envelopes are retained.
ALTER TABLE ouf_ingestion.api_event ADD COLUMN delta_rev4 boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN observation_epoch text
  GENERATED ALWAYS AS (first_envelope #>> '{apiObservation,epoch}') STORED;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN observation_kind text
  GENERATED ALWAYS AS (first_envelope #>> '{apiObservation,kind}') STORED;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN observation_generation bigint
  GENERATED ALWAYS AS ((first_envelope #>> '{apiObservation,generation}')::bigint) STORED;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN observation_publication text
  GENERATED ALWAYS AS (first_envelope #>> '{contractRefs,bundleRef}') STORED;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN rev4_outcome text CHECK (rev4_outcome='REVISION_ADVANCED');
CREATE UNIQUE INDEX api_event_rev4_identity ON ouf_ingestion.api_event
  (scope_id, observation_epoch, observation_kind, source_object_id,
   (CASE WHEN observation_kind='ABSENCE' THEN 0 ELSE revision END),
   (coalesce(observation_generation,0)), observation_publication);
CREATE INDEX api_event_rev4_rendering ON ouf_ingestion.api_event
  (scope_id, observation_epoch, observation_kind, source_object_id, revision, observation_generation, rendered_schema);
ALTER TABLE ouf_ingestion.api_event ADD COLUMN udp_failure_code text;
ALTER TABLE ouf_ingestion.api_event ADD COLUMN terminal_decision_ref text;
CREATE TABLE ouf_ingestion.api_handoff_conclusion (
  handoff_id text NOT NULL REFERENCES ouf_ingestion.api_event,
  decision_ref text NOT NULL,
  disposition text NOT NULL,
  occurrence_ref text NOT NULL,
  item_sha256 text,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(handoff_id,decision_ref,disposition,occurrence_ref)
);

ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN occurrence_lineage_id uuid;
ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN acquired_at timestamptz;
ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN item_sha256 text;
ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN rejected boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN terminal_decision_ref text;
ALTER TABLE ouf_ingestion.api_occurrence ADD COLUMN conflict_reported_at timestamptz;
CREATE INDEX api_occurrence_open_r4 ON ouf_ingestion.api_occurrence(original_handoff)
  WHERE rejected AND terminal_decision_ref IS NULL;

ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN delta_rev4 boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN watermark_at timestamptz;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN watermark_id text;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN watermark_floor timestamptz;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN watermark_worker uuid;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN watermark_slice_generation bigint;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN snapshot_generation bigint NOT NULL DEFAULT 0;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN snapshot_completed_at timestamptz;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN resume_override boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN blocked_epoch text;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN recovery_snapshot boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN bootstrap_pending boolean NOT NULL DEFAULT false;
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN decision_version bigint NOT NULL DEFAULT 0;

CREATE TABLE ouf_ingestion.api_position_decision (
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  generation bigint NOT NULL,
  decision_ref text NOT NULL,
  actor_subject text NOT NULL,
  reason text NOT NULL,
  action text NOT NULL,
  evidence jsonb NOT NULL,
  decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY(scope_id,generation)
);
CREATE TABLE ouf_ingestion.api_position_gap (
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  generation bigint NOT NULL,
  cause text NOT NULL,
  previous_epoch text NOT NULL,
  previous_page bigint NOT NULL,
  previous_cursor text,
  next_epoch text NOT NULL,
  snapshot_at text,
  PRIMARY KEY(scope_id,generation),
  FOREIGN KEY(scope_id,generation) REFERENCES ouf_ingestion.api_position_decision
);
ALTER TABLE ouf_ingestion.api_page ADD COLUMN position_mode text NOT NULL DEFAULT 'CURSOR';
ALTER TABLE ouf_ingestion.api_page ADD COLUMN snapshot_generation bigint;
ALTER TABLE ouf_ingestion.api_page ADD COLUMN cancelled boolean NOT NULL DEFAULT false;

CREATE TABLE ouf_ingestion.api_snapshot (
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  generation bigint NOT NULL,
  epoch text NOT NULL,
  publication_ref text NOT NULL,
  state text NOT NULL CHECK (state IN ('READING','VALIDATED','CANCELLED','COMPLETE')),
  base_page bigint NOT NULL,
  applied_page bigint NOT NULL,
  delta_mode text NOT NULL,
  snapshot_id text,
  snapshot_at text,
  cursor text,
  resume_cursor text,
  resume_watermark timestamptz,
  manifest_sha256 text,
  active_count bigint,
  missing_count bigint,
  decision_ref text,
  recovery boolean NOT NULL DEFAULT false,
  PRIMARY KEY (scope_id,generation)
);
CREATE UNIQUE INDEX api_snapshot_active ON ouf_ingestion.api_snapshot(scope_id)
  WHERE state IN ('READING','VALIDATED');
CREATE TABLE ouf_ingestion.api_snapshot_base (
  scope_id uuid NOT NULL,
  generation bigint NOT NULL,
  source_object_id text NOT NULL,
  last_revision bigint NOT NULL,
  PRIMARY KEY(scope_id,generation,source_object_id),
  FOREIGN KEY(scope_id,generation) REFERENCES ouf_ingestion.api_snapshot
);
CREATE TABLE ouf_ingestion.api_snapshot_seen (
  scope_id uuid NOT NULL,
  generation bigint NOT NULL,
  source_object_id text NOT NULL,
  PRIMARY KEY(scope_id,generation,source_object_id),
  FOREIGN KEY(scope_id,generation) REFERENCES ouf_ingestion.api_snapshot
);

-- Older workers may continue on untouched V24 scopes, but cannot claim a scope that adopted rev4.
CREATE FUNCTION ouf_ingestion.fence_legacy_delta_writer() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.delta_rev4 AND NEW.writer_run IS NOT NULL AND NEW.generation<>OLD.generation
    AND current_setting('ouf_ingestion.delta_rev4_worker',true) IS DISTINCT FROM 'on' THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER fence_legacy_delta_writer BEFORE UPDATE OF generation ON ouf_ingestion.api_cursor
FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.fence_legacy_delta_writer();
