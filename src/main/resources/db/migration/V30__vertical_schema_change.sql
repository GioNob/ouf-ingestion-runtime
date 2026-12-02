-- D-080 predecessor: sprint-03/task-75a (4668b1b0b73243b88a9a7fb01c163915fcfbbeaf), through V27.
-- Depends on V24 (api_schema_notice/api_cursor) and V27 (snapshot generations).
-- Enable ouf.ingestion.vertical.schema-change-enabled after V28, the shared wire, and D-080 qualification.
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_epoch text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_generation bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_mode text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_cursor text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_limit integer;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_changed_since timestamptz;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN target_page bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN target_generation bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN owner_notice_id text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_version bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_payload jsonb;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_fence uuid;

-- D-080: V25 selects only ACTIVE schedules. Keep the due time, enablement and
-- discovery evidence available to the candidate without occupying V25's head slot.
ALTER TABLE ouf_ingestion.ing_schedule DROP CONSTRAINT ing_schedule_state_check;
ALTER TABLE ouf_ingestion.ing_schedule ADD CONSTRAINT ing_schedule_state_check
  CHECK (state IN ('ACTIVE','VERTICAL_ACTIVE','PAUSED','DISABLED'));

CREATE FUNCTION ouf_ingestion.isolate_vertical_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.state IN ('ACTIVE','VERTICAL_ACTIVE') THEN
    NEW.state := CASE
      WHEN NEW.discovered_bundle#>>'{configuration,publishedBundle,extractionProfile,runtime,execution,acquisitionMode}' = 'VERTICAL_SOURCE_V1'
      THEN 'VERTICAL_ACTIVE' ELSE 'ACTIVE' END;
  END IF;
  RETURN NEW;
END
$$;

-- PostgreSQL runs gate_vertical_schedule first, preserving the time-zero decision.
CREATE TRIGGER isolate_vertical_schedule BEFORE INSERT OR UPDATE OF state, discovered_bundle
ON ouf_ingestion.ing_schedule FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.isolate_vertical_schedule();

UPDATE ouf_ingestion.ing_schedule SET state = 'VERTICAL_ACTIVE'
WHERE state = 'ACTIVE' AND
  discovered_bundle#>>'{configuration,publishedBundle,extractionProfile,runtime,execution,acquisitionMode}' = 'VERTICAL_SOURCE_V1';

-- D-080: V25's admission limit includes DRAINING. Isolate vertical runs using
-- their pinned execution mode so that discovery changes cannot reclassify them.
ALTER TABLE ouf_ingestion.ing_run DROP CONSTRAINT ing_run_state_check;
ALTER TABLE ouf_ingestion.ing_run ADD CONSTRAINT ing_run_state_check
  CHECK (state IN ('READY','PREFLIGHT','RUNNING','DRAINING','VERTICAL_DRAINING',
    'SUCCEEDED','COMPLETED_WITH_WARNINGS','FAILED','PAUSED','ABORTED'));

-- Published runs pin the PULL bundle before the worker maps it to its execution mode.
CREATE FUNCTION ouf_ingestion.is_vertical_execution_snapshot(snapshot jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT snapshot->>'acquisitionMode' = 'VERTICAL_SOURCE_V1'
    OR (snapshot->>'acquisitionMode' = 'PULL' AND
      snapshot#>>'{configuration,publishedBundle,extractionProfile,runtime,execution,acquisitionMode}' = 'VERTICAL_SOURCE_V1')
$$;

CREATE FUNCTION ouf_ingestion.isolate_vertical_run_drain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM ouf_ingestion.runtime_configuration_snapshot
    WHERE run_id = NEW.run_id AND ouf_ingestion.is_vertical_execution_snapshot(snapshot_json))
  THEN
    NEW.state := 'VERTICAL_DRAINING';
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER isolate_vertical_run_drain BEFORE UPDATE OF state
ON ouf_ingestion.ing_run FOR EACH ROW WHEN (NEW.state = 'DRAINING')
EXECUTE FUNCTION ouf_ingestion.isolate_vertical_run_drain();

CREATE FUNCTION ouf_ingestion.logical_run_state(stored_state text)
RETURNS text LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT CASE WHEN stored_state = 'VERTICAL_DRAINING' THEN 'DRAINING' ELSE stored_state END
$$;

CREATE OR REPLACE FUNCTION ouf_ingestion.capture_run_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- The migration changes the stored representation without a run transition.
  IF TG_OP = 'UPDATE' AND OLD.state = 'DRAINING' AND NEW.state = 'VERTICAL_DRAINING'
    AND OLD.phase IS NOT DISTINCT FROM NEW.phase THEN
    RETURN NEW;
  END IF;
  INSERT INTO ouf_ingestion.operational_event(severity,event_type,correlation_id,run_id,source_id,resource_type,resource_id,error_code,detail_json)
  VALUES(CASE WHEN NEW.state='FAILED' THEN 'ERROR' ELSE 'INFO' END,
    'RUN_'||ouf_ingestion.logical_run_state(NEW.state),NEW.correlation_id,NEW.run_id,NEW.source_id,
    'RUN',NEW.run_id::text,NEW.failure_code,jsonb_build_object('phase',NEW.phase,'bundleVersion',NEW.bundle_version));
  RETURN NEW;
END
$$;

UPDATE ouf_ingestion.ing_run r SET state = 'VERTICAL_DRAINING'
FROM ouf_ingestion.runtime_configuration_snapshot s
WHERE r.run_id = s.run_id AND r.state = 'DRAINING' AND ouf_ingestion.is_vertical_execution_snapshot(s.snapshot_json);

-- Keep the existing pause and partition resume state for both delivery lanes.
CREATE OR REPLACE FUNCTION ouf_ingestion.block_handoff(target uuid) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
 UPDATE ouf_ingestion.ing_run SET state='PAUSED',failure_code='ING_HANDOFF_BLOCKED',
  control_version=control_version+1,updated_at=clock_timestamp()
 WHERE run_id=target AND state IN ('RUNNING','DRAINING','VERTICAL_DRAINING','PAUSED') AND failure_code IS DISTINCT FROM 'ING_HANDOFF_BLOCKED';
 UPDATE ouf_ingestion.ing_partition SET handoff_resume_state=state,state='PAUSED',lease_owner=null,lease_until=null
 WHERE run_id=target AND state IN ('RUNNING','DRAINING');
 INSERT INTO ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
 SELECT gen_random_uuid(),run_id,source_id,'DELIVERY','ERROR','ING_HANDOFF_BLOCKED','run-handoffs:'||run_id,correlation_id
 FROM ouf_ingestion.ing_run WHERE run_id=target AND state='PAUSED'
 ON CONFLICT(run_id) WHERE issue_code='ING_HANDOFF_BLOCKED' DO NOTHING;
END $$;

-- V25 drains only the legacy outbox. Suppress successful completion while an
-- admitted vertical delivery still lacks a receipt, including stopped deliveries.
CREATE FUNCTION ouf_ingestion.guard_vertical_drain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM ouf_ingestion.api_delivery
    WHERE owner_run = NEW.run_id AND receipt_ref IS NULL)
  THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER guard_vertical_partition_drain BEFORE UPDATE OF state
ON ouf_ingestion.ing_partition FOR EACH ROW
WHEN (OLD.state = 'DRAINING' AND NEW.state = 'SUCCEEDED')
EXECUTE FUNCTION ouf_ingestion.guard_vertical_drain();

CREATE TRIGGER guard_vertical_run_drain BEFORE UPDATE OF state
ON ouf_ingestion.ing_run FOR EACH ROW
WHEN (OLD.state IN ('DRAINING','VERTICAL_DRAINING') AND NEW.state IN ('SUCCEEDED','COMPLETED_WITH_WARNINGS'))
EXECUTE FUNCTION ouf_ingestion.guard_vertical_drain();
