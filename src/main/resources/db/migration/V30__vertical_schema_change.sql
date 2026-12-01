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
WHEN (OLD.state = 'DRAINING' AND NEW.state IN ('SUCCEEDED','COMPLETED_WITH_WARNINGS'))
EXECUTE FUNCTION ouf_ingestion.guard_vertical_drain();
