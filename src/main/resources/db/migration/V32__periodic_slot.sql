-- Expand only after V31. V1/V4 runs and schedules, V14 schedule slot index,
-- V28 time zero and V31 ownership guards stay authoritative. No backfill.
ALTER TABLE ouf_ingestion.ing_schedule
  ADD COLUMN periodic_attempts integer NOT NULL DEFAULT 0,
  ADD COLUMN periodic_started_at timestamptz,
  ADD COLUMN periodic_retry_at timestamptz,
  ADD COLUMN periodic_block_code text;

-- One immutable C4 outbox entry per reservation. Only the checkpoint/receipt
-- barrier can close it. No delivery or RUNNING transition in the producer.
CREATE TABLE ouf_ingestion.periodic_slot (
  run_id uuid PRIMARY KEY REFERENCES ouf_ingestion.ing_run,
  schedule_id uuid NOT NULL REFERENCES ouf_ingestion.ing_schedule,
  due_at timestamptz NOT NULL,
  skipped_intervals bigint NOT NULL CHECK (skipped_intervals >= 0),
  tenant_id text NOT NULL,
  source_id text NOT NULL,
  type_code text NOT NULL,
  partition_key text NOT NULL,
  scope_id uuid NOT NULL,
  snapshot_generation bigint NOT NULL CHECK (snapshot_generation > 0),
  sequence_no bigint NOT NULL CHECK (sequence_no > 0),
  lot_id uuid NOT NULL UNIQUE CHECK (lot_id <> run_id),
  request_body bytea NOT NULL CHECK (octet_length(request_body) BETWEEN 1 AND 65536),
  request_hash text NOT NULL CHECK (request_hash ~ '^sha256:[0-9a-f]{64}$'),
  command_hash text NOT NULL CHECK (command_hash ~ '^sha256:[0-9a-f]{64}$'),
  prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  outcome_hash text CHECK (outcome_hash ~ '^sha256:[0-9a-f]{64}$'),
  receipt_ack_at timestamptz,
  reconciled_at timestamptz,
  UNIQUE (schedule_id, due_at),
  UNIQUE (scope_id, snapshot_generation),
  UNIQUE (tenant_id, source_id, type_code, partition_key, sequence_no),
  CHECK (reconciled_at IS NULL OR outcome_hash IS NOT NULL)
);
CREATE UNIQUE INDEX periodic_slot_open ON ouf_ingestion.periodic_slot
  (tenant_id, source_id, type_code, partition_key) WHERE reconciled_at IS NULL;
CREATE UNIQUE INDEX periodic_schedule_open ON ouf_ingestion.periodic_slot
  (schedule_id) WHERE reconciled_at IS NULL;
CREATE TRIGGER periodic_request_immutable BEFORE UPDATE OF
  run_id, schedule_id, due_at, skipped_intervals, tenant_id, source_id, type_code, partition_key,
  scope_id, snapshot_generation, sequence_no, lot_id, request_body, request_hash, command_hash, prepared_at
  OR DELETE ON ouf_ingestion.periodic_slot FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.reject_history_mutation();
