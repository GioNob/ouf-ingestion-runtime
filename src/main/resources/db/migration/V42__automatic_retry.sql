-- Keep V5's bounded attempts counter readable by the preceding release.
-- The append-only attempt number and the lease generation use cumulative_attempts.
ALTER TABLE ouf_ingestion.replay_execution
  ADD COLUMN cumulative_attempts integer NOT NULL DEFAULT 0,
  ADD COLUMN first_attempt_at timestamptz;
ALTER TABLE ouf_ingestion.ing_run ADD COLUMN recovery_retry_at timestamptz;

-- Only the discovery cursor and the attempt budget. No credentials or response bodies.
CREATE TABLE ouf_ingestion.discovery_retry (
  operation text PRIMARY KEY,
  checkpoint text NOT NULL DEFAULT '',
  generation bigint NOT NULL DEFAULT 1,
  attempts integer NOT NULL DEFAULT 1,
  started_at timestamptz DEFAULT clock_timestamp(),
  due timestamptz NOT NULL,
  lease_until timestamptz,
  incident_open boolean NOT NULL DEFAULT false
);

ALTER TABLE ouf_ingestion.api_schema_notice
  ADD COLUMN dispatch_until timestamptz,
  ADD COLUMN refusal_code text;
