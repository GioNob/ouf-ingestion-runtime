-- A request may have reached its owner even when no response reached this replica.
ALTER TABLE ouf_ingestion.periodic_reservation ADD COLUMN grant_request_hash text;

CREATE TABLE ouf_ingestion.periodic_preflight_history (
  preflight_name text NOT NULL,
  preflight_hash text PRIMARY KEY,
  preflight_json jsonb NOT NULL,
  request_hash text
);
CREATE INDEX periodic_retired_certificate ON ouf_ingestion.periodic_preflight_history
  (preflight_name, (preflight_json->>'gatewayCertificateSha256'));
CREATE INDEX periodic_request_history ON ouf_ingestion.periodic_preflight_history
  (request_hash) WHERE request_hash IS NOT NULL;
CREATE TRIGGER periodic_history_immutable BEFORE UPDATE OR DELETE
  ON ouf_ingestion.periodic_preflight_history FOR EACH ROW
  EXECUTE FUNCTION ouf_ingestion.reject_history_mutation();

-- A single state machine over the existing CHECK and publication fences.
-- Replacement archives the selected row and clears both proofs atomically.
-- Only schedule reconciliation can promote VERIFYING to CURRENT.
CREATE VIEW ouf_ingestion.periodic_preflight_state AS
  SELECT r.preflight_name, r.preflight_hash, r.preflight_json, r.grant_request_hash AS request_hash,
    CASE WHEN r.checked_at IS NOT NULL AND r.conflict_hash IS NULL AND NOT r.observed_disabled
           AND r.verification_block_code IS NULL AND r.expires_at > statement_timestamp()
           AND s.publication_enabled AND s.periodic_verified_until > statement_timestamp()
         THEN 'CURRENT' ELSE 'VERIFYING' END AS state
    FROM ouf_ingestion.periodic_reservation r
    LEFT JOIN ouf_ingestion.ing_schedule s
      ON s.tenant_id=r.tenant_id AND s.source_id=r.source_id AND s.periodic_owned
      AND s.publication_checksum=r.checksum AND s.publication_id=r.observed_publication
      AND s.publication_sequence=r.observed_sequence
    WHERE r.csv_partition IS NULL AND r.preflight_hash IS NOT NULL
  UNION ALL
  SELECT preflight_name, preflight_hash, preflight_json, request_hash, 'PREVIOUS'
    FROM ouf_ingestion.periodic_preflight_history;

-- Old rows are classified one at a time by the fenced reader. Never cast stored bytes here.
alter table ouf_ingestion.codelist_read add column retry_profile text;

-- A CSV lot has no run. Its incident belongs to a tenant and a source, like the others.
-- With a run, its present tenant still decides who reads the incident.
ALTER TABLE ouf_ingestion.runtime_issue
  ADD COLUMN tenant_id text,
  ALTER COLUMN run_id DROP NOT NULL;

-- Not a transition of any incident: the versions and the observation times stay as they are.
ALTER TABLE ouf_ingestion.runtime_issue DISABLE TRIGGER USER;
UPDATE ouf_ingestion.runtime_issue i SET tenant_id=r.tenant_id FROM ouf_ingestion.ing_run r WHERE r.run_id=i.run_id;
ALTER TABLE ouf_ingestion.runtime_issue ENABLE TRIGGER USER;
ALTER TABLE ouf_ingestion.runtime_issue ALTER COLUMN tenant_id SET NOT NULL;

CREATE INDEX runtime_issue_tenant_idx ON ouf_ingestion.runtime_issue(tenant_id,source_id,created_at DESC);

CREATE FUNCTION ouf_ingestion.maintain_runtime_issue_tenant() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner text;
BEGIN
 IF TG_OP='UPDATE' THEN
  IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN RAISE EXCEPTION 'ING_INCIDENT_IDENTITY_IMMUTABLE'; END IF;
  RETURN NEW;
 END IF;
 IF NEW.run_id IS NOT NULL THEN
  SELECT tenant_id INTO owner FROM ouf_ingestion.ing_run WHERE run_id=NEW.run_id;
  IF NEW.tenant_id IS NOT NULL AND NEW.tenant_id IS DISTINCT FROM owner THEN
   RAISE EXCEPTION 'ING_INCIDENT_TENANT_MISMATCH';
  END IF;
  NEW.tenant_id:=owner;
 END IF;
 RETURN NEW;
END$$;
CREATE TRIGGER runtime_issue_tenant BEFORE INSERT OR UPDATE ON ouf_ingestion.runtime_issue
FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.maintain_runtime_issue_tenant();

CREATE OR REPLACE FUNCTION ouf_ingestion.capture_incident_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' AND NEW.operational_version=OLD.operational_version THEN RETURN NEW; END IF;
 INSERT INTO ouf_ingestion.incident_transition(tenant_id,issue_id,issue_version,transition_kind,source_id,body,observed_at)
 VALUES(NEW.tenant_id,NEW.issue_id,NEW.operational_version,'CHANGE',NEW.source_id,ouf_ingestion.incident_safe_snapshot(NEW),NEW.last_updated_at);
 RETURN NEW;
END$$;

-- Reading the acquisition evidence, page by page.
CREATE INDEX acquisition_lineage_page ON ouf_ingestion.ing_lineage(run_id,lineage_id);
CREATE INDEX acquisition_handoff ON ouf_ingestion.handoff_outbox(run_id,lineage_id);
CREATE INDEX acquisition_copy ON ouf_ingestion.api_copy(started_run,started_at DESC,copy_id);
CREATE INDEX acquisition_unresolved ON ouf_ingestion.ing_quarantine(run_id)
  WHERE lifecycle_state NOT IN ('RESOLVED','DISMISSED','SUPERSEDED');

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

-- Mirror the existing work incident in the same tenant registry used by lists,
-- explanations and immutable cursor transitions. A probe or a restart keeps its id.
ALTER TABLE ouf_ingestion.codelist_work
  ADD COLUMN recovery_issue uuid REFERENCES ouf_ingestion.runtime_issue(issue_id),
  ADD COLUMN mandate_expires_at timestamptz,
  ADD COLUMN mandate_due timestamptz;

-- Additive, nullable for previous writers. No conversion of arbitrary stored request bytes.
CREATE INDEX codelist_first_expiry ON ouf_ingestion.codelist_work(mandate_expires_at)
  WHERE kind='FIRST_LOT' AND finished_at IS NULL;
CREATE INDEX codelist_first_budget ON ouf_ingestion.codelist_work(started_at)
  WHERE kind='FIRST_LOT' AND finished_at IS NULL AND NOT spent;
CREATE INDEX codelist_first_mandate ON ouf_ingestion.codelist_work(mandate_due)
  WHERE kind='FIRST_LOT' AND finished_at IS NULL AND mandate_due IS NOT NULL;

CREATE FUNCTION ouf_ingestion.codelist_recovery_incident() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE waiting text := CASE WHEN NEW.kind='FIRST_LOT' THEN 'ING_CODELIST_FIRST_LOT_WAIT'
                             ELSE 'ING_CODELIST_RECOVERY_WAIT' END;
BEGIN
  -- A later page or a new release check may stall again after the previous incident was resolved.
  IF NEW.incident_open AND (NEW.recovery_issue IS NULL OR NOT OLD.incident_open) THEN
    NEW.recovery_issue := gen_random_uuid();
    INSERT INTO ouf_ingestion.runtime_issue
      (issue_id,tenant_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
    VALUES (NEW.recovery_issue,NEW.tenant,NEW.source_id,'CODELIST','ERROR',waiting,
            'codelist:'||NEW.recovery_issue,NEW.recovery_issue::text);
  ELSIF NOT NEW.incident_open AND NEW.recovery_issue IS NOT NULL
        AND (NEW.finished_at IS NOT NULL OR NEW.kind='FIRST_LOT') THEN
    UPDATE ouf_ingestion.runtime_issue
       SET status='RESOLVED',resolved_at=coalesce(NEW.finished_at,clock_timestamp()),lock_version=lock_version+1,
           resolution_reason=NEW.reason,
           issue_code=CASE
             WHEN NEW.kind='FIRST_LOT' AND NEW.reason IN ('MANDATE_REVOKED','MANDATE_EXPIRED')
               THEN 'ING_CODELIST_'||NEW.reason
             WHEN NEW.kind='FIRST_LOT' AND NEW.finished_at IS NULL THEN 'ING_CODELIST_FIRST_LOT_RESUMED'
             WHEN NEW.kind='FIRST_LOT' THEN 'ING_CODELIST_FIRST_LOT_ENDED'
             WHEN NEW.reason IN ('REVOKED','DELETED','SUPERSEDED','STALE_TARGET') THEN 'ING_CODELIST_'||NEW.reason
             ELSE 'ING_CODELIST_RECOVERY_ENDED' END
     WHERE issue_id=NEW.recovery_issue AND tenant_id=NEW.tenant AND source_id=NEW.source_id
       AND issue_code=waiting AND status='OPEN';
  END IF;
  RETURN NEW;
END$$;

CREATE TRIGGER codelist_recovery_incident
  BEFORE INSERT OR UPDATE OF incident_open ON ouf_ingestion.codelist_work
  FOR EACH ROW
  EXECUTE FUNCTION ouf_ingestion.codelist_recovery_incident();

-- Only actual, still open incidents. There is no reliable history for earlier closures.
UPDATE ouf_ingestion.codelist_work SET incident_open=true
 WHERE incident_open AND finished_at IS NULL;
