-- Mirror the existing work incident in the same tenant registry used by lists,
-- explanations and immutable cursor transitions. A probe or a restart keeps its id.
ALTER TABLE ouf_ingestion.codelist_work
  ADD COLUMN recovery_issue uuid REFERENCES ouf_ingestion.runtime_issue(issue_id);

CREATE FUNCTION ouf_ingestion.codelist_recovery_incident() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.incident_open AND NEW.recovery_issue IS NULL THEN
    NEW.recovery_issue := gen_random_uuid();
    INSERT INTO ouf_ingestion.runtime_issue
      (issue_id,tenant_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
    VALUES (NEW.recovery_issue,NEW.tenant,NEW.source_id,'CODELIST','ERROR','ING_CODELIST_RECOVERY_WAIT',
            'codelist:'||NEW.recovery_issue,NEW.recovery_issue::text);
  ELSIF NOT NEW.incident_open AND NEW.recovery_issue IS NOT NULL AND NEW.finished_at IS NOT NULL THEN
    UPDATE ouf_ingestion.runtime_issue
       SET status='RESOLVED',resolved_at=NEW.finished_at,lock_version=lock_version+1,
           resolution_reason=NEW.reason,
           issue_code=CASE WHEN NEW.reason IN ('REVOKED','DELETED','SUPERSEDED','STALE_TARGET')
                           THEN 'ING_CODELIST_'||NEW.reason ELSE 'ING_CODELIST_RECOVERY_ENDED' END
     WHERE issue_id=NEW.recovery_issue AND tenant_id=NEW.tenant AND source_id=NEW.source_id
       AND issue_code='ING_CODELIST_RECOVERY_WAIT' AND status='OPEN';
  END IF;
  RETURN NEW;
END$$;

CREATE TRIGGER codelist_recovery_incident
  BEFORE INSERT OR UPDATE OF incident_open ON ouf_ingestion.codelist_work
  FOR EACH ROW WHEN (NEW.kind='RECOVERY')
  EXECUTE FUNCTION ouf_ingestion.codelist_recovery_incident();

-- Only actual, still open incidents. There is no reliable history for earlier closures.
UPDATE ouf_ingestion.codelist_work SET incident_open=true
 WHERE kind='RECOVERY' AND incident_open AND finished_at IS NULL;
