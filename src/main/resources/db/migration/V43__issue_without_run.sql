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
