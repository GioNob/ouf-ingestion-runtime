-- D-109: admission evidence and stable run identity for new vertical collections.
-- V25 workers still use ing_schedule; the gate applies to their upserts too.
ALTER TABLE ouf_ingestion.api_cursor ADD COLUMN legacy_bootstrap boolean NOT NULL DEFAULT false;
UPDATE ouf_ingestion.api_cursor SET legacy_bootstrap=true;

CREATE TABLE ouf_ingestion.api_time_zero (
  tenant_id text NOT NULL,
  source_id text NOT NULL,
  collection text NOT NULL,
  publication_id uuid NOT NULL,
  publication_ref text NOT NULL,
  receipt_id uuid UNIQUE,
  run_id uuid UNIQUE REFERENCES ouf_ingestion.ing_run,
  checkpoint_ref text,
  completed_at timestamptz,
  PRIMARY KEY (tenant_id, source_id, collection, publication_id),
  UNIQUE (tenant_id, source_id, publication_id)
);

CREATE FUNCTION ouf_ingestion.vertical_bootstrap_allowed(t text, s text, c text, p uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT coalesce(
    (SELECT receipt_id IS NOT NULL FROM ouf_ingestion.api_time_zero
      WHERE tenant_id=t AND source_id=s AND collection=c AND publication_id=p),
    EXISTS(SELECT 1 FROM ouf_ingestion.api_time_zero
      WHERE tenant_id=t AND source_id=s AND collection=c AND completed_at IS NOT NULL)
    OR EXISTS(SELECT 1 FROM ouf_ingestion.api_cursor
      WHERE tenant_id=t AND source_id=s AND collection=c AND legacy_bootstrap)
  )
$$;

CREATE FUNCTION ouf_ingestion.guard_vertical_schedule()
RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  execution jsonb := NEW.discovered_bundle#>'{configuration,publishedBundle,extractionProfile,runtime,execution}';
BEGIN
  IF execution->>'acquisitionMode'='VERTICAL_SOURCE_V1' AND
    NOT ouf_ingestion.vertical_bootstrap_allowed(NEW.tenant_id, NEW.source_id,
      execution#>>'{readParameters,api,collection}', NEW.publication_id) THEN
    NEW.state := 'DISABLED';
    NEW.publication_enabled := false;
    NEW.lease_owner := NULL;
    NEW.lease_until := NULL;
  ELSIF current_setting('ouf_ingestion.time_zero_worker',true) IS DISTINCT FROM 'on' AND
    EXISTS(SELECT 1 FROM ouf_ingestion.api_time_zero z WHERE z.tenant_id=NEW.tenant_id
      AND z.source_id=NEW.source_id AND z.publication_id=NEW.publication_id AND z.completed_at IS NULL) THEN
    IF NEW.lease_owner IS NOT NULL THEN RETURN NULL; END IF;
    NEW.state := 'DISABLED';
  ELSIF EXISTS(SELECT 1 FROM ouf_ingestion.api_time_zero z JOIN ouf_ingestion.ing_run r ON r.run_id=z.run_id
      WHERE z.tenant_id=NEW.tenant_id AND z.source_id=NEW.source_id AND z.publication_id=NEW.publication_id
        AND z.completed_at IS NULL AND r.state<>'PREFLIGHT') THEN
    NEW.next_run_at := 'infinity';
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER gate_vertical_schedule BEFORE INSERT OR UPDATE OF discovered_bundle, publication_enabled, state, lease_until
ON ouf_ingestion.ing_schedule FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.guard_vertical_schedule();

-- A V25 worker cannot take ownership of the new first-run lifecycle.
CREATE FUNCTION ouf_ingestion.guard_vertical_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.lease_owner IS NOT NULL AND NEW.lease_generation<>OLD.lease_generation
    AND current_setting('ouf_ingestion.time_zero_worker',true) IS DISTINCT FROM 'on'
    AND EXISTS(SELECT 1 FROM ouf_ingestion.api_time_zero z WHERE z.run_id=NEW.run_id AND z.completed_at IS NULL)
  THEN RETURN NULL;
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER gate_vertical_partition BEFORE UPDATE OF lease_generation
ON ouf_ingestion.ing_partition FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.guard_vertical_partition();

-- Fence an unconfirmed publication discovered by V25 before migration.
UPDATE ouf_ingestion.ing_schedule SET publication_enabled=publication_enabled
WHERE discovered_bundle#>>'{configuration,publishedBundle,extractionProfile,runtime,execution,acquisitionMode}'='VERTICAL_SOURCE_V1';
