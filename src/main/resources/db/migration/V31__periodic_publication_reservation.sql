-- Additive after V30. Depends on V1/V4 (core and schedule), V7 (partition
-- leases), V14/V21 (discovery) and V28 (receipt and time-zero guards).
CREATE TABLE ouf_ingestion.periodic_reservation (
  tenant_id text NOT NULL,
  source_id text NOT NULL,
  checksum text NOT NULL CHECK (checksum ~ '^sha256:[0-9a-f]{64}$'),
  preflight_name text NOT NULL UNIQUE,
  preflight_json jsonb,
  preflight_hash text,
  expires_at timestamptz,
  checked_at timestamptz,
  conflict_hash text,
  observed_sequence bigint,
  observed_publication uuid,
  observed_disabled boolean NOT NULL DEFAULT false,
  verification_generation bigint NOT NULL DEFAULT 0,
  verification_attempts integer NOT NULL DEFAULT 0,
  verification_until timestamptz,
  verification_retry_at timestamptz,
  verification_block_code text,
  PRIMARY KEY (tenant_id, source_id, checksum),
  CHECK ((preflight_json IS NULL) = (preflight_hash IS NULL)),
  CHECK ((preflight_json IS NULL) = (expires_at IS NULL)),
  CHECK (checked_at IS NULL OR preflight_json IS NOT NULL)
);

ALTER TABLE ouf_ingestion.ing_schedule
  ADD COLUMN periodic_owned boolean NOT NULL DEFAULT false,
  ADD COLUMN periodic_verified_until timestamptz;

ALTER TABLE ouf_ingestion.api_time_zero ADD COLUMN periodic_t0 timestamptz;

CREATE FUNCTION ouf_ingestion.periodic_reserved(t text, s text, h text)
RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM ouf_ingestion.periodic_reservation
    WHERE tenant_id=t AND source_id=s AND checksum=h)
$$;

-- These guards remain in the database on images which predate periodic claims.
CREATE FUNCTION ouf_ingestion.guard_periodic_schedule()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF current_setting('ouf_ingestion.periodic_worker',true) IS DISTINCT FROM 'on' THEN
    IF TG_OP='UPDATE' AND OLD.periodic_owned THEN
      IF NEW.state IN ('PAUSED','DISABLED') AND NEW.lease_owner IS NULL
        AND NEW.publication_id=OLD.publication_id AND NEW.publication_checksum=OLD.publication_checksum
      THEN RETURN NEW; END IF;
      RETURN NULL;
    END IF;
    IF NEW.periodic_owned OR
      ouf_ingestion.periodic_reserved(NEW.tenant_id,NEW.source_id,NEW.publication_checksum)
    THEN RETURN NULL; END IF;
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER gate_periodic_schedule BEFORE INSERT OR UPDATE OF discovered_bundle, publication_enabled, state, lease_until
ON ouf_ingestion.ing_schedule FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.guard_periodic_schedule();

CREATE FUNCTION ouf_ingestion.guard_periodic_run()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF current_setting('ouf_ingestion.periodic_worker',true) IS DISTINCT FROM 'on'
    AND (TG_OP='INSERT' OR (NEW.state='RUNNING' AND OLD.state<>'RUNNING'))
    AND ouf_ingestion.periodic_reserved(NEW.tenant_id,NEW.source_id,NEW.bundle_checksum)
  THEN RAISE EXCEPTION 'ING_PERIODIC_PUBLICATION_RESERVED' USING ERRCODE='check_violation';
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER gate_periodic_run BEFORE INSERT OR UPDATE OF state
ON ouf_ingestion.ing_run FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.guard_periodic_run();

CREATE FUNCTION ouf_ingestion.guard_periodic_partition()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.lease_owner IS NOT NULL AND NEW.lease_generation<>OLD.lease_generation
    AND current_setting('ouf_ingestion.periodic_worker',true) IS DISTINCT FROM 'on'
    AND EXISTS (SELECT 1 FROM ouf_ingestion.ing_run r WHERE r.run_id=NEW.run_id
      AND ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum))
  THEN RETURN NULL;
  END IF;
  RETURN NEW;
END
$$;

CREATE TRIGGER gate_periodic_partition BEFORE UPDATE OF lease_generation
ON ouf_ingestion.ing_partition FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.guard_periodic_partition();
