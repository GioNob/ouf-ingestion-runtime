-- Reuse V31's admission lock, history checks and legacy run/schedule fences.
-- NULL partition preserves every existing reservation as API-owned.
ALTER TABLE ouf_ingestion.periodic_reservation
  ADD COLUMN csv_partition text,
  ADD COLUMN csv_binding jsonb,
  ADD COLUMN csv_activated_at timestamptz,
  ADD CONSTRAINT csv_publication_state CHECK (
    (csv_partition IS NULL AND csv_binding IS NULL AND csv_activated_at IS NULL)
    OR (csv_partition IS NOT NULL AND length(csv_partition)>0 AND preflight_hash IS NOT NULL
      AND (checked_at IS NULL) = (csv_binding IS NULL)
      AND (csv_activated_at IS NULL OR checked_at IS NOT NULL))
  );

CREATE INDEX csv_publication_pending ON ouf_ingestion.periodic_reservation(tenant_id,preflight_name)
  WHERE csv_binding IS NOT NULL AND csv_activated_at IS NULL AND conflict_hash IS NULL;
