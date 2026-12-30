-- Keep the CHECK used by the command immutable. Only the latest technical
-- generation may answer a new CHECK, including after a lost response.
ALTER TABLE ouf_ingestion.periodic_reservation
  ADD COLUMN csv_renewal jsonb,
  ADD COLUMN csv_renewal_hash text,
  ADD COLUMN csv_renewal_until timestamptz,
  ADD COLUMN csv_renewal_checked_at timestamptz,
  ADD CONSTRAINT csv_renewal_state CHECK (
    (csv_renewal IS NULL AND csv_renewal_hash IS NULL AND csv_renewal_until IS NULL
      AND csv_renewal_checked_at IS NULL)
    OR (csv_renewal IS NOT NULL AND csv_renewal_hash IS NOT NULL AND csv_renewal_until IS NOT NULL
      AND csv_partition IS NOT NULL AND checked_at IS NOT NULL AND csv_renewal_until > expires_at)
  );
