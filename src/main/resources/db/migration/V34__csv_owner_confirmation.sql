-- V33 reservations retain their discriminator but are not owner confirmations.
-- Only a newly confirmed preflight can acquire this binding.
ALTER TABLE ouf_ingestion.periodic_reservation
  ADD COLUMN csv_owner_hash text,
  ADD CONSTRAINT csv_owner_preflight CHECK (csv_owner_hash IS NULL OR
    (csv_partition IS NOT NULL AND preflight_hash IS NOT NULL AND csv_owner_hash = preflight_hash));
