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
