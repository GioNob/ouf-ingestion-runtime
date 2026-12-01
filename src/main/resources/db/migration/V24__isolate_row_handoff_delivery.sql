-- The predecessor claims and retries through handoff_budget. Keep its columns
-- and legacy semantics while excluding ROW payloads in every delivery state.
ALTER VIEW ouf_ingestion.handoff_budget RENAME TO handoff_delivery_budget;

CREATE VIEW ouf_ingestion.handoff_budget AS
 SELECT b.* FROM ouf_ingestion.handoff_delivery_budget b
 JOIN ouf_ingestion.handoff_outbox h USING (handoff_id)
 WHERE NOT jsonb_exists(h.payload_json, 'propertyProvenance');
