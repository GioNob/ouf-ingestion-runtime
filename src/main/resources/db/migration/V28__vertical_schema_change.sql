-- D-080 predecessor: sprint-03/task-75a (4668b1b0b73243b88a9a7fb01c163915fcfbbeaf), through V27.
-- Depends on V24 (api_schema_notice/api_cursor) and V27 (snapshot generations).
-- Enable ouf.ingestion.vertical.schema-change-enabled after V28, the shared wire, and D-080 qualification.
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_epoch text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_generation bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_mode text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_cursor text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN suspended_limit integer;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN frozen_changed_since timestamptz;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN target_page bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN target_generation bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN owner_notice_id text;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_version bigint;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_payload jsonb;
ALTER TABLE ouf_ingestion.api_schema_notice ADD COLUMN dispatch_fence uuid;
