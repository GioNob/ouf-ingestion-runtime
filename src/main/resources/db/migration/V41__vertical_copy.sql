-- D-154: the copy of a vertical source. Downloaded in full, then checked without asking the source again.
-- Expand only. The position of the source stays in api_cursor and api_page: a copy never moves it.
CREATE TABLE ouf_ingestion.api_copy (
  copy_id uuid PRIMARY KEY,
  scope_id uuid NOT NULL REFERENCES ouf_ingestion.api_cursor,
  started_run uuid NOT NULL REFERENCES ouf_ingestion.ing_run,
  publication_ref text NOT NULL,
  state text NOT NULL CHECK (state IN ('DOWNLOADING','COMPLETE','APPLIED','ABANDONED')),
  reason text,
  contract_sha256 text NOT NULL,
  approved_fields jsonb,
  mode text NOT NULL,
  start_cursor text,
  changed_since timestamptz,
  page_limit integer NOT NULL,
  snapshot_id text,
  snapshot_at text,
  next_cursor text,
  page_count integer NOT NULL DEFAULT 0,
  item_count bigint NOT NULL DEFAULT 0,
  stored_bytes bigint NOT NULL DEFAULT 0,
  reserved_bytes bigint NOT NULL,
  started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  purged_at timestamptz,
  CHECK (purged_at IS NULL OR state IN ('APPLIED','ABANDONED'))
);
CREATE UNIQUE INDEX api_copy_open ON ouf_ingestion.api_copy(scope_id) WHERE state IN ('DOWNLOADING','COMPLETE');
CREATE INDEX api_copy_kept ON ouf_ingestion.api_copy(changed_at) WHERE purged_at IS NULL;

CREATE TABLE ouf_ingestion.api_copy_page (
  copy_id uuid NOT NULL REFERENCES ouf_ingestion.api_copy,
  copy_page integer NOT NULL,
  from_cursor text,
  body bytea NOT NULL,
  -- For each item its id and the digests of what the source sent, taken before removing the fields not approved.
  proofs jsonb NOT NULL,
  rendered_schema text NOT NULL,
  fields_sha256 text NOT NULL,
  schema_fields jsonb,
  schema_geometry jsonb,
  PRIMARY KEY (copy_id, copy_page)
);
-- A source that repeats a position would never end.
CREATE UNIQUE INDEX api_copy_position ON ouf_ingestion.api_copy_page(copy_id, coalesce(from_cursor,''));

-- A page taken from a copy keeps no second body: it points to the page of the copy.
ALTER TABLE ouf_ingestion.api_page ADD COLUMN copy_id uuid;
ALTER TABLE ouf_ingestion.api_page ADD COLUMN copy_page integer;
CREATE INDEX api_page_copy ON ouf_ingestion.api_page(copy_id) WHERE copy_id IS NOT NULL;

-- D-080: the predecessor does not know where the body is. It waits, instead of rejecting the records.
CREATE FUNCTION ouf_ingestion.fence_legacy_copy_reader() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.writer_run IS NOT NULL AND NEW.generation<>OLD.generation
    AND current_setting('ouf_ingestion.copy_worker',true) IS DISTINCT FROM 'on'
    AND EXISTS(SELECT 1 FROM ouf_ingestion.api_page p WHERE p.scope_id=OLD.scope_id AND p.page_no>OLD.confirmed_page
      AND p.copy_id IS NOT NULL AND NOT p.cancelled AND p.next_index<p.item_count) THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER fence_legacy_copy_reader BEFORE UPDATE OF generation ON ouf_ingestion.api_cursor
FOR EACH ROW EXECUTE FUNCTION ouf_ingestion.fence_legacy_copy_reader();
