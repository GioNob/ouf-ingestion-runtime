-- The predecessor can discover a new ROW publication as MANAGED. Preserve the
-- publisher's bundle and mark the local snapshot so its worker stops before acquisition.
CREATE FUNCTION ouf_ingestion.mark_row_execution_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.snapshot_json := jsonb_set(NEW.snapshot_json, '{acquisitionMode}', '"MANAGED_ROW_V1"');
  RETURN NEW;
END;
$$;

CREATE TRIGGER mark_row_execution_snapshot BEFORE INSERT ON ouf_ingestion.runtime_configuration_snapshot
  FOR EACH ROW WHEN (
    NEW.snapshot_json->>'acquisitionMode' = 'MANAGED'
    AND NEW.snapshot_json#>'{configuration,publishedBundle,provenanceMappings}' <> '[]'::jsonb
  ) EXECUTE FUNCTION ouf_ingestion.mark_row_execution_snapshot();
