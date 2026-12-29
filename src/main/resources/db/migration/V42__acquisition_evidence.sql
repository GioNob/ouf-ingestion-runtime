CREATE INDEX acquisition_lineage_page ON ouf_ingestion.ing_lineage(run_id,lineage_id);
CREATE INDEX acquisition_handoff ON ouf_ingestion.handoff_outbox(run_id,lineage_id);
CREATE INDEX acquisition_copy ON ouf_ingestion.api_copy(started_run,started_at DESC,copy_id);
CREATE INDEX acquisition_unresolved ON ouf_ingestion.ing_quarantine(run_id)
  WHERE lifecycle_state NOT IN ('RESOLVED','DISMISSED','SUPERSEDED');
