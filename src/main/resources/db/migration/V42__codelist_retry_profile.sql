-- Old rows are classified one at a time by the fenced reader. Never cast stored bytes here.
alter table ouf_ingestion.codelist_read add column retry_profile text;
