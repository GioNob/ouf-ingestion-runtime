-- Protected read-only continuation. No token, row, evidence or authority is stored here.
alter table ouf_ingestion.codelist_read
  add column retry_tenant text,
  add column retry_v2 bytea;
create index codelist_v2_due on ouf_ingestion.codelist_read(retry_tenant,due,read_key)
  where retry_v2 is not null and refused is null;
