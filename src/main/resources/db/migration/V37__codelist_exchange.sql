-- V35 keeps its internal UUID. The full contractual FIRST_LOT digest is work_key.
alter table ouf_ingestion.codelist_work add column probe_operation text;
create table ouf_ingestion.codelist_snapshot (
  tenant text not null, source_id text not null, lot_ref text not null, pin bytea not null,
  primary key (tenant,source_id,lot_ref)
);
alter table ouf_ingestion.codelist_first_page add column successor_hash text;
create unique index codelist_cursor_once on ouf_ingestion.codelist_first_page
  (tenant,source_id,work_key,successor_hash) where successor_hash is not null;
create table ouf_ingestion.codelist_target (
  tenant text not null, source_id text not null, bundle_ref text not null, rule_hash text not null,
  generation text not null, publication bytea not null,
  primary key(tenant,source_id,bundle_ref,rule_hash)
);
create table ouf_ingestion.codelist_emission (
  preflight_name text not null, digest text not null, body jsonb not null, ack jsonb not null,
  checked_at timestamptz, primary key(preflight_name,digest)
);
create sequence ouf_ingestion.codelist_ready_epoch;

-- Read-only CHECK calls are driven by the authenticated caller. No bearer is retained.
create table ouf_ingestion.codelist_read (
  read_key text primary key, fence bigint not null default 0,
  started_at timestamptz, attempts bigint not null default 0, cumulative bigint not null default 0,
  due timestamptz not null default clock_timestamp(), incident_open boolean not null default false,
  refused integer
);
create table ouf_ingestion.codelist_read_history (
  read_key text references ouf_ingestion.codelist_read, fence bigint not null,
  started_at timestamptz not null, recovered_at timestamptz not null default clock_timestamp(),
  attempts bigint not null, cumulative bigint not null, primary key(read_key,fence)
);
