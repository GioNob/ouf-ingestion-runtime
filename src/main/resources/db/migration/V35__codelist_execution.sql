-- Protected, content-addressed staging. The owner writes complete immutable objects only.
create table ouf_ingestion.codelist_artifact (
  tenant text not null, source_id text not null, digest text not null, content bytea not null,
  available boolean not null default false, installed_at timestamptz not null default clock_timestamp(),
  primary key (tenant,source_id,digest)
);
alter table ouf_ingestion.api_cursor add column codelist_v1 boolean not null default false;

create table ouf_ingestion.codelist_work (
  tenant text not null, source_id text not null, work_key text not null, kind text not null
    check (kind in ('FIRST_LOT','RECOVERY')),
  operation_id uuid not null, dependency text not null, request bytea not null,
  created_at timestamptz not null default clock_timestamp(), due timestamptz not null default clock_timestamp(),
  fence bigint not null default 0, lease_until timestamptz, session_no bigint not null default 1,
  started_at timestamptz, attempts bigint not null default 0, cumulative bigint not null default 0,
  state text not null default 'READY' check (state in ('READY','RUNNING','WAITING','EXHAUSTED','PROBING','DONE')),
  incident_open boolean not null default false, retry_after timestamptz, reason text,
  failed_dependency text, failed_operation text, probe_pin bytea, probes bigint not null default 0,
  checkpoint bytea, index_next integer not null default 0 check (index_next between 0 and 4096),
  index_bytes bigint not null default 0, pending_page bytea,
  mandate_until timestamptz, prepared bytea, result bytea, finished_at timestamptz,
  check (attempts between 0 and 128 and cumulative>=attempts and probes>=0),
  check ((state in ('RUNNING','PROBING'))=(lease_until is not null)),
  check ((state='DONE')=(finished_at is not null)),
  check (state not in ('EXHAUSTED','PROBING') or
    (incident_open and failed_dependency is not null and failed_operation is not null and probe_pin is not null)),
  primary key (tenant,source_id,work_key), unique(tenant,source_id,operation_id)
);
create index codelist_due on ouf_ingestion.codelist_work(kind,due,work_key) where finished_at is null;
-- Shared across occurrences, work kinds, sessions and replicas. Only the reserved fence may dispatch.
create table ouf_ingestion.codelist_probe (
  tenant text not null, source_id text not null, dependency text not null, operation text not null,
  work_key text not null, fence bigint not null, dispatched boolean not null,
  http_sent boolean not null default false, next_at timestamptz not null,
  primary key (tenant,source_id,dependency,operation)
);
create table ouf_ingestion.codelist_history (
  tenant text not null, source_id text not null, work_key text not null, session_no bigint not null,
  started_at timestamptz not null, ended_at timestamptz not null default clock_timestamp(),
  attempts bigint not null, cumulative bigint not null, probes bigint not null, outcome text not null,
  failed_dependency text, failed_operation text, probe_pin bytea, reason text,
  primary key(tenant,source_id,work_key,session_no),
  foreign key(tenant,source_id,work_key) references ouf_ingestion.codelist_work
);
create table ouf_ingestion.codelist_first_page (
  tenant text not null, source_id text not null, work_key text not null, ordinal bigint not null,
  evidence_ref text not null, expires_at timestamptz not null, digest text not null, content bytea not null,
  primary key(tenant,source_id,work_key,ordinal),
  foreign key(tenant,source_id,work_key) references ouf_ingestion.codelist_work
);
create view ouf_ingestion.codelist_pressure as
  select tenant,source_id,kind,dependency,failed_dependency,failed_operation,reason,count(*) as affected,min(created_at) as oldest,
    bool_or(incident_open) as incident_open
  from ouf_ingestion.codelist_work where finished_at is null
  group by tenant,source_id,kind,dependency,failed_dependency,failed_operation,reason;
