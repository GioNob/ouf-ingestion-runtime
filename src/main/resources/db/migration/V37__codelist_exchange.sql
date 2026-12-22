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

-- Reservation attempts survive preflight renewal. Keep V31 writers compatible.
alter table ouf_ingestion.periodic_reservation add column verification_started_at timestamptz;
create function ouf_ingestion.track_periodic_verification() returns trigger language plpgsql as $$
begin
  if new.verification_attempts=0 then
    new.verification_started_at=null;
  else
    new.verification_started_at=coalesce(old.verification_started_at,clock_timestamp());
    if new.verification_started_at<=clock_timestamp()-interval '24 hours'
        and old.verification_until is not null and new.verification_until is null
        and new.verification_retry_at is not null then
      new.verification_retry_at=greatest(new.verification_retry_at,clock_timestamp()+interval '15 minutes');
    end if;
  end if;
  return new;
end $$;
create trigger track_periodic_verification before update of verification_attempts,verification_retry_at
  on ouf_ingestion.periodic_reservation for each row execute function ouf_ingestion.track_periodic_verification();

-- One open signal per operation, derived from durable counters until progress or a verdict.
create view ouf_ingestion.periodic_retry_alert as
  select tenant_id,source_id,checksum,'VERIFICATION'::text as operation,
         verification_started_at as started_at,verification_attempts as attempts,verification_retry_at as retry_at
  from ouf_ingestion.periodic_reservation
  where not observed_disabled and conflict_hash is null and verification_block_code is null
    and (verification_attempts>=128 or verification_started_at<=current_timestamp-interval '24 hours')
  union all
  select tenant_id,source_id,publication_checksum,'SLOT',periodic_started_at,periodic_attempts,periodic_retry_at
  from ouf_ingestion.ing_schedule
  where periodic_owned and state<>'DISABLED' and periodic_block_code is null
    and (periodic_attempts>=128 or periodic_started_at<=current_timestamp-interval '24 hours');
