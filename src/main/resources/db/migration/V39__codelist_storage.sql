-- One content per Ente and digest. Every practice keeps its own references to what it was allowed to read.
-- Expand only: the previous version still reads and writes the view codelist_artifact, one row per source.
-- No content is rewritten or read again from its owner. Writers of the same Ente wait for this transaction.
alter table ouf_ingestion.codelist_artifact rename to codelist_content;

-- practice is the preflight name of its scope. Empty: rows of V38 or of the previous version, which name only the source.
create table ouf_ingestion.codelist_practice (
  tenant text not null, source_id text not null, practice text not null default '', scope jsonb,
  used_at timestamptz not null default clock_timestamp(),
  waiting_since timestamptz, waiting_bytes bigint, waiting_limit bigint,
  attempts bigint not null default 0, yielding boolean not null default false,
  primary key (tenant,source_id,practice),
  check ((practice='') = (scope is null)),
  check (waiting_since is not null or not yielding)
);
create table ouf_ingestion.codelist_reference (
  tenant text not null, source_id text not null, practice text not null default '', digest text not null,
  available boolean not null default false, installed_at timestamptz not null default clock_timestamp(),
  primary key (tenant,source_id,digest,practice)
);
insert into ouf_ingestion.codelist_practice(tenant,source_id,used_at)
  select tenant,source_id,max(installed_at) from ouf_ingestion.codelist_content group by tenant,source_id;
insert into ouf_ingestion.codelist_reference(tenant,source_id,digest,available,installed_at)
  select tenant,source_id,digest,available,installed_at from ouf_ingestion.codelist_content;

-- Of the copies of one digest keep a sound one. The digest is the SHA-256 of the stored bytes.
delete from ouf_ingestion.codelist_content c using (
  select tenant,source_id,digest,row_number() over(partition by tenant,digest
    order by digest='sha256:'||encode(sha256(content),'hex') desc,installed_at,source_id) as position
  from ouf_ingestion.codelist_content where (tenant,digest) in (
    select tenant,digest from ouf_ingestion.codelist_content group by tenant,digest having count(*)>1)
) copy where copy.position>1 and c.tenant=copy.tenant and c.source_id=copy.source_id and c.digest=copy.digest;
alter table ouf_ingestion.codelist_content drop column source_id, drop column available;
alter table ouf_ingestion.codelist_content add primary key (tenant,digest);

alter table ouf_ingestion.codelist_reference
  add foreign key (tenant,source_id,practice) references ouf_ingestion.codelist_practice on delete cascade,
  add foreign key (tenant,digest) references ouf_ingestion.codelist_content;
create index codelist_reference_content on ouf_ingestion.codelist_reference(tenant,digest);
create index codelist_reference_practice on ouf_ingestion.codelist_reference(tenant,source_id,practice);

create view ouf_ingestion.codelist_artifact as
  select r.tenant,r.source_id,r.digest,c.content,r.available,r.installed_at
  from (select tenant,source_id,digest,bool_and(available) as available,min(installed_at) as installed_at
        from ouf_ingestion.codelist_reference group by tenant,source_id,digest) r
  join ouf_ingestion.codelist_content c on c.tenant=r.tenant and c.digest=r.digest;

-- The previous version locks the Ente before both statements, as the current one does.
create function ouf_ingestion.write_codelist_artifact() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' then
    delete from ouf_ingestion.codelist_reference
      where tenant=old.tenant and source_id=old.source_id and digest=old.digest;
    delete from ouf_ingestion.codelist_content c where c.tenant=old.tenant and c.digest=old.digest
      and not exists(select 1 from ouf_ingestion.codelist_reference r where r.tenant=c.tenant and r.digest=c.digest);
    return old;
  end if;
  insert into ouf_ingestion.codelist_practice(tenant,source_id) values(new.tenant,new.source_id)
    on conflict(tenant,source_id,practice) do update set used_at=clock_timestamp();
  insert into ouf_ingestion.codelist_content as c(tenant,digest,content) values(new.tenant,new.digest,new.content)
    on conflict(tenant,digest) do update set content=excluded.content where c.content<>excluded.content;
  insert into ouf_ingestion.codelist_reference(tenant,source_id,digest,available)
    values(new.tenant,new.source_id,new.digest,coalesce(new.available,false));
  return new;
end
$$;
create trigger codelist_artifact_write instead of insert or delete on ouf_ingestion.codelist_artifact
  for each row execute function ouf_ingestion.write_codelist_artifact();

-- One incident per Ente while somebody waits for space, whatever the number of practices.
create view ouf_ingestion.codelist_storage_alert as
  select tenant,'ING_CODELIST_STORAGE_FULL'::text as reason,min(waiting_since) as started_at,max(used_at) as last_seen_at,
    count(*) as affected,max(attempts) as attempts,max(waiting_bytes) as requested_bytes,max(waiting_limit) as limit_bytes,
    (select coalesce(sum(octet_length(content)),0)::bigint from ouf_ingestion.codelist_content c where c.tenant=p.tenant) as used_bytes
  from ouf_ingestion.codelist_practice p where waiting_since is not null group by tenant;
