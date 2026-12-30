package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import it.comune.trieste.ouf.authorization.ResourceContext;
import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Repository
public class VerticalCursorRepository {
  private final JdbcClient db;
  private final DurablePipelineRepository durable;
  private final QuarantineService quarantine;
  private final RunExecutionRepository runs;
  private final ObjectMapper json;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.schema-change-enabled:false}")
  private boolean schemaChangeEnabled;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.copy.enabled:false}")
  private boolean copyEnabled;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.copy.max-bytes:2147483648}")
  private long copyMaxBytes=2147483648L;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.copy.reserve-bytes:67108864}")
  private long copyReserveBytes=67108864;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.copy.retention:P7D}")
  private Duration copyRetention=Duration.ofDays(7);
  private final VerticalCopy copies;
  public VerticalCursorRepository(JdbcClient db,DurablePipelineRepository durable,QuarantineService quarantine,ObjectMapper json,RunExecutionRepository runs){
    this.runs=runs;this.db=db;this.durable=durable;this.quarantine=quarantine;this.json=json;
    copies=new VerticalCopy(db,json);
  }
  record Lease(UUID scope,String tenant,long generation,RunExecutionRepository.Claim claim){
    boolean current(long cursorGeneration,long partitionGeneration,String worker,boolean cursorLive,boolean partitionLive){
      return cursorLive && partitionLive && generation==cursorGeneration
          && claim.generation()==partitionGeneration && claim.worker().equals(worker);
    }
  }
  record State(long confirmed,long last,String cursor,String tail,String epoch,String binding,String block,UUID notice,boolean resumeOverride){}
  record SchemaSuspension(String mode,String cursor,int limit,java.time.Instant changedSince){}
  private record ReplayPosition(String next,String expiresAt,boolean coversSuspension){}
  private record SuspendedPosition(String mode,String cursor){}
  private record OriginalPage(String next,byte[] body,String expiresAt){}
  record Page(long number,UUID run,String publication,int index,int size,boolean more,byte[] body,String version,String fields,VerticalSourceAdapter.Schema schema,String mode,
      VerticalSourceAdapter.Copied copied){
    /** The records can be read again here, exactly as this publication approves them. */
    boolean usable(ExecutionBundle b,VerticalSourceAdapter.Profile p){
      return body!=null && p.version().equals(version) && p.fields().equals(fields)
          && (copied==null || Objects.equals(copied.fields(),VerticalSourceAdapter.approvedFields(b)));
    }
  }
  record Snapshot(long generation,String epoch,String publication,String state,long applied,String id,String at,
                  String cursor,String resume,boolean recovery){}
  record Pending(String wire,UUID run,long sequence,String receipt,boolean supersededPublication,int attempts,
                 RuntimePorts.UdpOutcomePort.ConflictEvidence conflict){}
  enum MissingDelivery { DEFERRED, READER_PAUSED, OWNER_PAUSED }
  private record Original(String handoff,String digest,boolean rev4,byte[] firstPage,int firstIndex){}
  record Admission(VerticalCursorRepository repository,Lease lease,Page page,int index,
      VerticalSourceAdapter.Event event,JsonNode item,Duration retention){}

  private static IllegalStateException lost(){return new IllegalStateException("ING_PARTITION_LEASE_LOST");}
  @Transactional public Optional<Lease> acquire(RunExecutionRepository.Claim claim,ExecutionBundle b,VerticalSourceAdapter.Profile p){
    RunRecoveryBudget.requireCurrent(db,claim);
    db.sql("select set_config('ouf_ingestion.delta_rev4_worker','on',true)").query(String.class).single();
    db.sql("select set_config('ouf_ingestion.copy_worker','on',true)").query(String.class).single();
    // The governed source deadline can exceed the ordinary two-minute worker slice.
    db.sql("""
      update ouf_ingestion.ing_partition set lease_until=greatest(lease_until,clock_timestamp()+:d*interval '1 second')
      where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>clock_timestamp()
      """).param("d",p.timeout().toSeconds()*3+60).param("r",claim.runId()).param("p",claim.partitionKey())
        .param("w",claim.worker()).param("g",claim.generation()).update();
    String tenant=db.sql("""
      select r.tenant_id from ouf_ingestion.ing_run r join ouf_ingestion.ing_schedule s on s.schedule_id=r.schedule_id
      where r.run_id=:r and r.tenant_id=s.tenant_id and r.publication_id=s.publication_id and s.publication_enabled
        and s.discovery_verified_at+interval '5 minutes'>clock_timestamp() for share of r,s
      """).param("r",claim.runId()).query(String.class).optional().orElseThrow(()->new IllegalStateException("ING_ACTIVE_PUBLICATION_CHANGED"));
    db.sql("""
      insert into ouf_ingestion.api_cursor(scope_id,tenant_id,source_id,collection,epoch,binding_ref)
      values(:id,:t,:s,:c,:e,:b) on conflict(tenant_id,source_id,collection) do nothing
      """).param("id",UUID.randomUUID()).param("t",tenant).param("s",b.sourceId()).param("c",p.collection())
        .param("e",p.epoch()).param("b",b.bindingRef()).update();
    return db.sql("""
      update ouf_ingestion.api_cursor set generation=generation+1,writer_run=:r,lease_until=
        (select lease_until from ouf_ingestion.ing_partition where run_id=:r and partition_key=:pk),
        block_code=case when block_code is null and exists(select 1 from ouf_ingestion.api_schema_notice n
          where n.notice_id=api_cursor.notice_id and n.suspended_mode is not null and jsonb_exists(n.payload,'reason')
            and n.payload->>'resumePublicationRef' is distinct from :publication) then 'SCHEMA_CHANGED' else block_code end
      where tenant_id=:t and source_id=:s and collection=:c
        and (recovery_session is null or exists(select 1 from ouf_ingestion.run_recovery_session g
          where g.session_id=api_cursor.recovery_session and g.run_id=:r and g.state='ACTIVE' and g.deadline_at>clock_timestamp()))
        and not exists(select 1 from ouf_ingestion.api_page p where p.scope_id=api_cursor.scope_id and not p.cancelled and p.quarantine_id is not null
          and p.page_no=api_cursor.last_page and p.item_run<>:r and api_cursor.block_code is null)
        and (writer_run is null or lease_until<=clock_timestamp())
      returning scope_id,generation
      """).param("r",claim.runId()).param("pk",claim.partitionKey()).param("t",tenant).param("s",b.sourceId()).param("c",p.collection())
        .param("publication",CanonicalRecordPipeline.bundleRef(b))
        .query((rs,n)->new Lease(rs.getObject(1,UUID.class),tenant,rs.getLong(2),claim)).optional();
  }
  private void fence(Lease l){
    var claim=l.claim;
    boolean valid=db.sql("""
      select 1 from ouf_ingestion.api_cursor c join ouf_ingestion.ing_run r on r.run_id=c.writer_run
      join ouf_ingestion.ing_partition p using(run_id) join ouf_ingestion.ing_schedule s on s.schedule_id=r.schedule_id
      where c.scope_id=:s and c.generation=:g and c.lease_until>clock_timestamp()
        and r.run_id=:r and r.state='RUNNING' and p.partition_key=:pk and p.state='RUNNING'
        and p.lease_generation=:pg and p.lease_owner=:w and p.lease_until>clock_timestamp()
        and r.publication_id=s.publication_id and r.tenant_id=s.tenant_id and s.publication_enabled
        and s.discovery_verified_at+interval '5 minutes'>clock_timestamp()
      for update of c for share of r,s,p
      """).param("s",l.scope).param("g",l.generation).param("r",claim.runId()).param("pk",claim.partitionKey())
        .param("pg",claim.generation()).param("w",claim.worker()).query(Integer.class).optional().isPresent();
    if(!valid)throw lost();
    RunRecoveryBudget.requireCurrent(db,claim);
  }
  public State state(Lease l){
    return db.sql("""
      select confirmed_page,last_page,confirmed_cursor,case when c.bootstrap_pending then null when c.resume_override then c.confirmed_cursor else nullif(p.next_cursor,'') end,c.epoch,c.binding_ref,block_code,notice_id,c.resume_override
      from ouf_ingestion.api_cursor c left join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page
      where c.scope_id=:s
      """).param("s",l.scope).query((rs,n)->new State(rs.getLong(1),rs.getLong(2),rs.getString(3),rs.getString(4),
        rs.getString(5),rs.getString(6),rs.getString(7),rs.getObject(8,UUID.class),rs.getBoolean(9))).single();
  }
  boolean schemaChangeEnabled(){return schemaChangeEnabled;}
  Optional<SchemaSuspension> schemaSuspension(Lease l){
    return db.sql("""
      select n.suspended_mode,n.suspended_cursor,n.suspended_limit,n.frozen_changed_since
      from ouf_ingestion.api_cursor c join ouf_ingestion.api_schema_notice n using(notice_id)
      where c.scope_id=:s and n.suspended_mode is not null
      """).param("s",l.scope).query((rs,n)->{
        var since=rs.getObject(4,java.time.OffsetDateTime.class);
        return new SchemaSuspension(rs.getString(1),rs.getString(2),rs.getInt(3),since==null?null:since.toInstant());
      }).optional();
  }
  public Optional<Page> tail(Lease l,long page){
    return db.sql("""
      select p.page_no,p.run_id,p.publication_ref,p.next_index,p.item_count,p.has_more,
        case when p.copy_id is null then p.page_body else k.body end,p.rendered_schema,p.fields_sha256,
        p.schema_fields::text,p.schema_geometry::text,p.position_mode,p.copy_id,p.copy_page,x.approved_fields::text,k.proofs::text,x.page_limit
      from ouf_ingestion.api_page p left join ouf_ingestion.api_copy x on x.copy_id=p.copy_id
      left join ouf_ingestion.api_copy_page k on k.copy_id=p.copy_id and k.copy_page=p.copy_page
      where p.scope_id=:s and p.page_no=:n
      """).param("s",l.scope).param("n",page).query((rs,n)->new Page(rs.getLong(1),rs.getObject(2,UUID.class),
        rs.getString(3),rs.getInt(4),rs.getInt(5),rs.getBoolean(6),rs.getBytes(7),rs.getString(8),rs.getString(9),
        new VerticalSourceAdapter.Schema(decodeSchema(rs.getString(10)),decodeSchema(rs.getString(11))),rs.getString(12),
        rs.getObject(13)==null?null:VerticalCopy.copied(rs.getObject(13,UUID.class),rs.getInt(14),rs.getString(15),rs.getString(16),rs.getInt(17)))).optional();
  }
  private JsonNode decodeSchema(String raw){
    try{return raw==null?null:json.readTree(raw);}
    catch(java.io.IOException invalid){throw VerticalSourceAdapter.badPage();}
  }
  @Transactional public void release(Lease l){
    db.sql("update ouf_ingestion.api_cursor set writer_run=null,lease_until=null where scope_id=:s and generation=:g")
      .param("s",l.scope).param("g",l.generation).update();
  }
  @Transactional public void block(Lease l,String reason){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_cursor set block_code=:c,incident_id=coalesce(notice_id,incident_id,:id),
        decision_version=decision_version+case when block_code is distinct from :c then 1 else 0 end
      where scope_id=:s
      """)
      .param("c",reason).param("s",l.scope).param("id",UUID.randomUUID()).update();
    if(Set.of("POSITION_LOST","SOURCE_EPOCH_CHANGED").contains(reason)){
      // §8: an open schema notice stays open and now reports the lost position.
      db.sql("""
        update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('state','UPDATE',
          'positionState',case when n.suspended_mode is not null and :c='SOURCE_EPOCH_CHANGED' then 'EPOCH_CHANGED' else cast(:c as text) end,
          'gapFromCheckpointRef',n.payload->>'frozenCheckpointRef',
          'observedAt',clock_timestamp()),version=n.version+1,target_page=null,target_generation=null
        from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id
        """).param("c",reason).param("s",l.scope).update();
      if(schemaSuspension(l).isPresent()){
        snapshot(l).filter(s->"READING".equals(s.state)).ifPresent(s->cancelSnapshot(l));
        cancelUnconfirmedDelta(l);
      }
    }
    issue(l,reason);
  }
  @Transactional public void blockEpoch(Lease l,String observedEpoch){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_cursor set blocked_epoch=:e,decision_version=decision_version+
        case when blocked_epoch is distinct from :e then 1 else 0 end where scope_id=:s
      """)
      .param("s",l.scope).param("e",observedEpoch).update();
    block(l,"SOURCE_EPOCH_CHANGED");
  }
  /** §14: UDP answered 404 for a delivered handoff. The same envelope goes out again within the delivery budget. */
  @Transactional public void redeliver(Lease l,String handoff){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_delivery d set receipt_ref=null,retry_at=clock_timestamp(),
        owner_run=case when owner.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS') then :r else owner.run_id end
      from ouf_ingestion.api_event e,ouf_ingestion.ing_run owner where d.owner_run=owner.run_id and e.handoff_id=d.handoff_id and e.scope_id=:s and d.handoff_id=:h
        and d.receipt_ref is not null and d.stop_code is null and e.outcome is null and e.rev4_outcome is null and e.terminal_decision_ref is null and e.udp_failure_code is null
      """).param("s",l.scope).param("h",handoff).param("r",l.claim.runId()).update();
  }
  /** One durable issue per periodic run. A delayed replica cannot reopen a newer resolution. */
  public void periodicIssue(JsonNode scope,JsonNode event){
    String key=LotJson.str(event,"key");
    UUID run=UUID.fromString(key.substring("periodic:".length()));
    LotJson.require(key.equals("periodic:"+run));
    UUID id=UUID.nameUUIDFromBytes(LotJson.canonical(LotJson.arr().add("lot-retry").add(scope).add(key)));
    int written=db.sql("""
        insert into ouf_ingestion.runtime_issue as issue
          (issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id,status,
           created_at,resolved_at,lock_version)
        select :id,r.run_id,r.source_id,:type,'ERROR','ING_PERIODIC_RETRY_EXHAUSTED',:ref,r.correlation_id,:state,
          to_timestamp(:opened),case when :state='RESOLVED' then to_timestamp(:ended) end,:version
        from ouf_ingestion.ing_run r join ouf_ingestion.periodic_slot p on p.run_id=r.run_id
        where r.run_id=:run and r.source_id=:source and r.tenant_id=:tenant and p.lot_id=:lot
        on conflict(issue_id) do update set status=excluded.status,resolved_at=excluded.resolved_at,
          lock_version=excluded.lock_version
        where issue.lock_version<excluded.lock_version and issue.status<>'DISMISSED'
        """).param("id",id).param("run",run).param("lot",PeriodicAssent.id(event,"lotId"))
        .param("source",LotJson.str(scope,"sourceId")).param("tenant",LotJson.str(scope,"tenant"))
        .param("type",LotJson.str(scope,"typeCode")).param("ref",key).param("state",LotJson.str(event,"state"))
        .param("opened",event.required("opened").longValue()).param("ended",event.path("ended").asLong())
        .param("version",event.required("version").longValue()).update();
    if(written==0)LotJson.require(db.sql("""
        select exists(select 1 from ouf_ingestion.runtime_issue where issue_id=:id and run_id=:run
          and (lock_version>=:version or status='DISMISSED'))
        """).param("id",id).param("run",run).param("version",event.required("version").longValue()).query(Boolean.class).single());
  }
  /** One durable issue for each outage of a CSV publication. It has no run: the lot is in the journal. */
  public void csvIssue(JsonNode scope,JsonNode event){
    String key=LotJson.str(event,"key");
    long opened=event.required("opened").longValue(),version=event.required("version").longValue();
    LotJson.require(key.equals("csv:"+LotJson.h(scope).substring(7)));
    UUID id=UUID.nameUUIDFromBytes(LotJson.canonical(LotJson.arr().add("csv-retry").add(scope).add(opened)));
    int written=db.sql("""
        insert into ouf_ingestion.runtime_issue as issue
          (issue_id,tenant_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id,status,
           created_at,resolved_at,lock_version)
        values(:id,:tenant,:source,:type,'ERROR','ING_CSV_RETRY_EXHAUSTED',:ref,:key,:state,
          to_timestamp(:opened),case when :state='RESOLVED' then to_timestamp(:ended) end,:version)
        on conflict(issue_id) do update set status=excluded.status,resolved_at=excluded.resolved_at,
          lock_version=excluded.lock_version
        where issue.lock_version<excluded.lock_version and issue.status<>'DISMISSED'
        """).param("id",id).param("tenant",LotJson.str(scope,"tenant")).param("source",LotJson.str(scope,"sourceId"))
        .param("type",LotJson.str(scope,"typeCode")).param("ref",key+":"+opened).param("key",key)
        .param("state",LotJson.str(event,"state")).param("opened",opened).param("ended",event.path("ended").asLong())
        .param("version",version).update();
    if(written==0)LotJson.require(db.sql("""
        select exists(select 1 from ouf_ingestion.runtime_issue where issue_id=:id
          and (lock_version>=:version or status='DISMISSED'))
        """).param("id",id).param("version",version).query(Boolean.class).single());
  }
  private void issue(Lease l,String code){
    db.sql("""
      insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
      select c.incident_id,r.run_id,r.source_id,'COLLECTION','ERROR',:code,:e,r.correlation_id from ouf_ingestion.api_cursor c
      join ouf_ingestion.ing_run r on r.run_id=:r where c.scope_id=:s
      on conflict(issue_id) do update set issue_code=excluded.issue_code,lock_version=runtime_issue.lock_version+1
      where runtime_issue.issue_code<>excluded.issue_code
      """).param("s",l.scope).param("r",l.claim.runId()).param("code","ING_"+code).param("e","api-position:"+l.scope).update();
  }
  private void pauseRead(Lease l){
    issue(l,"API_RETRY_EXHAUSTED");
    runs.pause(l.claim,"ING_RETRY_EXHAUSTED");
  }
  @Transactional public boolean beginRead(Lease l){return beginRead(l,false);}
  @Transactional public boolean beginRead(Lease l,boolean controlled){
    fence(l);
    if(controlled){
      return db.sql("""
        update ouf_ingestion.api_cursor set codelist_v1=true,retry_attempts=retry_attempts+1,
          retry_at=case when retry_attempts>=retry_limit or retry_started_at+retry_seconds*interval '1 second'<=clock_timestamp()
            then clock_timestamp()+interval '900 seconds' end,
          retry_started_at=coalesce(retry_started_at,clock_timestamp())
        where scope_id=:s and (retry_at is null or retry_at<=clock_timestamp())
        """)
          .param("s",l.scope).update()==1;
    }
    int changed=db.sql("""
      update ouf_ingestion.api_cursor set retry_attempts=retry_attempts+1,retry_started_at=coalesce(retry_started_at,clock_timestamp())
      where scope_id=:s and (retry_at is null or retry_at<=clock_timestamp()) and retry_attempts<retry_limit
        and (retry_started_at is null or retry_started_at+retry_seconds*interval '1 second'>clock_timestamp())
      """).param("s",l.scope).update();
    if(changed==0 && db.sql("""
      update ouf_ingestion.api_cursor set block_code='RETRY_EXHAUSTED',exhausted_run=:r,incident_id=coalesce(incident_id,:i)
      where scope_id=:s and (retry_attempts>=retry_limit or retry_started_at+retry_seconds*interval '1 second'<=clock_timestamp())
      """).param("r",l.claim.runId()).param("i",UUID.randomUUID()).param("s",l.scope).update()==1)pauseRead(l);
    return changed==1;
  }
  @Transactional public boolean transientFailure(Lease l,String code,Duration wait){
    fence(l);
    int attempts=db.sql("select retry_attempts from ouf_ingestion.api_cursor where scope_id=:s").param("s",l.scope).query(Integer.class).single();
    if(db.sql("select codelist_v1 from ouf_ingestion.api_cursor where scope_id=:s").param("s",l.scope).query(Boolean.class).single()){
      boolean spent=db.sql("""
        select retry_attempts>=retry_limit or retry_started_at+retry_seconds*interval '1 second'<=clock_timestamp()
        from ouf_ingestion.api_cursor where scope_id=:s
        """).param("s",l.scope).query(Boolean.class).single();
      long backoff=Math.max(spent?CodelistExchange.PROBE_SECONDS:LotRetry.delay(attempts,null),wait==null?0:RetryPolicy.seconds(wait));
      db.sql("""
        update ouf_ingestion.api_cursor set retry_run=:r,retry_at=clock_timestamp()+:d*interval '1 second',
          incident_id=coalesce(incident_id,:i) where scope_id=:s
        """).param("r",l.claim.runId()).param("d",backoff).param("i",UUID.randomUUID()).param("s",l.scope).update();
      issue(l,spent?"API_RETRY_EXHAUSTED":code.replaceFirst("^ING_",""));
      return true;
    }
    long delay=RetryPolicy.delay(attempts,0,wait);
    db.sql("""
      update ouf_ingestion.api_cursor set retry_run=:r,retry_at=clock_timestamp()+:d*interval '1 second',incident_id=coalesce(incident_id,:i),
      block_code=case when retry_attempts>=retry_limit or :d>=extract(epoch from retry_started_at+retry_seconds*interval '1 second'-clock_timestamp())
        or exists(select 1 from ouf_ingestion.run_recovery_session g where g.session_id=recovery_session and %s)
      then 'RETRY_EXHAUSTED' else block_code end
      where scope_id=:s
      """.formatted(RunRecoveryBudget.UNPROVEN_PROBE)).param("d",delay).param("r",l.claim.runId()).param("i",UUID.randomUUID()).param("s",l.scope).update();
    if("RETRY_EXHAUSTED".equals(state(l).block())){
      db.sql("update ouf_ingestion.api_cursor set exhausted_run=:r where scope_id=:s").param("s",l.scope).param("r",l.claim.runId()).update();
      pauseRead(l);
      return false;
    }
    issue(l,code.replaceFirst("^ING_",""));
    return true;
  }
  @Transactional public boolean withinReadBudget(Lease l){
    fence(l);
    return !expireRead(l);
  }
  private boolean expireRead(Lease l){
    int changed=db.sql("""
      update ouf_ingestion.api_cursor set block_code='RETRY_EXHAUSTED',exhausted_run=:r,incident_id=coalesce(incident_id,:i)
      where scope_id=:s and not codelist_v1 and retry_started_at+retry_seconds*interval '1 second'<=clock_timestamp()
      """).param("s",l.scope).param("r",l.claim.runId()).param("i",UUID.randomUUID()).update();
    if(changed==1)pauseRead(l);
    return changed==1;
  }
  private boolean readSucceeded(Lease l){
    if(expireRead(l))return false;
    db.sql("""
      update ouf_ingestion.runtime_issue i set status='RESOLVED',resolved_at=clock_timestamp(),
        resolution_reason='SOURCE_READ_RECOVERED',lock_version=lock_version+1 from ouf_ingestion.api_cursor c
      where c.scope_id=:s and i.issue_id=c.incident_id and i.issue_id is distinct from c.notice_id and i.status='OPEN'
      """).param("s",l.scope).update();
    int changed=db.sql("""
      update ouf_ingestion.api_cursor set codelist_v1=false,retry_attempts=0,retry_started_at=null,retry_at=null,retry_run=null,incident_id=null,
        exhausted_run=null,recovery_session=null,retry_limit=128,retry_seconds=86400
      where scope_id=:s and retry_started_at is not null
      """).param("s",l.scope).update();
    if(changed!=1)throw new IllegalStateException("ING_RECOVERY_BUDGET_EXHAUSTED");
    return true;
  }
  @Transactional public boolean completeRead(Lease l){fence(l);return readSucceeded(l);}
  @Transactional public boolean completeOutcomeRead(Lease l){
    fence(l);
    if(expireRead(l))return false;
    db.sql("""
      update ouf_ingestion.api_cursor set retry_attempts=0,retry_started_at=null,retry_at=null,retry_run=null
      where scope_id=:s
      """).param("s",l.scope).update();
    return true;
  }
  boolean timeZero(Lease l){
    return db.sql("select exists(select 1 from ouf_ingestion.api_time_zero where run_id=:r and completed_at is null)")
      .param("r",l.claim.runId()).query(Boolean.class).single();
  }
  boolean governedInitialization(Lease l){
    return db.sql("""
      select exists(select 1 from ouf_ingestion.api_time_zero z join ouf_ingestion.api_cursor c
        on c.tenant_id=z.tenant_id and c.source_id=z.source_id and c.collection=z.collection
        where c.scope_id=:s and (z.run_id=:r or z.completed_at is not null))
      """).param("s",l.scope).param("r",l.claim.runId()).query(Boolean.class).single();
  }
  @Transactional public boolean finishTimeZero(Lease l){
    fence(l);
    int confirmed=db.sql("""
      update ouf_ingestion.api_time_zero z set checkpoint_ref='api-position:'||c.scope_id||'/'||c.confirmed_page
      from ouf_ingestion.api_cursor c join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page
      where c.scope_id=:scope and c.block_code is null and c.notice_id is null and c.confirmed_page=c.last_page
        and p.confirmed_at is not null and not p.has_more and p.run_id=z.run_id and p.publication_ref=z.publication_ref
        and z.run_id=:run and z.completed_at is null
      """).param("scope",l.scope).param("run",l.claim.runId()).update();
    if(confirmed==0)return false;
    runs.inputExhausted(l.claim);
    runs.completeDrained();
    return true;
  }
  @Transactional public boolean savePage(Lease l,String from,VerticalSourceAdapter.Page page,String publication,int limit){
    return savePage(l,from,page,publication,limit,"CURSOR");
  }
  @Transactional public boolean savePage(Lease l,String from,VerticalSourceAdapter.Page page,String publication,int limit,String mode){
    fence(l);
    var body=page.body();
    String next=pageCursor(body,mode,from,page.copied()==null?limit:page.copied().limit());
    if(body.hasNonNull("positionExpiresAt")){
      try{java.time.OffsetDateTime.parse(VerticalSourceAdapter.required(body,"positionExpiresAt"));}
      catch(java.time.DateTimeException invalid){throw VerticalSourceAdapter.badPage();}
    }
    var s=state(l);
    if(s.block!=null || !Objects.equals(from,s.tail))throw lost();
    var replay=resumePosition(l,from,next,page,mode);
    if(replay.isEmpty()){
      block(l,"POSITION_LOST");
      return false;
    }
    if(!readSucceeded(l))return false;
    if(!"CURSOR".equals(mode))requireRev4(l);
    var position=replay.get();
    insertPage(l,s.last+1,from,position.next,page,publication,mode,null,position.expiresAt);
    if(page.copied()!=null && !body.path("hasMore").booleanValue())copies.applied(l.scope);
    if(position.coversSuspension)db.sql("""
      update ouf_ingestion.api_schema_notice n set target_page=:page
      from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id and n.target_page is null
        and n.suspended_mode=:mode and n.frozen_epoch=c.epoch and jsonb_exists(n.payload,'reason')
      """).param("s",l.scope).param("page",s.last+1).param("mode",mode).update();
    db.sql("update ouf_ingestion.api_cursor set resume_override=false,bootstrap_pending=false where scope_id=:s").param("s",l.scope).update();
    advance(l);
    return true;
  }
  private Optional<ReplayPosition> resumePosition(Lease l,String from,String next,VerticalSourceAdapter.Page page,String mode){
    String expires=page.body().path("positionExpiresAt").textValue();
    var target=db.sql("""
      select n.suspended_mode,n.suspended_cursor from ouf_ingestion.api_cursor c
      join ouf_ingestion.api_schema_notice n using(notice_id)
      where c.scope_id=:s and n.suspended_mode is not null and n.target_page is null
        and jsonb_exists(n.payload,'reason')
      """).param("s",l.scope).query((rs,n)->new SuspendedPosition(rs.getString(1),rs.getString(2))).optional();
    if(target.isEmpty())return Optional.of(new ReplayPosition(next,expires,false));
    var suspension=target.get();
    String suspended=suspension.cursor;
    if(!mode.equals(suspension.mode))return Optional.empty();
    if(Objects.equals(from,suspended))return Optional.of(new ReplayPosition(next,expires,true));
    var previous=db.sql("""
      select nullif(p.next_cursor,'') as next,case when p.copy_id is null then p.page_body else k.body end,p.position_expires_at::text expiry
      from ouf_ingestion.api_cursor c join ouf_ingestion.api_schema_notice n using(notice_id)
      join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.cancelled and p.page_no>n.frozen_page and p.page_no<n.resume_page
      left join ouf_ingestion.api_copy_page k on k.copy_id=p.copy_id and k.copy_page=p.copy_page
      where c.scope_id=:s and p.position_mode=:mode and p.from_cursor is not distinct from cast(:cursor as text)
      order by p.page_no limit 1
      """).param("s",l.scope).param("mode",mode).param("cursor",from)
      .query((rs,n)->new OriginalPage(rs.getString(1),rs.getBytes(2),rs.getString(3))).optional();
    if(previous.isEmpty() || previous.get().body==null)return Optional.empty();
    var original=previous.get();
    String originalNext=original.next;
    if(Objects.equals(next,originalNext) && next!=null)return Optional.of(new ReplayPosition(next,expires,false));
    var before=decodeSchema(new String(original.body,java.nio.charset.StandardCharsets.UTF_8)).path("items");
    var after=page.body().path("items");
    if(originalNext==null || after.size()<before.size() || !samePositions(before,after))return Optional.empty();
    if(after.size()>before.size())return Objects.equals(originalNext,suspended)
      ?Optional.of(new ReplayPosition(next,expires,true)):Optional.empty();
    if(!page.body().path("hasMore").booleanValue())return Optional.empty();
    // Opaque tokens can change on a fresh tokenless read. The matching prefix proves the old continuation.
    return Optional.of(new ReplayPosition(originalNext,original.expiresAt,false));
  }
  private static boolean samePositions(JsonNode before,JsonNode after){
    for(int i=0;i<before.size();i++){
      for(String key:List.of("id","revision","changedAt","op"))
        if(!before.get(i).path(key).equals(after.get(i).path(key)))return false;
    }
    return true;
  }
  private static String pageCursor(JsonNode body,String mode,String from,int limit){
    if(!body.path("hasMore").isBoolean() || !body.path("items").isArray() || body.get("items").size()>limit || !body.has("next"))
      throw VerticalSourceAdapter.badPage();
    boolean more=body.path("hasMore").booleanValue();
    String next=body.get("next").isNull()?null:VerticalSourceAdapter.required(body,"next");
    if("CURSOR".equals(mode)){
      if(next==null || next.equals(from) && (more || !body.get("items").isEmpty()))throw VerticalSourceAdapter.badPage();
    }else if(more!=(next!=null) || more && next.equals(from))throw VerticalSourceAdapter.badPage();
    return next;
  }
  private void insertPage(Lease l,long number,String from,String next,VerticalSourceAdapter.Page page,String publication,String mode,Long generation){
    insertPage(l,number,from,next,page,publication,mode,generation,page.body().path("positionExpiresAt").textValue());
  }
  private void insertPage(Lease l,long number,String from,String next,VerticalSourceAdapter.Page page,String publication,String mode,
      Long generation,String expiresAt){
    var body=page.body();
    db.sql("""
      insert into ouf_ingestion.api_page(scope_id,page_no,run_id,publication_ref,from_cursor,next_cursor,has_more,item_count,page_body,
        position_expires_at,rendered_schema,fields_sha256,schema_fields,schema_geometry,position_mode,snapshot_generation,copy_id,copy_page)
      values(:s,:n,:r,:pub,:f,:next,:m,:i,:body,cast(:expires as timestamptz),:version,:fields,cast(:schema as jsonb),
        cast(:geometry as jsonb),:mode,:g,:copy,:copyPage)
      """).param("copy",page.copied()==null?null:page.copied().copy()).param("copyPage",page.copied()==null?null:page.copied().number())
      .param("s",l.scope).param("n",number).param("r",l.claim.runId()).param("pub",publication).param("f",from)
        .param("mode",mode).param("g",generation)
        .param("version",page.version()).param("fields",page.fields())
        .param("next",next==null?"":next).param("m",body.get("hasMore").booleanValue()).param("i",body.get("items").size())
        .param("schema",encode(page.schema()==null?null:page.schema().fields()))
        .param("geometry",encode(page.schema()==null?null:page.schema().geometry()))
        // The copy keeps the only body.
        .param("body",page.copied()==null?bytes(body):new byte[0]).param("expires",expiresAt).update();
    db.sql("update ouf_ingestion.api_cursor set last_page=last_page+1 where scope_id=:s").param("s",l.scope).update();
  }
  // R2 and R4 span publications when the rendering is the same.
  @Transactional public boolean previouslySeen(Admission a){
    fence(a.lease);
    var e=a.event;
    var existing=db.sql("""
      select e.handoff_id,case when e.delta_rev4 or p.copy_id is not null then e.first_envelope #>> '{apiObservation,itemSha256}'
        else e.item_sha256 end,e.delta_rev4,case when p.copy_id is null then p.page_body end,o.item_index
      from ouf_ingestion.api_event e
      join ouf_ingestion.api_delivery d using(handoff_id)
      left join ouf_ingestion.api_occurrence o on o.original_handoff=e.handoff_id
        and o.page_no=d.sequence_no/1024 and o.item_index=d.sequence_no%1024
      left join ouf_ingestion.api_page p on p.scope_id=o.scope_id and p.page_no=o.page_no
      where e.scope_id=:s and e.source_object_id=:id and e.observation_epoch=:epoch and e.observation_kind=:kind
        and (e.revision=:r or e.observation_kind='ABSENCE') and e.rendered_schema=:v
        and e.observation_generation is not distinct from cast(:g as bigint)
      order by d.sequence_no limit 1
      """).param("s",a.lease.scope).param("id",e.id()).param("r",e.revision())
        .param("v",e.version()).param("epoch",e.epoch()).param("kind",e.kind()).param("g",e.generation())
        .query((rs,n)->new Original(rs.getString(1),rs.getString(2),rs.getBoolean(3),rs.getBytes(4),rs.getInt(5))).optional();
    if(existing.isEmpty()){
      var replay=replayedSchemaPrefix(a);
      if(replay.isEmpty())return false;
      occurrence(a,replay.get());
      advance(a.lease);
      return true;
    }
    var original=existing.get();
    String firstDigest=original.digest;
    if(!original.rev4 && original.firstPage!=null){
      var first=decodeSchema(new String(original.firstPage,java.nio.charset.StandardCharsets.UTF_8))
          .path("items").path(original.firstIndex);
      firstDigest=VerticalSourceAdapter.itemDigest(first);
    }
    if(!e.digest().equals(firstDigest)){
      rejectConflict(a,original.handoff);
      return true;
    }
    occurrence(a,original.handoff);
    advance(a.lease);
    return true;
  }
  private Optional<String> replayedSchemaPrefix(Admission a){
    var e=a.event;
    return db.sql("""
      select o.original_handoff from ouf_ingestion.api_cursor c
      join ouf_ingestion.api_schema_notice n using(notice_id)
      join ouf_ingestion.api_page replay on replay.scope_id=c.scope_id and replay.page_no=:page
      join ouf_ingestion.api_page original on original.scope_id=c.scope_id and original.cancelled
        and original.position_mode=replay.position_mode and original.from_cursor is not distinct from replay.from_cursor
        and original.page_no>n.frozen_page and original.page_no<n.resume_page
      join ouf_ingestion.api_occurrence o on o.scope_id=original.scope_id and o.page_no=original.page_no and o.item_index=:index
      join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
      where c.scope_id=:scope and n.suspended_mode=replay.position_mode and (n.target_page is null or replay.page_no<=n.target_page)
        and not o.rejected and e.observation_epoch=:epoch and e.observation_kind='EVENT'
        and e.source_object_id=:object and e.revision=:revision and e.rendered_schema<>:version
        and cast(e.first_envelope #>> '{sourceIdentity,observedAt}' as timestamptz)=cast(:changed as timestamptz)
      order by original.page_no limit 1
      """).param("scope",a.lease.scope).param("page",a.page.number).param("index",a.index).param("epoch",e.epoch())
      .param("object",e.id()).param("revision",e.revision()).param("version",e.version()).param("changed",e.changedAt().toString())
      .query(String.class).optional();
  }
  /** Lake idempotency keys include the run. Pin that run before the first external effect for this item. */
  @Transactional public boolean claimItem(Admission a){
    var l=a.lease;
    fence(l);
    int changed=db.sql("""
      update ouf_ingestion.api_page set item_run=:r where scope_id=:s and page_no=:n and next_index=:i
        and (item_run is null or item_run=:r)
      """).param("r",l.claim.runId()).param("s",l.scope).param("n",a.page.number).param("i",a.index).update();
    if(changed==1)return true;
    boolean canResume=db.sql("""
      select exists(select 1 from ouf_ingestion.api_page p join ouf_ingestion.ing_run r on r.run_id=p.item_run
        join ouf_ingestion.ing_schedule s on s.schedule_id=r.schedule_id
        where p.scope_id=:s and p.page_no=:n and r.state in ('RUNNING','PAUSED') and r.publication_id=s.publication_id)
      """).param("s",l.scope).param("n",a.page.number).query(Boolean.class).single();
    if(!canResume)block(l,"API_PARTIAL_PAGE_RECONCILIATION");
    return false;
  }
  @Transactional public DurablePipelineRepository.LakeIntent beginLakeWrite(Admission a,CanonicalRecordPipeline.Command command,
      String effect,String hash){
    // Keep the publication lock through the durable intent, then release it before Lake I/O.
    boolean current=db.sql("""
      select 1 from ouf_ingestion.ing_run r join ouf_ingestion.ing_schedule s using(schedule_id)
      where r.run_id=:r and r.publication_id=s.publication_id and r.tenant_id=s.tenant_id and s.publication_enabled
        and s.discovery_verified_at+interval '5 minutes'>clock_timestamp() for share of s
      """).param("r",a.lease.claim.runId()).query(Integer.class).optional().isPresent();
    if(!current)throw new IllegalStateException("ING_ACTIVE_PUBLICATION_CHANGED");
    fence(a.lease);
    var intent=durable.beginLakeWrite(command,effect,hash);
    // Keep the cursor and partition under the same live writer throughout the lake exchange.
    if(db.sql("""
        update ouf_ingestion.api_cursor set lease_until=(select lease_until from ouf_ingestion.ing_partition
          where run_id=:run and partition_key=:part)
        where scope_id=:scope and generation=:generation and writer_run=:run and lease_until>clock_timestamp()
        """).param("run",a.lease.claim.runId()).param("part",a.lease.claim.partitionKey())
        .param("scope",a.lease.scope).param("generation",a.lease.generation).update()!=1)throw lost();
    return intent;
  }
  @Transactional public void admit(Admission a,DurablePipelineRepository.StageCommand c,UUID attempt,UUID lineage,UUID outbox){
    fence(a.lease);
    if(state(a.lease).block!=null)throw lost();
    durable.stageVerticalHistory(c,attempt,lineage);
    db.sql("""
      insert into ouf_ingestion.api_event(handoff_id,scope_id,source_object_id,revision,publication_ref,
        rendered_schema,item_sha256,lineage_id,first_envelope,retain_until,delta_rev4)
      values(:h,:s,:id,:r,
        case when :kind='EVENT' and not exists(select 1 from ouf_ingestion.api_event e where e.scope_id=:s
          and e.source_object_id=:id and e.revision=:r and e.publication_ref=:pub)
        then :pub else 'rev4:'||:h end,
        :v,:digest,:o,cast(:body as jsonb),clock_timestamp()+:keep*interval '1 second',true)
      """).param("h",a.event.wireId()).param("s",a.lease.scope).param("id",a.event.id()).param("r",a.event.revision())
        .param("pub",c.bundleRef()).param("v",a.event.version())
        .param("kind",a.event.kind()).param("digest",a.event.legacyDigest()==null?a.event.digest():a.event.legacyDigest()).param("o",lineage).param("body",encode(c.payload()))
        .param("keep",RetryPolicy.seconds(a.retention)).update();
    db.sql("insert into ouf_ingestion.api_delivery(handoff_id,local_id,run_id,owner_run,sequence_no) values(:h,:id,:r,:r,:n)")
      .param("h",a.event.wireId()).param("id",outbox).param("r",c.runId()).param("n",c.sequenceNo()).update();
    occurrence(a,a.event.wireId());
    fence(a.lease);
  }
  private void occurrence(Admission a,String original){
    occurrence(a,original,null);
  }
  private void occurrence(Admission a,String original,UUID rejected){
    db.sql("""
      insert into ouf_ingestion.api_occurrence(scope_id,page_no,item_index,original_handoff,quarantine_id,
        item_sha256,rejected,occurrence_lineage_id,acquired_at)
      select scope_id,page_no,next_index,:h,coalesce(cast(:q as uuid),quarantine_id),:digest,:rejected,:lineage,clock_timestamp()
      from ouf_ingestion.api_page
      where scope_id=:s and page_no=:n and next_index=:i
      """).param("s",a.lease.scope).param("n",a.page.number).param("i",a.index).param("h",original)
        .param("q",rejected).param("lineage",UUID.randomUUID()).param("digest",a.event.digest()).param("rejected",rejected!=null).update();
    int advanced=db.sql("""
      update ouf_ingestion.api_page set next_index=next_index+1,item_run=null,quarantine_id=null,quarantine_index=null where scope_id=:s and page_no=:n and next_index=:i
      """).param("s",a.lease.scope).param("n",a.page.number).param("i",a.index).update();
    if(advanced!=1)throw lost();
    if(rejected==null)resolveQuarantine(a.lease,original);
  }
  private void rejectConflict(Admission a,String original){
    var l=a.lease;
    String ref="api-page:"+l.scope+"/"+a.page.number+"/"+a.index;
    requireRev4(l);
    UUID rejected=quarantine.quarantine(l.claim.runId(),null,a.event.id(),"ING_EVENT_CONFLICT",
        ref,original,l.claim.runId().toString(),true);
    occurrence(a,original,rejected);
    block(l,"EVENT_CONFLICT");
  }
  @Transactional public void reject(Lease l,Page page,int index,String id,String code,String original){
    fence(l);
    String proof="api-page:"+l.scope+"/"+page.number+"/"+index;
    if("SCHEMA_INCOMPATIBLE".equals(code)){
      quarantineItem(l,page,index,null,id,"ING_"+code,proof,proof);
      return;
    }
    quarantine.quarantine(l.claim.runId(),null,id,"ING_"+code,proof,original==null?proof:original,l.claim.runId().toString());
    block(l,code);
  }
  private UUID quarantineItem(Lease l,Page page,int index,UUID attempt,String id,String code,String payload,String proof){
    db.sql("update ouf_ingestion.api_cursor set block_code='SCHEMA_INCOMPATIBLE' where scope_id=:s").param("s",l.scope).update();
    var reopened=db.sql("""
      update ouf_ingestion.ing_quarantine q set lifecycle_state='OPEN',lifecycle_version=lifecycle_version+1
      from ouf_ingestion.api_page p where p.scope_id=:s and p.page_no=:n and p.next_index=:i
        and p.quarantine_id=q.quarantine_id and p.item_run=q.run_id and q.run_id=:r and q.lifecycle_state='RETRY_READY'
      returning q.quarantine_id
      """).param("s",l.scope).param("n",page.number).param("i",index).param("r",l.claim.runId()).query(UUID.class).optional();
    runs.pause(l.claim,"ING_SCHEMA_INCOMPATIBLE");
    if(reopened.isPresent())return reopened.get();
    UUID rejected=quarantine.quarantine(l.claim.runId(),attempt,id,code,payload,proof,l.claim.runId().toString(),true);
    int pinned=db.sql("""
      update ouf_ingestion.api_page set quarantine_id=:q,quarantine_index=:i,item_run=:r
      where scope_id=:s and page_no=:n and next_index=:i and quarantine_id is null and (item_run is null or item_run=:r)
      """).param("q",rejected).param("s",l.scope).param("n",page.number).param("i",index).param("r",l.claim.runId()).update();
    if(pinned!=1)throw lost();
    return rejected;
  }
  private void resolveQuarantine(Lease l,String wire){
    db.sql("""
      with resolved as (
        update ouf_ingestion.ing_quarantine q set state='RELEASED',lifecycle_state='RESOLVED',lifecycle_version=lifecycle_version+1,
          resolved_at=clock_timestamp(),resolution_reason='DEFINITIVE_UDP_OUTCOME'
        from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
        where o.scope_id=:s and o.original_handoff=:h and coalesce(e.rev4_outcome,e.outcome)<>'CONFLICT' and not o.rejected
          and q.quarantine_id=o.quarantine_id and q.lifecycle_state='RETRY_READY' returning q.quarantine_id)
      update ouf_ingestion.runtime_issue i set status='RESOLVED',resolved_at=clock_timestamp(),
        resolution_reason='DEFINITIVE_UDP_OUTCOME',lock_version=lock_version+1
      from resolved q where i.quarantine_id=q.quarantine_id and i.status='OPEN'
      """).param("s",l.scope).param("h",wire).update();
  }
  @Transactional public CanonicalRecordPipeline.Result rejectProcessing(Admission a,CanonicalRecordPipeline.Command c,
      String code,String rawRef,String evidenceRef){
    fence(a.lease);
    UUID failed=durable.recordFailure(c.runId(),a.event.id(),c.attemptNo(),c.adapterId(),c.bundle().bundleVersion(),code);
    UUID rejected=quarantineItem(a.lease,a.page,a.index,failed,a.event.id(),code,rawRef,evidenceRef);
    return new CanonicalRecordPipeline.Result(failed,null,null,rejected,true);
  }
  @Transactional public MissingDelivery supersededMissing(Lease l,Pending pending){
    fence(l);
    // A claimed POST can still reach UDP after its local lease expires.
    if(pending.attempts>0 || pending.receipt!=null)return MissingDelivery.DEFERRED;
    var stopped=db.sql("""
      update ouf_ingestion.api_delivery d set stop_code='ING_ACTIVE_PUBLICATION_CHANGED',lease_id=null,
        owner_run=case when r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS','ABORTED') then :reader else d.owner_run end
      from ouf_ingestion.ing_run r where r.run_id=d.owner_run and d.handoff_id=:h and d.run_id=:original
        and d.attempts=0 and d.receipt_ref is null
      returning d.owner_run
      """).param("h",pending.wire).param("original",pending.run).param("reader",l.claim.runId())
        .query(UUID.class).optional();
    if(stopped.isEmpty())return MissingDelivery.DEFERRED;
    UUID owner=stopped.get();
    db.sql("select ouf_ingestion.block_handoff(:r)").param("r",owner).query().singleRow();
    db.sql("""
      update ouf_ingestion.api_cursor set block_code='API_DELIVERY_RECONCILIATION',incident_id=i.issue_id
      from ouf_ingestion.runtime_issue i where scope_id=:s and i.run_id=:r and i.issue_code='ING_HANDOFF_BLOCKED'
      """).param("s",l.scope).param("r",owner).update();
    return owner.equals(l.claim.runId())?MissingDelivery.READER_PAUSED:MissingDelivery.OWNER_PAUSED;
  }
  @Transactional public boolean retryMissing(Lease l,Pending pending){
    // Resume the bounded outcome scan at this same handoff, including after a restart.
    inspectedThrough(l,pending.sequence-1);
    return transientFailure(l,"UDP_HANDOFF_NOT_FOUND",null);
  }
  public boolean draining(Lease l){
    return db.sql("""
      select exists(select 1 from ouf_ingestion.api_event e join ouf_ingestion.api_delivery d using(handoff_id)
        join ouf_ingestion.ing_run r on r.run_id=d.owner_run where e.scope_id=:s and r.state in ('DRAINING','VERTICAL_DRAINING')
          and d.receipt_ref is null and (r.publication_id<>(select publication_id from ouf_ingestion.ing_run where run_id=:r)
            or exists(select 1 from ouf_ingestion.api_cursor c where c.scope_id=e.scope_id and c.notice_id is not null)))
      """).param("s",l.scope).param("r",l.claim.runId()).query(Boolean.class).single();
  }
  public List<Pending> pending(Lease l){
    return db.sql("""
      select e.handoff_id,d.run_id,d.sequence_no,d.receipt_ref,original.publication_id<>reader.publication_id,d.attempts,
        case when conflict.conflict_reported_at is null then conflict.occurrence_ref end,conflict.item_sha256
      from ouf_ingestion.api_event e join ouf_ingestion.api_delivery d using(handoff_id)
      join ouf_ingestion.api_cursor c on c.scope_id=e.scope_id
      join ouf_ingestion.ing_run original on original.run_id=d.run_id
      join ouf_ingestion.ing_run reader on reader.run_id=:r
      left join lateral (
        select 'api-page:'||o.scope_id||'/'||o.page_no||'/'||o.item_index as occurrence_ref,o.item_sha256,o.conflict_reported_at
        from ouf_ingestion.api_occurrence o where o.original_handoff=e.handoff_id and o.scope_id=e.scope_id
          and o.rejected and o.terminal_decision_ref is null
        order by (o.conflict_reported_at is not null),o.page_no,o.item_index limit 1
      ) conflict on true
      where e.scope_id=:s and (
        ((coalesce(e.rev4_outcome,e.outcome) is null or e.outcome='CONFLICT') and e.terminal_decision_ref is null
          and (d.receipt_ref is not null or original.publication_id<>reader.publication_id))
        or conflict.occurrence_ref is not null)
      order by (d.sequence_no>c.outcome_after) desc,d.sequence_no limit 100
      """).param("s",l.scope).param("r",l.claim.runId()).query((rs,n)->{
        String occurrence=rs.getString(7);
        var conflict=occurrence==null?null:new RuntimePorts.UdpOutcomePort.ConflictEvidence(occurrence,rs.getString(8));
        return new Pending(rs.getString(1),rs.getObject(2,UUID.class),rs.getLong(3),rs.getString(4),rs.getBoolean(5),
          rs.getInt(6),conflict);
      }).list();
  }
  @Transactional public void conflictReported(Lease l,String handoff,RuntimePorts.UdpOutcomePort.ConflictEvidence evidence){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_occurrence set conflict_reported_at=coalesce(conflict_reported_at,clock_timestamp())
      where scope_id=:s and original_handoff=:h and rejected and item_sha256=:digest
        and 'api-page:'||scope_id||'/'||page_no||'/'||item_index=:occurrence
      """).param("s",l.scope).param("h",handoff).param("digest",evidence.itemSha256())
      .param("occurrence",evidence.occurrenceRef()).update();
  }
  @Transactional public void inspectedThrough(Lease l,long sequence){
    fence(l);
    db.sql("update ouf_ingestion.api_cursor set outcome_after=:n where scope_id=:s")
        .param("s",l.scope).param("n",sequence).update();
  }
  @Transactional public void reconcileReceipt(Lease l,String wire){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_delivery d set receipt_ref=:receipt,lease_id=null from ouf_ingestion.api_event e
      where d.handoff_id=e.handoff_id and e.scope_id=:s and d.handoff_id=:h and d.receipt_ref is null
      """).param("receipt","udp://handoffs/"+wire).param("h",wire).param("s",l.scope).update();
  }
  @Transactional public void outcome(Lease l,String handoff,RuntimePorts.UdpOutcomePort.Outcome outcome){
    status(l,handoff,new RuntimePorts.UdpOutcomePort.Status(Optional.of(outcome),null,null,List.of()));
  }
  @Transactional public void status(Lease l,String handoff,RuntimePorts.UdpOutcomePort.Status status){
    fence(l);
    // A single owner response can introduce a conflict and already carry its authorized conclusion.
    if(status.outcome().orElse(null)==RuntimePorts.UdpOutcomePort.Outcome.CONFLICT)
      db.sql("update ouf_ingestion.api_event set outcome='CONFLICT' where scope_id=:s and handoff_id=:h and outcome is null and rev4_outcome is null")
        .param("s",l.scope).param("h",handoff).update();
    for(var conclusion:status.conclusions()){
      if(!recordConclusion(l,handoff,conclusion))continue;
      if(conclusion.terminalDiscard())requireRev4(l);
      if(conclusion.terminalDiscard() && conclusion.occurrenceRef()!=null){
        db.sql("""
          with closed as (
            update ouf_ingestion.api_occurrence o set terminal_decision_ref=:decision
            where scope_id=:s and original_handoff=:h and rejected and terminal_decision_ref is null
              and item_sha256=:digest and 'api-page:'||scope_id||'/'||page_no||'/'||item_index=:occurrence
            returning quarantine_id)
          , original_discard as (
            update ouf_ingestion.api_event e set terminal_decision_ref=:decision
            from ouf_ingestion.api_occurrence o join ouf_ingestion.api_delivery d on d.handoff_id=o.original_handoff
            where e.handoff_id=o.original_handoff and e.scope_id=:s and e.handoff_id=:h and e.outcome='CONFLICT'
              and e.terminal_decision_ref is null and d.sequence_no=o.page_no*1024+o.item_index
              and not o.rejected and coalesce(o.item_sha256,e.item_sha256)=:digest
              and 'api-page:'||o.scope_id||'/'||o.page_no||'/'||o.item_index=:occurrence)
          , resolved_quarantine as (
            update ouf_ingestion.ing_quarantine q set lifecycle_state='RESOLVED',state='RELEASED',
              lifecycle_version=lifecycle_version+1,resolved_at=clock_timestamp(),resolution_reason='AUTHORIZED_TERMINAL_DISCARD'
            from closed where q.quarantine_id=closed.quarantine_id returning q.quarantine_id)
          update ouf_ingestion.runtime_issue i set status='RESOLVED',resolved_at=clock_timestamp(),
            resolution_reason='AUTHORIZED_TERMINAL_DISCARD',lock_version=lock_version+1
          from resolved_quarantine q where i.quarantine_id=q.quarantine_id and i.status='OPEN'
          """).param("s",l.scope).param("h",handoff).param("decision",conclusion.decisionRef())
            .param("digest",conclusion.itemSha256()).param("occurrence",conclusion.occurrenceRef()).update();
      }else if(conclusion.occurrenceRef()==null && conclusion.terminalDiscard()){
        // A conflict needs an exact rejected occurrence, never a handoff-wide discard.
        db.sql("""
          update ouf_ingestion.api_event set terminal_decision_ref=:decision
          where scope_id=:s and handoff_id=:h and outcome is null and terminal_decision_ref is null
          """).param("s",l.scope).param("h",handoff).param("decision",conclusion.decisionRef()).update();
      }
    }
    if(status.outcome().isPresent()){
      var outcome=status.outcome().get();
      if(outcome!=RuntimePorts.UdpOutcomePort.Outcome.CONFLICT && !applicationAuthorized(l,handoff))return;
      // The legacy outcome records retirement. Rev4 also records that only the revision advanced.
      int changed=db.sql("""
        update ouf_ingestion.api_event set outcome=case when :o='REVISION_ADVANCED' then 'RETIRED' else :o end,
          rev4_outcome=case when :o='REVISION_ADVANCED' then :o end,udp_failure_code=null
        where scope_id=:s and handoff_id=:h and terminal_decision_ref is null
          and (coalesce(rev4_outcome,outcome) is null or outcome='CONFLICT' or coalesce(rev4_outcome,outcome)=:o)
        """).param("s",l.scope).param("h",handoff).param("o",outcome.name()).update();
      if(changed!=1 && !(outcome==RuntimePorts.UdpOutcomePort.Outcome.CONFLICT && db.sql("""
          select exists(select 1 from ouf_ingestion.api_event where scope_id=:s and handoff_id=:h
            and outcome='CONFLICT' and terminal_decision_ref is not null)
          """).param("s",l.scope).param("h",handoff).query(Boolean.class).single()))
        throw new IllegalStateException("ING_API_OUTCOME_DIVERGED");
      if(outcome==RuntimePorts.UdpOutcomePort.Outcome.CONFLICT){
        if(changed==1 && !gapBlock(l))block(l,"EVENT_CONFLICT");
      }
      else resolveQuarantine(l,handoff);
    }else if(Set.of("FAILED","QUARANTINED","PAUSED").contains(Objects.toString(status.state(),""))){
      String failure=status.failureCode();
      if(failure==null || !failure.matches("UDP_[A-Z0-9_]{1,76}"))failure="UDP_APPLICATION_PENDING_REVIEW";
      int changed=db.sql("""
        update ouf_ingestion.api_event set udp_failure_code=:code
        where scope_id=:s and handoff_id=:h and outcome is null and terminal_decision_ref is null
        """).param("s",l.scope).param("h",handoff).param("code",failure).update();
      if(changed==1){requireRev4(l);if(!gapBlock(l))block(l,"UDP_APPLICATION_REVIEW");}
    }
    closeOutcomeBlock(l);
    advance(l);
  }
  private boolean applicationAuthorized(Lease l,String handoff){
    return db.sql("""
      select e.udp_failure_code is null and e.outcome is distinct from 'CONFLICT' or exists(
        select 1 from ouf_ingestion.api_handoff_conclusion c where c.handoff_id=e.handoff_id
          and c.disposition in ('RETRY_AUTHORIZED','APPLIED') and c.occurrence_ref='')
      from ouf_ingestion.api_event e where e.scope_id=:s and e.handoff_id=:h
      """).param("s",l.scope).param("h",handoff).query(Boolean.class).single();
  }
  private boolean gapBlock(Lease l){
    String code=state(l).block;
    return "POSITION_LOST".equals(code)||"SOURCE_EPOCH_CHANGED".equals(code);
  }
  private boolean recordConclusion(Lease l,String handoff,RuntimePorts.UdpOutcomePort.Conclusion conclusion){
    return db.sql("""
      insert into ouf_ingestion.api_handoff_conclusion(handoff_id,decision_ref,disposition,occurrence_ref,item_sha256)
      select e.handoff_id,:d,:action,coalesce(cast(:ref as text),''),:hash
      from ouf_ingestion.api_event e where scope_id=:s and handoff_id=:h and
        (cast(:ref as text) is null or exists(select 1 from ouf_ingestion.api_occurrence o
          where o.original_handoff=e.handoff_id and o.item_sha256=:hash
            and 'api-page:'||o.scope_id||'/'||o.page_no||'/'||o.item_index=:ref))
      on conflict do nothing
      """).param("d",conclusion.decisionRef()).param("action",conclusion.disposition())
      .param("ref",conclusion.occurrenceRef()).param("hash",conclusion.itemSha256()).param("s",l.scope).param("h",handoff)
      .update()==1;
  }
  private void requireRev4(Lease l){
    db.sql("update ouf_ingestion.api_cursor set delta_rev4=true where scope_id=:s and not delta_rev4").param("s",l.scope).update();
  }
  private void closeOutcomeBlock(Lease l){
    db.sql("""
      with cleared as (
        update ouf_ingestion.api_cursor c set block_code=case when notice_id is not null then 'SCHEMA_CHANGED' end
        where scope_id=:s and block_code in ('EVENT_CONFLICT','UDP_APPLICATION_REVIEW')
          and not exists(select 1 from ouf_ingestion.api_event e where e.scope_id=c.scope_id
            and e.terminal_decision_ref is null and (e.outcome='CONFLICT' or e.udp_failure_code is not null))
          and not exists(select 1 from ouf_ingestion.api_occurrence o where o.scope_id=c.scope_id
            and o.rejected and o.terminal_decision_ref is null)
        returning incident_id)
      update ouf_ingestion.runtime_issue i set status='RESOLVED',resolved_at=clock_timestamp(),
        resolution_reason='DEFINITIVE_UDP_OUTCOME',lock_version=lock_version+1
      from cleared where i.issue_id=cleared.incident_id and i.status='OPEN'
      """).param("s",l.scope).update();
    db.sql("update ouf_ingestion.api_cursor set incident_id=null where scope_id=:s and block_code is null and retry_run is null")
      .param("s",l.scope).update();
  }
  private void advance(Lease l){
    var s=state(l);
    boolean lostPosition=Set.of("POSITION_LOST","SOURCE_EPOCH_CHANGED").contains(Objects.toString(s.block,""));
    if(s.block!=null && (!lostPosition || schemaSuspension(l).isPresent()))return;
    var snapshot=snapshot(l);
    if(snapshot.isPresent()){
      if(!lostPosition && "VALIDATED".equals(snapshot.get().state))advanceSnapshot(l,s,snapshot.get());
      return;
    }
    for(long page=s.confirmed+1;page<=s.last;page++){
      if(!confirmPage(l,page)){
        boolean cancelled=db.sql("select cancelled from ouf_ingestion.api_page where scope_id=:s and page_no=:n")
          .param("s",l.scope).param("n",page).query(Boolean.class).single();
        if(cancelled && !hasOpenOccurrences(l.scope,page))continue;
        break;
      }
      db.sql("""
        update ouf_ingestion.api_cursor c set confirmed_page=p.page_no,confirmed_cursor=nullif(p.next_cursor,'')
        from ouf_ingestion.api_page p where p.scope_id=c.scope_id and c.scope_id=:s and p.page_no=:n
        """).param("s",l.scope).param("n",page).update();
      updateWatermark(l,page);
      if(!lostPosition)resolveNotice(l,page);
    }
  }
  private boolean confirmPage(Lease l,long page){
    return db.sql("""
      update ouf_ingestion.api_page p set confirmed_at=coalesce(confirmed_at,clock_timestamp())
      where scope_id=:s and page_no=:n and not cancelled and next_index=item_count and not exists(
        select 1 from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
        where o.scope_id=p.scope_id and o.page_no=p.page_no and
          (o.rejected and o.terminal_decision_ref is null or not o.rejected and
            (coalesce(e.rev4_outcome,e.outcome) is null or e.outcome='CONFLICT') and e.terminal_decision_ref is null))
      """).param("s",l.scope).param("n",page).update()==1;
  }
  private void updateWatermark(Lease l,long page){
    db.sql("""
      with greatest_item as (
        select cast(e.first_envelope #>> '{sourceIdentity,observedAt}' as timestamptz) as at,e.source_object_id as id
        from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
        join ouf_ingestion.api_page p on p.scope_id=o.scope_id and p.page_no=o.page_no
        where o.scope_id=:s and o.page_no=:n and p.position_mode='WATERMARK' and not o.rejected
        order by 1 desc, e.source_object_id collate "C" desc limit 1)
      update ouf_ingestion.api_cursor c set watermark_at=i.at,watermark_id=i.id
      from greatest_item i where c.scope_id=:s and
        (c.watermark_at is null or (c.watermark_at,c.watermark_id collate "C")<(i.at,i.id collate "C"))
      """).param("s",l.scope).param("n",page).update();
  }
  java.time.Instant changedSince(Lease l,Duration lookback){
    return db.sql("""
      select coalesce(watermark_at - :seconds*interval '1 second',watermark_floor) from ouf_ingestion.api_cursor where scope_id=:s
      """).param("s",l.scope).param("seconds",java.math.BigDecimal.valueOf(lookback.getSeconds()).add(
        java.math.BigDecimal.valueOf(lookback.getNano(),9)))
      .query((rs,n)->{var at=rs.getObject(1,java.time.OffsetDateTime.class);return at==null?null:at.toInstant();}).optional().orElse(null);
  }
  @Transactional public void beginWatermarkSlice(Lease l,UUID worker){
    fence(l);
    // A slice interrupted before its first confirmation must reread the inclusive first request.
    // Keep the abandoned pages and their admissions as evidence and deduplication records.
    // From a complete copy the first request is read again here, without asking the source.
    db.sql("""
      select p.copy_id from ouf_ingestion.api_cursor c join ouf_ingestion.api_page p on p.scope_id=c.scope_id
      where c.scope_id=:s and (c.watermark_worker is distinct from :worker or c.watermark_slice_generation is not null)
        and c.block_code is null and p.page_no>c.confirmed_page and not p.cancelled and p.position_mode='WATERMARK'
        and p.from_cursor is null and p.copy_id is not null
      """).param("s",l.scope).param("worker",worker).query(UUID.class).optional().ifPresent(copies::rewind);
    db.sql("""
      with restart as (
        select c.scope_id,c.confirmed_page from ouf_ingestion.api_cursor c
        where c.scope_id=:s and (c.watermark_worker is distinct from :worker or c.watermark_slice_generation is not null)
          and c.block_code is null
          and exists(select 1 from ouf_ingestion.api_page p where p.scope_id=c.scope_id
            and p.page_no>c.confirmed_page and not p.cancelled and p.position_mode='WATERMARK' and p.from_cursor is null)
      ), abandoned as (
        update ouf_ingestion.api_page p set cancelled=true from restart r where p.scope_id=r.scope_id
          and p.page_no>r.confirmed_page and not p.cancelled and p.position_mode='WATERMARK'
        returning p.scope_id,p.page_no
      ), reset_target as (
        update ouf_ingestion.api_schema_notice n set target_page=null
        where n.target_generation is null and n.suspended_mode='WATERMARK'
          and exists(select 1 from abandoned a where a.scope_id=n.scope_id and a.page_no=n.target_page)
      )
      update ouf_ingestion.api_cursor c set watermark_worker=:worker,watermark_slice_generation=:g,
        resume_override=resume_override or exists(select 1 from abandoned)
      where c.scope_id=:s
      """).param("s",l.scope).param("g",l.generation).param("worker",worker).update();
  }
  @Transactional public void finishWatermarkSlice(Lease l){
    db.sql("""
      update ouf_ingestion.api_cursor set watermark_slice_generation=null
      where scope_id=:s and generation=:g and watermark_slice_generation=:g
      """)
      .param("s",l.scope).param("g",l.generation).update();
  }
  Optional<Snapshot> snapshot(Lease l){
    return db.sql("""
      select generation,epoch,publication_ref,state,applied_page,snapshot_id,snapshot_at,cursor,resume_cursor,recovery
      from ouf_ingestion.api_snapshot where scope_id=:s and state in ('READING','VALIDATED')
      """).param("s",l.scope).query((rs,n)->new Snapshot(rs.getLong(1),rs.getString(2),rs.getString(3),rs.getString(4),
        rs.getLong(5),rs.getString(6),rs.getString(7),rs.getString(8),rs.getString(9),rs.getBoolean(10))).optional();
  }
  enum RecoveryAction { KEEP_PAUSED,RECOVER_SNAPSHOT,BOOTSTRAP_CURSOR,CONFIRM_MANIFEST }
  record RecoveryDecision(long expectedVersion,RecoveryAction action,String reason,String epoch,
      String epochPolicy,String continuityRef,Long snapshotGeneration,String manifestSha256,String snapshotAt,
      Long activeCount,Long missingCount) {}
  String recoverySource(UUID run,String tenant){
    return db.sql("select source_id from ouf_ingestion.ing_run where run_id=:r and tenant_id=:t")
      .param("r",run).param("t",tenant).query(String.class).optional().orElseThrow(NoSuchElementException::new);
  }
  Map<String,Object> recoveryEvidence(UUID run,String tenant){
    return db.sql("""
      select c.decision_version,c.collection,c.epoch,c.blocked_epoch,c.block_code,
        'api-position:'||c.scope_id||'/'||c.confirmed_page as checkpoint_ref,
        x.generation as snapshot_generation,x.snapshot_at,x.manifest_sha256,x.active_count,x.missing_count
      from ouf_ingestion.ing_run r join ouf_ingestion.api_cursor c on c.tenant_id=r.tenant_id and c.source_id=r.source_id
      left join ouf_ingestion.api_snapshot x on x.scope_id=c.scope_id and x.state='VALIDATED'
      where r.run_id=:r and r.tenant_id=:t
      """).param("r",run).param("t",tenant).query().singleRow();
  }
  @Transactional public void recover(UUID run,TrustedAuthorizationContext.Context actor,LocalAuthorization policy,
      ExecutionBundle bundle,RecoveryDecision decision){
    if(!"HUMAN".equals(actor.actorType()) || actor.owner()==null || actor.decisionRef()==null || actor.decisionRef().isBlank())
      throw VerticalRecoveryApi.denied();
    var profile=VerticalSourceAdapter.profile(bundle);
    if(decision.action==null || decision.reason==null || decision.reason.isBlank() || decision.reason.length()>1024)
      throw new IllegalArgumentException("ING_DELTA_DECISION_INVALID");
    var matches=db.sql("""
      select c.scope_id,c.generation,c.decision_version,c.epoch,c.blocked_epoch,c.block_code,c.confirmed_page,c.last_page,c.confirmed_cursor,r.source_id,
        exists(select 1 from ouf_ingestion.api_schema_notice n where n.notice_id=c.notice_id and n.suspended_mode is not null) v4_notice,
        c.writer_run is not null and c.lease_until>clock_timestamp() as leased
      from ouf_ingestion.api_cursor c join ouf_ingestion.ing_run r on r.tenant_id=c.tenant_id and r.source_id=c.source_id
      join ouf_ingestion.ing_schedule s using(schedule_id)
      where r.run_id=:r and c.tenant_id=:t and c.collection=:collection and r.publication_id=s.publication_id
        and s.publication_enabled and s.discovery_verified_at+interval '5 minutes'>clock_timestamp()
      for update of c for share of r,s
      """).param("r",run).param("t",actor.tenantId()).param("collection",profile.collection())
      .query().listOfRows();
    if(matches.size()!=1)throw lost();
    var c=matches.getFirst();
    UUID scope=(UUID)c.get("scope_id");
    String sourceId=(String)c.get("source_id");
    var resource=new ResourceContext("run",run.toString(),actor.tenantId(),null,
      Map.of("module","INGESTION","sourceRef",sourceId,"jobRef",run.toString()));
    requireRecoveryGrant(actor,policy,resource);
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization(){
      @Override public void beforeCommit(boolean readOnly){requireRecoveryGrant(actor,policy,resource);}
    });
    long generation=((Number)c.get("generation")).longValue();
    if(((Number)c.get("decision_version")).longValue()!=decision.expectedVersion || Boolean.TRUE.equals(c.get("leased")))throw lost();
    String block=(String)c.get("block_code"),epoch=(String)c.get("epoch");
    if(decision.action==RecoveryAction.CONFIRM_MANIFEST){
      if(!"MASS_DELETION_GUARD".equals(block))throw lost();
      int approved=db.sql("""
        update ouf_ingestion.api_snapshot set decision_ref=:d
        where scope_id=:s and generation=:g and state='VALIDATED' and decision_ref is null
          and manifest_sha256=:h and snapshot_at=:at and active_count=:a and missing_count=:m
        """).param("d",actor.decisionRef()).param("s",scope).param("g",decision.snapshotGeneration)
          .param("h",decision.manifestSha256).param("at",decision.snapshotAt)
          .param("a",decision.activeCount).param("m",decision.missingCount).update();
      if(approved!=1)throw lost();
    }else{
      if(!"POSITION_LOST".equals(block) && !"SOURCE_EPOCH_CHANGED".equals(block))throw lost();
      if(decision.action!=RecoveryAction.KEEP_PAUSED){
        if("SOURCE_EPOCH_CHANGED".equals(block)){
          if((c.get("blocked_epoch")!=null && !Objects.equals(c.get("blocked_epoch"),decision.epoch))
              || Objects.equals(c.get("epoch"),decision.epoch) || !profile.epoch().equals(decision.epoch)
              || !Set.of("SAME_HISTORY","NEW_HISTORY").contains(Objects.toString(decision.epochPolicy,"")))
            throw new IllegalArgumentException("ING_DELTA_EPOCH_DECISION_INVALID");
          if("SAME_HISTORY".equals(decision.epochPolicy)){
            var sync=PublishedActivation.map(PublishedActivation.map(bundle.configuration(),"extractionProfile"),"sync");
            if(decision.continuityRef==null || decision.continuityRef.isBlank()
                || !decision.continuityRef.equals(sync.get("epochContinuityRef")))
              throw new IllegalArgumentException("ING_DELTA_EPOCH_CONTINUITY_UNPROVEN");
          }
          epoch=decision.epoch;
        }
        if(decision.action==RecoveryAction.RECOVER_SNAPSHOT && !profile.snapshot()
            || decision.action==RecoveryAction.BOOTSTRAP_CURSOR && (profile.snapshot() || !"CURSOR".equals(profile.mode())
                || Boolean.TRUE.equals(c.get("v4_notice"))))
          throw new IllegalArgumentException("ING_DELTA_RECOVERY_UNAVAILABLE");
        if(hasOpenOccurrences(scope,null))throw lost();
        boolean pending=db.sql("""
          select exists(select 1 from ouf_ingestion.api_page where scope_id=:s and page_no>:n and not cancelled)
          """).param("s",scope).param("n",c.get("confirmed_page")).query(Boolean.class).single();
        if(pending){
          int readingSnapshot=db.sql("""
            update ouf_ingestion.api_snapshot set state='CANCELLED' where scope_id=:s and state='READING'
            """).param("s",scope).update();
          int cancelled=db.sql("""
            update ouf_ingestion.api_page set cancelled=true where scope_id=:s and page_no>:n and not cancelled
              and (:reading and position_mode='SNAPSHOT'
                or :epochChanged and position_mode in ('CURSOR','WATERMARK') and next_index<item_count)
            """).param("s",scope).param("n",c.get("confirmed_page"))
            .param("reading",readingSnapshot==1).param("epochChanged","SOURCE_EPOCH_CHANGED".equals(block)).update();
          if(cancelled==0 || db.sql("""
            select exists(select 1 from ouf_ingestion.api_page where scope_id=:s and page_no>:n and not cancelled)
            """).param("s",scope).param("n",c.get("confirmed_page")).query(Boolean.class).single())throw lost();
        }
      }
    }
    long fence=generation+1;
    db.sql("""
      insert into ouf_ingestion.api_position_decision(scope_id,generation,decision_ref,actor_subject,reason,action,evidence)
      values(:s,:g,:d,:actor,:reason,:action,cast(:proof as jsonb))
      """).param("s",scope).param("g",fence).param("d",actor.decisionRef()).param("actor",actor.subject())
      .param("reason",decision.reason).param("action",decision.action.name()).param("proof",encode(decision)).update();
    if(decision.action==RecoveryAction.RECOVER_SNAPSHOT || decision.action==RecoveryAction.BOOTSTRAP_CURSOR){
      db.sql("""
        insert into ouf_ingestion.api_position_gap(scope_id,generation,cause,previous_epoch,previous_page,previous_cursor,next_epoch)
        values(:s,:g,:cause,:old,:page,:cursor,:next)
        """).param("s",scope).param("g",fence).param("cause",block).param("old",c.get("epoch"))
        .param("page",c.get("confirmed_page")).param("cursor",c.get("confirmed_cursor")).param("next",epoch).update();
    }
    boolean bootstrap=decision.action==RecoveryAction.BOOTSTRAP_CURSOR;
    boolean snapshot=decision.action==RecoveryAction.RECOVER_SNAPSHOT;
    db.sql("""
      update ouf_ingestion.api_cursor set generation=:g,writer_run=null,lease_until=null,delta_rev4=true,
        block_code=case when :keep then block_code end,epoch=:epoch,
        bootstrap_pending=bootstrap_pending or :bootstrap,decision_version=decision_version+1,
        resume_override=resume_override or :bootstrap or :snapshot,recovery_snapshot=recovery_snapshot or :snapshot
      where scope_id=:s and generation=:expected
      """).param("s",scope).param("g",fence).param("expected",generation).param("epoch",epoch)
      .param("keep",decision.action==RecoveryAction.KEEP_PAUSED).param("bootstrap",bootstrap).param("snapshot",snapshot).update();
  }
  private static void requireRecoveryGrant(TrustedAuthorizationContext.Context actor,LocalAuthorization policy,ResourceContext resource){
    try{
      var snapshot=policy.currentSnapshot();
      var bundle=snapshot.bundle();
      if(!actor.decisionRef().equals(bundle.bundleId()+":"+bundle.version()))throw VerticalRecoveryApi.denied();
      var capability=bundle.capabilities().stream().filter(c->"ingestion.run.resume".equals(c.capabilityId())).findFirst().orElseThrow(VerticalRecoveryApi::denied);
      if(!policy.evaluate(snapshot,actor.owner().principal(),resource,capability.capabilityId(),capability.operation()).allowed())
        throw VerticalRecoveryApi.denied();
    }
    catch(SecurityException denied){throw VerticalRecoveryApi.denied();}
  }
  boolean hasOpenOccurrences(Lease l){return hasOpenOccurrences(l.scope,null);}
  private boolean hasOpenOccurrences(UUID scope,Long page){
    return db.sql("""
      select exists(select 1 from ouf_ingestion.api_cursor c join ouf_ingestion.api_page p using(scope_id)
        join ouf_ingestion.api_occurrence o using(scope_id,page_no)
        join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
        where c.scope_id=:s and (cast(:page as bigint) is null and (p.page_no>c.confirmed_page or p.cancelled) or p.page_no=:page)
          and (o.rejected and o.terminal_decision_ref is null or not o.rejected
            and e.terminal_decision_ref is null and (coalesce(e.rev4_outcome,e.outcome) is null or e.outcome='CONFLICT')))
      """).param("s",scope).param("page",page).query(Boolean.class).single();
  }
  boolean snapshotCompletedThisRun(Lease l){
    return db.sql("""
      select exists(select 1 from ouf_ingestion.api_snapshot x join ouf_ingestion.ing_run r on r.run_id=:r
        where x.scope_id=:s and x.state='COMPLETE' and exists(
          select 1 from ouf_ingestion.api_cursor c where c.scope_id=x.scope_id and c.snapshot_completed_at>=r.created_at))
      """).param("s",l.scope).param("r",l.claim.runId()).query(Boolean.class).single();
  }
  long inFlight(Lease l){
    return db.sql("""
      select count(*) from ouf_ingestion.api_page p join ouf_ingestion.api_cursor c using(scope_id)
      where p.scope_id=:s and p.page_no>c.confirmed_page and not p.cancelled
      """).param("s",l.scope).query(Long.class).single();
  }
  boolean snapshotDue(Lease l,VerticalSourceAdapter.Profile profile){
    if(!profile.snapshotBootstrap())return false;
    return db.sql("""
      select recovery_snapshot or snapshot_completed_at is null or :period=0 or (:period>0 and snapshot_completed_at+greatest(:period,0)*interval '1 second'<=clock_timestamp())
      from ouf_ingestion.api_cursor where scope_id=:s
      """).param("s",l.scope).param("period","SNAPSHOT".equals(profile.mode())?0:
        profile.reconcileEvery()==null?-1:RetryPolicy.seconds(profile.reconcileEvery()))
      .query(Boolean.class).single();
  }
  boolean recordedLot(JsonNode lot){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.checkpoint_history
          where run_id=:r and partition_key=:pk and sequence_no=:seq)
        """).param("r",UUID.fromString(LotJson.str(lot,"ingestionRunId"))).param("pk",LotJson.str(lot,"partitionKey"))
        .param("seq",LotFeed.position(lot.required("sequenceNo"))).query(Boolean.class).single();
  }
  boolean liveLot(Lease l){
    return db.sql("""
        select c.generation,p.lease_generation,p.lease_owner,c.lease_until>clock_timestamp(),p.lease_until>clock_timestamp()
        from ouf_ingestion.api_cursor c join ouf_ingestion.ing_partition p on p.run_id=c.writer_run
        where c.scope_id=:s and c.tenant_id=:t and p.run_id=:r and p.partition_key=:pk and p.state='RUNNING'
        """).param("s",l.scope).param("t",l.tenant).param("r",l.claim.runId()).param("pk",l.claim.partitionKey())
        .query((rs,n)->l.current(rs.getLong(1),rs.getLong(2),rs.getString(3),rs.getBoolean(4),rs.getBoolean(5)))
        .optional().orElse(false);
  }
  void requireNewSnapshot(Lease l,String id){
    LotJson.require(db.sql("""
        select not exists(select 1 from ouf_ingestion.api_snapshot where scope_id=:s and snapshot_id=:id)
        """).param("s",l.scope).param("id",id).query(Boolean.class).single());
  }
  @Transactional public Lease claimLot(JsonNode lot,JsonNode grant,ExecutionBundle bundle,String worker,Lease prior){
    UUID run=UUID.fromString(LotJson.str(lot,"ingestionRunId"));
    var profile=VerticalSourceAdapter.profile(bundle);
    boolean periodic=grant.has("dueAt");
    if(periodic)LotJson.require("RUNNING".equals(PeriodicRunRepository.fence(db,grant,true).state()));
    Lease lease;
    if(prior!=null){
      runs.renewLot(prior.claim);
      fence(prior);
      int renewed=db.sql("""
          update ouf_ingestion.api_cursor set lease_until=(select lease_until from ouf_ingestion.ing_partition
            where run_id=:r and partition_key=:pk)
          where scope_id=:s and generation=:g and writer_run=:r and lease_until>clock_timestamp()
          """).param("s",prior.scope).param("r",run).param("g",prior.generation)
          .param("pk",prior.claim.partitionKey()).update();
      if(renewed!=1 || !worker.equals(prior.claim.worker()))throw lost();
      lease=prior;
    }else{
      // A restarted worker must wait for the previous pair to expire, never adopt its generations.
      if(db.sql("""
          select exists(select 1 from ouf_ingestion.ing_partition
            where run_id=:run and partition_key=:pk and lease_until>clock_timestamp())
            or exists(select 1 from ouf_ingestion.api_cursor where scope_id=:scope
            and writer_run is not null and lease_until>clock_timestamp())
          """).param("run",run).param("pk",LotJson.str(lot,"partitionKey"))
          .param("scope",UUID.fromString(LotJson.str(grant,"scopeId"))).query(Boolean.class).single())
        throw new LotRuntime.Transient(null);
      var claim=runs.claimLot(run,LotJson.str(lot,"partitionKey"),worker,bundle,periodic);
      db.sql("""
          insert into ouf_ingestion.api_cursor(scope_id,tenant_id,source_id,collection,epoch,binding_ref)
          values(:id,:t,:s,:c,:e,:b) on conflict(tenant_id,source_id,collection) do nothing
          """).param("id",UUID.fromString(LotJson.str(grant,"scopeId")))
          .param("t",LotJson.str(lot.required("scope"),"tenant")).param("s",bundle.sourceId())
          .param("c",profile.collection()).param("e",profile.epoch()).param("b",bundle.bindingRef()).update();
      lease=acquire(claim,bundle,profile).orElseThrow(VerticalCursorRepository::lost);
    }
    checkLot(lot,grant,bundle,lease);
    return lease;
  }
  // Time alone never closes a lot: this transaction writes nothing and the lot waits for a live proof of its owners.
  private static void unexpired(JsonNode grant){
    var until=grant instanceof MappingAuthority.Reissued renewed?renewed.until:java.time.Instant.parse(LotJson.str(grant,"expiresAt"));
    if(!java.time.Instant.now().isBefore(until))throw new LotRuntime.Transient(null);
  }
  @Transactional public void checkLot(JsonNode lot,JsonNode grant,ExecutionBundle bundle,Lease l){
    var scope=lot.required("scope");
    var profile=VerticalSourceAdapter.profile(bundle);
    long generation=LotFeed.position(grant.required("snapshotGeneration"));
    long sequence=LotFeed.position(lot.required("sequenceNo"));
    boolean initial=sequence==1;
    LotJson.require(initial?generation==1 && lot.required("baseVisibleHash").isNull()
        :sequence>1 && generation>1 && grant.has("dueAt"));
    LotJson.require(l.scope.toString().equals(LotJson.str(grant,"scopeId"))
        && l.tenant.equals(LotJson.str(scope,"tenant")) && lot.equals(grant.required("lot"))
        && l.claim.runId().toString().equals(LotJson.str(lot,"ingestionRunId"))
        && l.claim.partitionKey().equals(LotJson.str(lot,"partitionKey")));
    fence(l);
    if(initial && grant.has("dueAt"))
      PeriodicGeneration.successor(grant,new PeriodicSlot.Checkpoint(l.scope,0,0,null,null,null));
    boolean eligible=db.sql("""
        select exists(select 1 from ouf_ingestion.api_cursor c join ouf_ingestion.ing_run r on r.run_id=c.writer_run
          where c.scope_id=:id and c.tenant_id=:t and r.tenant_id=:t and c.source_id=:src and r.source_id=:src
          and c.collection=:collection and c.epoch=:epoch and c.binding_ref=:binding
          and r.publication_id=:pub and r.bundle_checksum=:checksum and r.bundle_version=:version and r.bundle_id=:bundle
          and c.confirmed_page=c.last_page and c.snapshot_generation=:generation - 1
          and (not :initial or (c.confirmed_page=0 and c.confirmed_cursor is null
            and c.watermark_at is null and c.watermark_floor is null and c.snapshot_completed_at is null
            and not exists(select 1 from ouf_ingestion.api_snapshot x where x.scope_id=c.scope_id)
            and not exists(select 1 from ouf_ingestion.api_event e where e.scope_id=c.scope_id)))
          and not exists(select 1 from ouf_ingestion.api_page p where p.scope_id=c.scope_id and p.page_no>c.confirmed_page)
          and c.retry_run is null and c.retry_at is null and c.recovery_session is null
          and c.block_code is null and c.notice_id is null and c.retry_started_at is null and c.exhausted_run is null
          and c.incident_id is null and not c.recovery_snapshot and not c.bootstrap_pending)
        """).param("id",l.scope).param("t",l.tenant).param("src",LotJson.str(scope,"sourceId"))
        .param("generation",generation).param("initial",initial)
        .param("collection",profile.collection()).param("epoch",profile.epoch()).param("binding",bundle.bindingRef())
        .param("pub",UUID.fromString(PublishedActivation.text(bundle.configuration(),"publicationId")))
        .param("checksum",bundle.checksum()).param("version",bundle.bundleVersion()).param("bundle",bundle.bundleId())
        .query(Boolean.class).single();
    if(!initial){
      var base=grant.required("base");
      var checkpoint=db.sql("""
            select c.snapshot_generation,prior.sequence_no,prior.lot_id,prior.run_id,prior.outcome_hash
              from ouf_ingestion.api_cursor c
              join ouf_ingestion.api_snapshot x on x.scope_id=c.scope_id and x.generation=c.snapshot_generation
              join ouf_ingestion.periodic_slot prior on prior.scope_id=c.scope_id and prior.snapshot_generation=x.generation
              join ouf_ingestion.checkpoint_history h on h.run_id=prior.run_id
                and h.partition_key=prior.partition_key and h.sequence_no=prior.sequence_no
              join ouf_ingestion.api_page p on p.scope_id=x.scope_id and p.page_no=x.applied_page
              where c.scope_id=:scope and c.snapshot_completed_at is not null and c.retry_run is null
                and x.state='COMPLETE' and x.applied_page=c.confirmed_page and x.publication_ref=:ref
                and x.epoch=c.epoch and x.delta_mode=:mode and x.base_page<x.applied_page
                and c.confirmed_cursor is not distinct from x.resume_cursor
                and c.watermark_floor is not distinct from x.resume_watermark
                and c.watermark_at is null and c.watermark_id is null and c.resume_override
                and p.snapshot_generation=x.generation and p.position_mode='SNAPSHOT' and p.publication_ref=x.publication_ref
                and p.next_index=p.item_count and p.quarantine_id is null and p.rendered_schema=:schema and p.fields_sha256=:fields
                and p.run_id=prior.run_id and p.confirmed_at is not null and not p.has_more and not p.cancelled
                and prior.reconciled_at is not null and prior.tenant_id=c.tenant_id and prior.source_id=c.source_id
                and prior.type_code=:type and prior.partition_key=:pk
                and h.checkpoint_json->'head'=cast(:head as jsonb)
                and h.checkpoint_json->>'page'=c.confirmed_page::text
                and h.checkpoint_json->>'scopeId'=c.scope_id::text
            """).param("scope",l.scope).param("ref",LotJson.str(scope,"bundleRef")).param("mode",profile.mode())
            .param("schema",profile.version()).param("fields",profile.fields()).param("type",LotJson.str(scope,"typeCode"))
            .param("pk",l.claim.partitionKey()).param("head",encode(base))
            .query((rs,n)->new PeriodicSlot.Checkpoint(l.scope,rs.getLong(1),rs.getLong(2),
                rs.getObject(3,UUID.class),rs.getObject(4,UUID.class),rs.getString(5)))
            .optional().orElseThrow(LotJson::invalid);
      PeriodicGeneration.successor(grant,checkpoint);
    }
    LotJson.require(eligible && snapshot(l).isEmpty() && profile.snapshot() && profile.snapshotBootstrap()
        && CanonicalRecordPipeline.bundleRef(bundle).equals(LotJson.str(scope,"bundleRef")));
    unexpired(grant);
  }

  /** The history receipt and native snapshot move in one transaction. Reconcile a lost return by exact proof. */
  @Transactional public void commitLot(JsonNode state,JsonNode grant,ExecutionBundle bundle,String proof,Lease lease){
    var lot=state.required("lot");
    var run=UUID.fromString(LotJson.str(lot,"ingestionRunId"));
    String partition=LotJson.str(lot,"partitionKey");
    long sequence=LotFeed.position(lot.required("sequenceNo"));
    var pages=state.required("pages");
    LotJson.require(proof.equals(LotRuntime.checkpointProof(state)) && lot.equals(grant.required("lot"))
        && state.path("closed").asBoolean() && state.path("prefix").asInt()==state.required("rows").size()
        && state.at("/checkpoint/page").asInt()==pages.size() && !pages.isEmpty()
        && "COMPLETE".equals(state.at("/outcome/status").textValue())
        && state.at("/jobs/udp").has("receipt") && state.at("/jobs/onboarding").has("receipt"));
    long base=grant.has("dueAt")?LotFeed.position(state.required("basePage")):0;
    long last=PeriodicGeneration.page(base,pages.size()-1);
    JsonNode receipt;
    boolean periodic=grant.has("dueAt");
    LotJson.require(periodic==state.path("periodic").booleanValue());
    var slot=periodic?PeriodicRunRepository.fence(db,grant,true):null;
    String outcome=LotJson.str(state.required("outcome"),"outcomeHash");
    long generation=LotFeed.position(grant.required("snapshotGeneration"));
    if(periodic){
      var assigned=PeriodicGeneration.saved(state);
      LotJson.require(assigned.generation()==generation && assigned.scopeId().equals(PeriodicAssent.id(grant,"scopeId"))
          && LotJson.h(grant).equals(LotJson.str(state,"grantHash")));
      receipt=assigned.receipt(state,proof);
    }else{
      receipt=LotJson.obj().put("schema","ouf.delta-position.v1").put("proof",proof)
          .put("scopeId",LotJson.str(grant,"scopeId")).put("page",last).put("lotHash",LotJson.h(lot));
    }
    var prior=db.sql("""
        select checkpoint_json=cast(:receipt as jsonb) from ouf_ingestion.checkpoint_history
        where run_id=:run and partition_key=:pk and sequence_no=:seq
        """).param("receipt",encode(receipt)).param("run",run).param("pk",partition).param("seq",sequence)
        .query(Boolean.class).optional();
    if(prior.isPresent()){
      LotJson.require(prior.get() && (!periodic || slot.complete() && outcome.equals(slot.outcome())));
      return;
    }
    LotJson.require(!periodic || "RUNNING".equals(slot.state()));
    var l=Objects.requireNonNull(lease);
    checkLot(lot,grant,bundle,l);
    var profile=VerticalSourceAdapter.profile(bundle);
    LotJson.require(state(l).confirmed==base);
    if(periodic)requireNewSnapshot(l,LotJson.str(pages.at("/0/position/snapshot"),"snapshotId"));
    startSnapshot(l,profile,LotJson.str(lot.required("scope"),"bundleRef"),periodic);
    var started=snapshot(l).orElseThrow(VerticalCursorRepository::lost);
    LotJson.require(started.generation==generation && started.applied==base);
    int offset=0,pageNumber=0;
    for(var saved:pages){
      int first=offset;
      pageNumber++;
      LotJson.require(saved.path("closed").booleanValue()==(pageNumber==pages.size())
          && saved.required("next").isNull()==(pageNumber==pages.size()));
      var pos=saved.required("position");
      var header=pos.required("snapshot");
      if(periodic)LotJson.require(header.equals(pages.at("/0/position/snapshot"))
          && header.path("revisionFromTime").isBoolean() && header.path("revisionFromTime").booleanValue()==profile.revisionFromTime());
      LotJson.require(l.scope.toString().equals(LotJson.str(header,"scopeId")) && LotFeed.position(header.required("generation"))==generation
          && profile.collection().equals(LotJson.str(header,"collection")) && profile.epoch().equals(LotJson.str(header,"epoch"))
          && profile.version().equals(LotJson.str(header,"schemaVersion")) && profile.fields().equals(LotJson.str(header,"fieldsSha256")));
      var body=LotJson.without(header,"scopeId");
      body.remove(List.of("generation","revisionFromTime"));
      body.put("mode","SNAPSHOT").put("snapshotComplete",saved.path("closed").asBoolean())
          .put("hasMore",!saved.path("closed").asBoolean()).set("next",saved.required("next"));
      if(pos.has("resume"))body.set("resume",pos.required("resume"));
      var items=body.putArray("items");
      var seen=new ArrayList<String>();
      var reasons=new ArrayList<String>();
      var positions=new ArrayList<String>();
      long absolute=PeriodicGeneration.page(base,pageNumber-1);
      long end=LotFeed.position(saved.required("end"));
      LotJson.require(end>=offset && end<=state.required("rows").size());
      var pageRows=LotRowBlocks.page(state,saved);
      for(;offset<end;offset++){
        var row=pageRows.required(offset-first);
        String result=LotRows.result(state,row);
        if("QUARANTINED".equals(result) || "CONFLICT".equals(result)){
          reasons.add(row.path("quarantine").asText(rowReason(state,row)));
          positions.add("api-page:"+l.scope+"/"+absolute+"/"+(offset-first));
        }
        var raw=Base64.getDecoder().decode(row.required("raw").textValue());
        LotJson.require(LotJson.digest(raw).equals(LotJson.str(row,"rawHash")));
        JsonNode item;
        try{item=LotSource.tree(raw);}
        catch(IllegalArgumentException malformed){
          LotJson.require(row.has("quarantine"));
          item=null;
        }
        if(item!=null && LotSource.usableId(item)){
          seen.add(LotJson.str(item,"id"));
        }else LotJson.require(row.has("quarantine"));
        items.add(item);
      }
      var page=new VerticalSourceAdapter.Page(body,profile.version(),profile.fields(),profile.epoch(),null);
      LotJson.require(stageSnapshot(l,snapshot(l).orElseThrow(VerticalCursorRepository::lost),page,profile,seen,true));
      // Same transaction as the page and checkpoint. No fictitious handoff or per-row incident.
      if(!reasons.isEmpty())LotJson.require(db.sql("""
          insert into ouf_ingestion.ing_quarantine
            (quarantine_id,run_id,reason_code,evidence_ref,correlation_id,blocking)
          select gen_random_uuid(),:run,x.reason,x.ref,:correlation,false
          from unnest(cast(:reasons as text[]),cast(:positions as text[])) x(reason,ref)
          """).param("run",run).param("correlation",run.toString()).param("reasons",reasons.toArray(String[]::new))
          .param("positions",positions.toArray(String[]::new)).update()==reasons.size());
      LotJson.require(state(l).last==absolute);
      finishPage(l,state,bundle,profile,pageNumber-1,first,offset,proof,absolute,generation);
    }
    LotJson.require(offset==state.path("rows").size() && state(l).last==last);
    unexpired(grant);
    advanceSnapshot(l);
    LotJson.require(state(l).confirmed==last);
    db.sql("""
        insert into ouf_ingestion.checkpoint_history(checkpoint_id,run_id,partition_key,sequence_no,checkpoint_json)
        values(:id,:run,:pk,:seq,cast(:receipt as jsonb))
        """).param("id",UUID.randomUUID()).param("run",run).param("pk",partition).param("seq",sequence)
        .param("receipt",encode(receipt)).update();
    fence(l);
    unexpired(grant);
    if(state.at("/jobs/checkpoint").has("due"))requireCheckpointLease(state);
    if(periodic){
      PeriodicRunRepository.checkpoint(db,grant,outcome,last);
      fence(l);
      runs.completePeriodic(l.claim);
      if(db.sql("""
          update ouf_ingestion.api_cursor set writer_run=null,lease_until=null
          where scope_id=:s and generation=:g and writer_run=:r and lease_until>clock_timestamp()
            and confirmed_page=:last and last_page=:last and snapshot_generation=:generation
          """).param("s",l.scope).param("g",l.generation).param("r",run).param("last",last)
          .param("generation",generation).update()!=1)throw lost();
      unexpired(grant);
      requireCheckpointLease(state);
    }else{
      runs.inputExhausted(l.claim);
      release(l);
    }
  }

  private static void requireCheckpointLease(JsonNode state){
    if(java.time.Instant.now().getEpochSecond()>=LotFeed.position(state.at("/jobs/checkpoint/due")))throw lost();
  }

  void finishPage(Lease l,JsonNode state,ExecutionBundle bundle,VerticalSourceAdapter.Profile profile,
                  int relative,int first,int end,String proof,long absolute,long generation){
    for(int ordinal=first;ordinal<end;ordinal++){
      if(state.required("rows").required(ordinal).isIntegralNumber())continue;
      lotEvent(l,state,bundle,profile,relative,ordinal,ordinal-first,proof,absolute,generation);
    }
    advanceLotPosition(l,absolute,end-first,generation);
  }

  // Keep the native root identity. All child proofs belong to this same position,
  // never to synthetic extra offsets or to separately deliverable native events.
  private void lotEvent(Lease l,JsonNode state,ExecutionBundle bundle,VerticalSourceAdapter.Profile profile,
                        int relative,int ordinal,int index,String proof,long absolute,long generation){
    var row=state.required("rows").required(ordinal);
    LotJson.require(LotFeed.position(row.required("page"))==relative && LotFeed.position(row.required("offset"))==index
        && LotFeed.position(row.required("ordinal"))==ordinal);
    // checkpointProof has already checked and hashed the mapping evidence for this position.
    if(row.has("quarantine") || row.has("excluded")){
      LotJson.require(row.required("items").isEmpty());
      return;
    }
    LotJson.require(!row.required("items").isEmpty());
    var item=LotSource.tree(Base64.getDecoder().decode(LotJson.str(row,"raw")));
    LotJson.require(!"DELETE".equals(item.path("op").textValue()) || profile.explicit());
    String object=LotJson.str(item,"id"),digest=VerticalSourceAdapter.itemDigest(item);
    long revision=LotSource.revision(item,profile.revisionFromTime());
    var evidence=LotJson.obj().put("proof",proof).put("itemSha256",digest);
    var contributions=evidence.putArray("contributions");
    JsonNode root=null,rootJob=null;
    for(var n:row.required("items")){
      var msg=state.required("handoffs").required(n.intValue());
      var payload=msg.required("payload");
      var job=state.at("/jobs/item-"+n.intValue());
      var part=contributions.addObject();
      part.set("item",msg.required("item"));
      part.set("rawReceipt",job.required("rawReceipt"));
      part.set("definitive",job.required("definitive"));
      part.set("receipt",job.required("receipt"));
      var occurrence=payload.required("lotOccurrence");
      if(state.path("periodic").booleanValue()){
        var observation=payload.required("apiObservation");
        LotJson.require(LotFeed.position(observation.required("generation"))==generation
            && LotFeed.position(payload.at("/changeRepresentation/eventSequence"))==generation
            && profile.epoch().equals(LotJson.str(observation,"epoch"))
            && profile.version().equals(LotJson.str(observation,"renderedSchemaVersion"))
            && ("api-page:"+l.scope+"/"+absolute+"/"+index).equals(LotJson.str(job,"occurrenceRef")));
      }
      LotJson.require(occurrence.required("ordinal").intValue()==ordinal
          && Long.toString(revision).equals(payload.at("/sourceIdentity/sourceRevision").textValue()));
      if("record".equals(LotJson.str(occurrence,"node")) && occurrence.required("step").intValue()==0){
        LotJson.require(root==null && object.equals(payload.at("/sourceIdentity/sourceObjectId").textValue()));
        root=payload;
        rootJob=job;
      }
    }
    LotJson.require(root!=null);
    UUID attempt=UUID.randomUUID(),run=l.claim.runId(),lineage=UUID.fromString(LotJson.str(root,"lineageId"));
    String handoff=LotJson.str(root,"handoffId"),outcome=LotJson.str(rootJob.required("definitive"),"outcome");
    String result=LotRows.result(state,row);
    String attemptState=switch(result){
      case "CONFLICT" -> "QUARANTINED";
      case "SUPERSEDED" -> "SUPERSEDED";
      default -> "SUCCEEDED";
    };
    String reason=rootJob.at("/definitive/published/failure_code").textValue();
    if(reason==null && !"SUCCEEDED".equals(attemptState))reason=rowReason(state,row);
    String publication=CanonicalRecordPipeline.bundleRef(bundle);
    db.sql("""
        insert into ouf_ingestion.processing_attempt(attempt_id,run_id,source_object_id,attempt_no,adapter_id,bundle_version,state,reason_code)
        values(:id,:r,:o,:n,:adapter,:version,:state,:reason)
        """).param("state",attemptState).param("reason",reason)
        .param("id",attempt).param("r",run).param("o",object).param("n",runs.nextAttemptNumber(l.claim,object))
        .param("adapter",VerticalSourceAdapter.ID).param("version",bundle.bundleVersion()).update();
    db.sql("""
        insert into ouf_ingestion.ing_lineage(lineage_id,run_id,attempt_id,source_object_id,bundle_ref,adapter_ref,evidence_json)
        values(:id,:r,:a,:o,:b,:adapter,cast(:proof as jsonb))
        """).param("id",lineage).param("r",run).param("a",attempt).param("o",object).param("b",publication)
        .param("adapter",PublishedActivation.text(bundle.configuration(),"adapterProfileRef")).param("proof",encode(evidence)).update();
    db.sql("""
        insert into ouf_ingestion.api_event(handoff_id,scope_id,source_object_id,revision,publication_ref,
          rendered_schema,item_sha256,lineage_id,first_envelope,retain_until,delta_rev4,outcome,rev4_outcome,
          terminal_decision_ref,udp_failure_code)
        values(:h,:s,:o,:rev,:pub,:v,:digest,:l,cast(:body as jsonb),clock_timestamp()+:keep*interval '1 second',true,
          case when :result='REVISION_ADVANCED' then 'RETIRED' else :result end,
          case when :result='REVISION_ADVANCED' then :result end,:terminal,:failure)
        """).param("h",handoff).param("s",l.scope).param("o",object).param("rev",revision)
        .param("pub","rev4:"+handoff).param("v",profile.version()).param("digest",digest).param("l",lineage)
        .param("body",encode(root)).param("keep",RetryPolicy.seconds(profile.retention())).param("result",outcome)
        .param("failure",rootJob.at("/definitive/published/failure_code").textValue())
        .param("terminal",rootJob.at("/definitive/conclusion/decisionRef").asText(
            "CONFLICT".equals(outcome)?"udp-lot:"+proof:null)).update();
    db.sql("""
        insert into ouf_ingestion.api_delivery(handoff_id,local_id,run_id,owner_run,sequence_no,receipt_ref)
        values(:h,:id,:r,:r,:n,:ack)
        """).param("h",handoff).param("id",UUID.randomUUID()).param("r",run)
        .param("n",state.path("periodic").booleanValue()?PeriodicGeneration.delivery(absolute,index):ordinal+1)
        .param("ack",LotJson.str(rootJob,"receipt")).update();
    db.sql("""
        insert into ouf_ingestion.api_occurrence(scope_id,page_no,item_index,original_handoff,
          item_sha256,rejected,occurrence_lineage_id,acquired_at)
        values(:s,:n,:i,:h,:digest,false,:l,cast(:at as timestamptz))
        """).param("s",l.scope).param("n",absolute).param("i",index).param("h",handoff).param("digest",digest)
        .param("l",lineage).param("at",LotJson.str(root,"acquiredAt")).update();
  }

  /** Why UDP did not apply the row, when it says so. */
  private static String rowReason(JsonNode state,JsonNode row){
    for(var n:row.required("items")){
      var reason=state.at("/jobs/item-"+n.intValue()+"/definitive/published/row_reason");
      if(reason.isTextual())return "UDP_"+reason.textValue();
    }
    return "UDP_"+LotRows.result(state,row);
  }

  private void advanceLotPosition(Lease l,long absolute,int count,long generation){
    if(db.sql("""
        update ouf_ingestion.api_page p set next_index=item_count where scope_id=:s and run_id=:r
          and page_no=:n and next_index=0 and item_count=:count and snapshot_generation=:generation
          and position_mode='SNAPSHOT' and not cancelled and quarantine_id is null and confirmed_at is null
          and exists(select 1 from ouf_ingestion.api_cursor c join ouf_ingestion.ing_partition part
            on part.run_id=c.writer_run and part.partition_key=:pk
            where c.scope_id=p.scope_id and part.lease_generation=:lease and part.lease_owner=:owner
            and part.state='RUNNING' and part.lease_until>clock_timestamp()
            and c.generation=:writer and c.writer_run=p.run_id and c.lease_until>clock_timestamp()
            and c.snapshot_generation=p.snapshot_generation and c.last_page=p.page_no)
        """).param("s",l.scope).param("r",l.claim.runId()).param("n",absolute).param("count",count).param("writer",l.generation)
        .param("pk",l.claim.partitionKey()).param("lease",l.claim.generation()).param("owner",l.claim.worker())
        .param("generation",generation).update()!=1)throw lost();
  }

  @Transactional public void startSnapshot(Lease l,VerticalSourceAdapter.Profile profile,String publication){
    startSnapshot(l,profile,publication,false);
  }
  private void startSnapshot(Lease l,VerticalSourceAdapter.Profile profile,String publication,boolean periodic){
    fence(l);
    var state=state(l);
    if(inFlight(l)!=0 || state.block!=null || snapshot(l).isPresent())throw lost();
    requireRev4(l);
    long generation=db.sql("""
      update ouf_ingestion.api_cursor set snapshot_generation=snapshot_generation+1 where scope_id=:s returning snapshot_generation
      """).param("s",l.scope).query(Long.class).single();
    db.sql("""
      insert into ouf_ingestion.api_snapshot(scope_id,generation,epoch,publication_ref,state,base_page,applied_page,delta_mode,recovery)
      select :s,:g,:epoch,:p,'READING',:n,:last,:mode,recovery_snapshot from ouf_ingestion.api_cursor where scope_id=:s
      """).param("s",l.scope).param("g",generation).param("epoch",profile.epoch()).param("p",publication)
      .param("n",state.confirmed).param("last",state.last).param("mode",profile.mode()).update();
    // C5 admits explicit tombstones only. Never synthesize ABSENCE pages for a periodic snapshot.
    if(periodic)return;
    db.sql("""
      insert into ouf_ingestion.api_snapshot_base(scope_id,generation,source_object_id,last_revision)
      select :s,:g,source_object_id,revision from (
        select distinct on (source_object_id) source_object_id,revision,outcome from (
          select e.source_object_id,e.revision,coalesce(e.rev4_outcome,e.outcome) as outcome,
            e.observation_epoch,d.sequence_no,
            first_value(e.observation_epoch) over(partition by e.source_object_id order by d.sequence_no desc) latest_epoch
          from ouf_ingestion.api_event e join ouf_ingestion.api_delivery d using(handoff_id)
          join ouf_ingestion.api_page p on p.scope_id=e.scope_id and p.page_no=d.sequence_no/1024
          where e.scope_id=:s and (p.confirmed_at is not null and p.page_no<=:n
            or p.cancelled and (p.position_mode in ('CURSOR','WATERMARK') or p.copy_id is not null))
            and coalesce(e.rev4_outcome,e.outcome) in ('APPLIED','REACTIVATED','RETIRED','REVISION_ADVANCED')
        ) ranked where observation_epoch=latest_epoch
        order by source_object_id,revision desc,sequence_no desc
      ) current where outcome in ('APPLIED','REACTIVATED')
      """).param("s",l.scope).param("g",generation).param("n",state.confirmed).update();
  }
  @Transactional public boolean stageSnapshot(Lease l,Snapshot snapshot,VerticalSourceAdapter.Page page,
      VerticalSourceAdapter.Profile profile,List<String> seen){
    return stageSnapshot(l,snapshot,page,profile,seen,false);
  }
  private boolean stageSnapshot(Lease l,Snapshot snapshot,VerticalSourceAdapter.Page page,
      VerticalSourceAdapter.Profile profile,List<String> seen,boolean journaled){
    fence(l);
    Snapshot current=snapshot(l).orElseThrow(VerticalCursorRepository::lost);
    if(!snapshot.equals(current) || !"READING".equals(snapshot.state))throw lost();
    var body=page.body();
    String id=VerticalSourceAdapter.required(body,"snapshotId"),at=VerticalSourceAdapter.required(body,"snapshotAt");
    java.time.OffsetDateTime.parse(at);
    String next=pageCursor(body,"SNAPSHOT",snapshot.cursor,page.copied()==null?profile.pageSize():page.copied().limit());
    if(!body.path("snapshotComplete").isBoolean() || body.path("snapshotComplete").booleanValue()!=(next==null)
        || snapshot.id!=null && (!snapshot.id.equals(id) || !snapshot.at.equals(at)))
      throw VerticalSourceAdapter.badPage();
    if(next!=null && body.hasNonNull("resume"))throw VerticalSourceAdapter.badPage();
    if(!journaled && !readSucceeded(l))return false;
    var s=state(l);
    insertPage(l,s.last+1,snapshot.cursor,next,page,snapshot.publication,"SNAPSHOT",snapshot.generation);
    if(snapshot.id==null)db.sql("""
      update ouf_ingestion.api_schema_notice n set target_page=:page,target_generation=:g,
        payload=case when :recovery then n.payload||jsonb_build_object('reason',
          case when n.publication_ref=:pub then 'SCHEMA_RETURNED' else 'REVISION_ACTIVATED' end) else n.payload end
      from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id and n.target_page is null
        and n.suspended_mode is not null and (:recovery or n.suspended_mode='SNAPSHOT' and n.frozen_epoch=c.epoch
          and :g>n.frozen_generation and jsonb_exists(n.payload,'reason'))
      """).param("s",l.scope).param("page",s.last+1).param("g",snapshot.generation).param("recovery",snapshot.recovery)
        .param("pub",snapshot.publication).update();
    remember(l,snapshot.generation,seen,journaled);
    db.sql("update ouf_ingestion.api_snapshot set snapshot_id=:id,snapshot_at=:at,cursor=:c where scope_id=:s and generation=:g")
      .param("s",l.scope).param("g",snapshot.generation).param("id",id).param("at",at).param("c",next).update();
    if(next==null)validateSnapshot(l,snapshot,page,profile,id,at);
    if(next==null && page.copied()!=null)copies.applied(l.scope);
    return true;
  }
  void remember(Lease l,long generation,List<String> seen,boolean journaled){
    if(seen.isEmpty())return;
    // The generation's primary key deduplicates across pages, including repeated held identities.
    int inserted=db.sql("""
      insert into ouf_ingestion.api_snapshot_seen(scope_id,generation,source_object_id)
      select :s,:g,x.id from unnest(cast(:ids as text[])) x(id) on conflict do nothing
      """).param("s",l.scope).param("g",generation).param("ids",seen.toArray(String[]::new)).update();
    if(!journaled && inserted!=seen.size())throw VerticalSourceAdapter.badPage();
  }

  private void validateSnapshot(Lease l,Snapshot snapshot,VerticalSourceAdapter.Page page,
      VerticalSourceAdapter.Profile profile,String id,String at){
    var resume=page.body().path("resume");
    if(!at.equals(VerticalSourceAdapter.required(resume,"snapshotAt")))throw VerticalSourceAdapter.badPage();
    String cursor="CURSOR".equals(profile.mode())?VerticalSourceAdapter.required(resume,"cursor"):null;
    String watermark="WATERMARK".equals(profile.mode())?VerticalSourceAdapter.required(resume.path("watermark"),"changedSince"):null;
    if(watermark!=null)java.time.OffsetDateTime.parse(watermark);
    var missing=db.sql("""
      select b.source_object_id,b.last_revision from ouf_ingestion.api_snapshot_base b
      where b.scope_id=:s and b.generation=:g and not exists(
        select 1 from ouf_ingestion.api_snapshot_seen v
        where v.scope_id=b.scope_id and v.generation=b.generation and v.source_object_id=b.source_object_id)
      order by b.source_object_id collate "C"
      """).param("s",l.scope).param("g",snapshot.generation)
      .query((rs,n)->List.of(rs.getString(1),Long.toString(rs.getLong(2)))).list();
    long active=db.sql("select count(*) from ouf_ingestion.api_snapshot_base where scope_id=:s and generation=:g")
      .param("s",l.scope).param("g",snapshot.generation).query(Long.class).single();
    String manifest=VerticalCanonicalJson.hash(json.valueToTree(List.of(snapshot.epoch,snapshot.generation,id,at,active,missing)));
    db.sql("""
      update ouf_ingestion.api_snapshot set state='VALIDATED',resume_cursor=:c,resume_watermark=cast(:w as timestamptz),
        manifest_sha256=:h,active_count=:a,missing_count=:m where scope_id=:s and generation=:g
      """).param("s",l.scope).param("g",snapshot.generation).param("c",cursor).param("w",watermark)
      .param("h",manifest).param("a",active).param("m",missing.size()).update();
    long number=state(l).last;
    for(int i=0;i<missing.size();i+=profile.pageSize()){
      var proofPage=json.createObjectNode();
      var items=proofPage.putArray("items");
      for(var object:missing.subList(i,Math.min(i+profile.pageSize(),missing.size())))items.addObject()
        .put("schema","ouf.absence-proof.v1").put("sourceObjectId",object.getFirst()).put("lastRevision",object.getLast())
        .put("snapshotId",id).put("generation",snapshot.generation).put("snapshotAt",at)
        .put("manifestSha256",manifest).put("op","ABSENCE");
      proofPage.put("hasMore",i+profile.pageSize()<missing.size());
      insertPage(l,++number,null,null,new VerticalSourceAdapter.Page(proofPage,page.version(),page.fields(),page.epoch(),null),
        snapshot.publication,"ABSENCE",snapshot.generation);
    }
    if(!missing.isEmpty() && (snapshot.recovery || 100L*missing.size()>=profile.massDeletionGuard()*active))
      block(l,"MASS_DELETION_GUARD");
  }
  @Transactional public void cancelSnapshot(Lease l){
    fence(l);
    var current=snapshot(l).orElseThrow(VerticalCursorRepository::lost);
    if(!"READING".equals(current.state))throw lost();
    db.sql("update ouf_ingestion.api_snapshot set state='CANCELLED' where scope_id=:s and generation=:g")
      .param("s",l.scope).param("g",current.generation).update();
    db.sql("update ouf_ingestion.api_page set cancelled=true where scope_id=:s and snapshot_generation=:g")
      .param("s",l.scope).param("g",current.generation).update();
    db.sql("update ouf_ingestion.api_cursor set resume_override=true where scope_id=:s")
      .param("s",l.scope).update();
  }
  // Copies of the source. See VerticalCopy for their states.
  private VerticalCopy.Settings copySettings(){
    return new VerticalCopy.Settings(copyEnabled,copyMaxBytes,copyReserveBytes,copyRetention);
  }
  public Optional<VerticalCopy.Copy> copy(Lease l){return copies.open(l.scope);}
  /** Turned off, the copy already begun still goes on to its end. */
  public boolean copying(Lease l){return copyEnabled || copies.open(l.scope).isPresent();}
  public boolean copyEnabled(){return copyEnabled;}
  @Transactional public boolean startCopy(Lease l,ExecutionBundle b,VerticalSourceAdapter.Profile p,String publication,String mode,
      String from,java.time.Instant since,int limit){
    fence(l);
    String contract=VerticalSourceAdapter.contract(b,p);
    if(copies.tooLarge(l.scope,l.claim.runId(),publication,contract,mode,from,since,limit,copyMaxBytes))
      transientFailure(l,"ING_API_COPY_TOO_LARGE",null);
    else if(!copies.start(l.scope,l.claim.runId(),publication,contract,VerticalSourceAdapter.approvedFields(b),
        mode,from,since,limit,copySettings()))transientFailure(l,"ING_API_COPY_SPACE",null);
    else return true;
    return false;
  }
  @Transactional public boolean resumeCopy(Lease l,VerticalCopy.Copy copy){
    if(copy.stored()<=copyMaxBytes)return true;
    fence(l);
    copies.oversized(copy);
    transientFailure(l,"ING_API_COPY_TOO_LARGE",null);
    return false;
  }
  @Transactional public VerticalCopy.Saved saveCopy(Lease l,VerticalCopy.Copy copy,VerticalSourceAdapter.Page page,
      VerticalSourceAdapter.Profile profile){
    fence(l);
    String next=pageCursor(page.body(),copy.mode(),copy.next(),copy.limit());
    if(page.body().hasNonNull("positionExpiresAt"))
      java.time.OffsetDateTime.parse(VerticalSourceAdapter.required(page.body(),"positionExpiresAt"));
    if("SNAPSHOT".equals(copy.mode()))checkSnapshotPage(page.body(),next,profile);
    var saved=copies.save(copy,page,next,copySettings());
    switch(saved){
      case TOO_LARGE -> transientFailure(l,"ING_API_COPY_TOO_LARGE",null);
      case NO_SPACE -> transientFailure(l,"ING_API_COPY_SPACE",null);
      case MORE, COMPLETE -> {if(!readSucceeded(l))throw lost();}
      case INCONSISTENT -> { /* The reader schedules a fresh download. */ }
    }
    return saved;
  }
  private static void checkSnapshotPage(JsonNode body,String next,VerticalSourceAdapter.Profile profile){
    String at=VerticalSourceAdapter.required(body,"snapshotAt");
    java.time.OffsetDateTime.parse(at);
    if(!body.path("snapshotComplete").isBoolean() || body.path("snapshotComplete").booleanValue()!=(next==null)
        || next!=null && body.hasNonNull("resume"))throw VerticalSourceAdapter.badPage();
    if(next!=null)return;
    var resume=body.path("resume");
    if(!at.equals(VerticalSourceAdapter.required(resume,"snapshotAt")))throw VerticalSourceAdapter.badPage();
    if("CURSOR".equals(profile.mode()))VerticalSourceAdapter.required(resume,"cursor");
    if("WATERMARK".equals(profile.mode()))
      java.time.OffsetDateTime.parse(VerticalSourceAdapter.required(resume.path("watermark"),"changedSince"));
  }
  public Optional<VerticalSourceAdapter.Page> copiedPage(VerticalCopy.Copy copy,VerticalSourceAdapter.Profile p,String from){
    return copies.page(copy,p.epoch(),from);
  }
  @Transactional public void abandonCopy(Lease l,String reason){fence(l);copies.abandon(l.scope,reason);}
  public int copyRestarts(Lease l){return copies.restarts(l.scope);}
  public boolean copiedSnapshot(Lease l,Snapshot snapshot){
    return db.sql("select exists(select 1 from ouf_ingestion.api_page where scope_id=:s and snapshot_generation=:g and copy_id is not null)")
      .param("s",l.scope).param("g",snapshot.generation).query(Boolean.class).single();
  }
  @Transactional public void adoptSnapshot(Lease l,Snapshot snapshot,String publication){
    fence(l);
    db.sql("update ouf_ingestion.api_snapshot set publication_ref=:p where scope_id=:s and generation=:g and state='VALIDATED'")
      .param("p",publication).param("s",l.scope).param("g",snapshot.generation).update();
  }
  /**
   * The pages not confirmed cannot be used any more: their copy is gone, or another publication approves other fields.
   * They stay as evidence of what was already delivered. The source is read again from the confirmed position.
   */
  @Transactional public void discardUnconfirmed(Lease l){
    fence(l);
    copies.abandon(l.scope,"CONTRACT_CHANGED");
    snapshot(l).ifPresent(current->{
      db.sql("update ouf_ingestion.api_snapshot set state='CANCELLED' where scope_id=:s and generation=:g")
        .param("s",l.scope).param("g",current.generation).update();
      db.sql("update ouf_ingestion.api_page set cancelled=true where scope_id=:s and snapshot_generation=:g")
        .param("s",l.scope).param("g",current.generation).update();
    });
    cancelUnconfirmedDelta(l);
    db.sql("update ouf_ingestion.api_cursor set resume_override=true where scope_id=:s").param("s",l.scope).update();
  }
  public List<UUID> withdrawnCopies(){return copies.withdrawn();}
  @Transactional public void withdrawCopies(UUID scope){copies.withdraw(scope);}
  @Transactional public int expireCopies(){return copies.expire(copySettings());}

  @Transactional public void advanceSnapshot(Lease l){
    fence(l);
    advance(l);
  }
  private void advanceSnapshot(Lease l,State s,Snapshot snapshot){
    long done=snapshot.applied;
    while(done<s.last && confirmPage(l,done+1))done++;
    if(done==snapshot.applied)return;
    db.sql("""
      update ouf_ingestion.api_snapshot set applied_page=:n,state=case when :complete then 'COMPLETE' else state end
      where scope_id=:s and generation=:g
      """).param("s",l.scope).param("g",snapshot.generation).param("n",done).param("complete",done==s.last).update();
    if(!snapshot.recovery)resolveNotice(l,done,snapshot.generation);
    if(done!=s.last)return;
    db.sql("""
      update ouf_ingestion.api_cursor c set confirmed_page=:n,confirmed_cursor=x.resume_cursor,resume_override=true,
        watermark_floor=x.resume_watermark,watermark_at=null,watermark_id=null,snapshot_completed_at=clock_timestamp(),
        recovery_snapshot=false
      from ouf_ingestion.api_snapshot x where x.scope_id=c.scope_id and c.scope_id=:s and x.generation=:g
      """).param("s",l.scope).param("g",snapshot.generation).param("n",done).update();
    if(snapshot.recovery)db.sql("""
      update ouf_ingestion.api_position_gap set snapshot_at=:at
      where scope_id=:s and generation=(select max(generation) from ouf_ingestion.api_position_gap where scope_id=:s)
        and snapshot_at is null
      """).param("s",l.scope).param("at",snapshot.at).update();
    if(snapshot.recovery)resolveNotice(l,done,snapshot.generation);
    resolveNotice(l,done);
  }
  @Transactional public void observe(Lease l,ExecutionBundle b,VerticalSourceAdapter.Page page,JsonNode fields){
    observe(l,b,page,new VerticalSourceAdapter.Schema(fields,null),null,null);
  }
  @Transactional public void observe(Lease l,ExecutionBundle b,VerticalSourceAdapter.Page page,
      VerticalSourceAdapter.Schema schema,SchemaSuspension suspension,Snapshot cancelledSnapshot){
    fence(l);
    if(cancelledSnapshot!=null)cancelSnapshot(l);
    boolean withinBudget=page.verificationFailure()==null?readSucceeded(l):!expireRead(l);
    if(!withinBudget && suspension==null)return;
    State s=state(l);
    UUID notice=s.notice==null?UUID.randomUUID():s.notice;
    String publication=CanonicalRecordPipeline.bundleRef(b);
    var observed=new LinkedHashMap<String,Object>();
    observed.put("schemaVersion",page.version());observed.put("fieldsSha256",page.fields());
    if(suspension!=null)observed.put("epoch",page.epoch());
    JsonNode fields=schema==null?null:schema.fields();
    var differences=new ArrayList<Map<String,Object>>();
    if(fields!=null){
      if(suspension==null)observed.put("fields",fields);
      else observed.put("fields",schemaFields(fields));
      differences.addAll(schemaDifferences(l,b,publication,schema,suspension!=null));
    }
    var profile=VerticalSourceAdapter.profile(b);
    String fingerprint=VerticalCanonicalJson.hash(json.valueToTree(suspension==null?Arrays.asList(page.version(),page.fields())
        :Arrays.asList(profile.collection(),page.epoch(),page.version(),page.fields())));
    var payload=new LinkedHashMap<String,Object>();
    payload.put("incidentKey","ingestion:"+l.tenant+":"+b.sourceId()+":"+notice);
    payload.put("state","OPEN");
    payload.put("collection",profile.collection());
    payload.put("publicationRef",publication);
    payload.put("expectedSchemaRef",b.configuration().get("sourceSchemaRef"));
    if(suspension!=null)payload.put("expectedSchemaVersion",profile.version());
    payload.put("observedSchemaRef","api-schema:"+l.scope+"/"+fingerprint);
    payload.put("previousFingerprint",profile.fields());
    payload.put("observedFingerprint",page.fields()==null?"unverified:"+fingerprint:page.fields());
    payload.put("classification",differences.isEmpty()?"UNKNOWN":
      differences.stream().allMatch(d->"ADDED".equals(d.get("change")))?"ADDITIVE":"BREAKING");
    payload.put("observedSchema",observed);
    payload.put("frozenCheckpointRef","api-position:"+l.scope+"/"+s.confirmed);
    payload.put("differences",differences);
    payload.put("observationPolls",1);
    if(b.configuration().get("publishedBundle") instanceof Map<?,?> published){
      if(published.get("createdFromOnboardingVersion") instanceof String parent)payload.put("parentVersionId",parent);
      if(suspension!=null && published.get("configurationHash") instanceof String hash)payload.put("configurationHash",hash);
      if(published.get("extractionProfile") instanceof Map<?,?> extraction && extraction.get("selection") instanceof Map<?,?> selection
          && selection.get("unitProfileRef") instanceof Map<?,?> unit)payload.put("unitProfileRef",unit);
    }
    db.sql("""
      with opening as (select cast(:body as jsonb)||jsonb_strip_nulls(jsonb_build_object('observedAt',statement_timestamp(),
        'positionExpiresAt',(select position_expires_at from ouf_ingestion.api_page where scope_id=:s and page_no=:n))) as doc)
      insert into ouf_ingestion.api_schema_notice(notice_id,producer_run,scope_id,publication_ref,frozen_page,frozen_cursor,resume_page,
        incident_key,open_payload,payload,observation_polls) select :id,:r,:s,:pub,:n,:c,:resume,:key,doc,doc,1 from opening
      on conflict(notice_id) do update set observation_polls=api_schema_notice.observation_polls+1,version=api_schema_notice.version+1,
        resume_page=greatest(api_schema_notice.resume_page,excluded.resume_page),
        payload=(case when api_schema_notice.payload->>'observedSchemaRef' is distinct from excluded.payload->>'observedSchemaRef'
            or excluded.payload#>'{observedSchema,fields}' is not null
          then api_schema_notice.payload||(excluded.payload - ARRAY['frozenCheckpointRef','positionExpiresAt','publicationRef',
            'expectedSchemaRef','expectedSchemaVersion','parentVersionId','unitProfileRef','previousFingerprint','configurationHash'])
          else api_schema_notice.payload end)
          - 'reason' || jsonb_build_object('state','UPDATE','observationPolls',api_schema_notice.observation_polls+1,'observedAt',clock_timestamp())
      """).param("id",notice).param("r",l.claim.runId()).param("s",l.scope).param("pub",publication).param("n",s.confirmed)
        .param("c",s.cursor).param("resume",s.last+1).param("key",payload.get("incidentKey")).param("body",encode(payload)).update();
    if(suspension!=null)db.sql("""
      update ouf_ingestion.api_schema_notice set frozen_epoch=coalesce(frozen_epoch,:epoch),
        frozen_generation=coalesce(frozen_generation,:generation), suspended_mode=coalesce(suspended_mode,:mode),
        suspended_cursor=case when suspended_mode is null then :cursor else suspended_cursor end,
        suspended_limit=coalesce(suspended_limit,:limit),
        frozen_changed_since=coalesce(frozen_changed_since,cast(:since as timestamptz)),target_page=null,target_generation=null
      where notice_id=:id
      """).param("id",notice).param("epoch",s.epoch).param("generation",cancelledSnapshot==null?0L:cancelledSnapshot.generation)
        .param("mode",suspension.mode).param("cursor",suspension.cursor).param("limit",suspension.limit)
        .param("since",suspension.changedSince==null?null:suspension.changedSince.toString()).update();
    db.sql("""
      update ouf_ingestion.api_cursor set block_code=case when :within then 'SCHEMA_CHANGED' else block_code end,notice_id=:id
      where scope_id=:s
      """).param("within",withinBudget).param("id",notice).param("s",l.scope).update();
    db.sql("""
      insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
      select :id,run_id,source_id,'COLLECTION','ERROR','ING_SCHEMA_CHANGED',:e,correlation_id
      from ouf_ingestion.ing_run where run_id=:r on conflict(issue_id) do nothing
      """).param("id",notice).param("r",l.claim.runId()).param("e","api-position:"+l.scope).update();
  }
  private List<Map<String,Object>> schemaFields(JsonNode fields){
    var projected=new ArrayList<Map<String,Object>>();
    fields.forEach(field->projected.add(Map.of("name",field.get("name").textValue(),"type",field.get("type").textValue(),
      "nullable",field.get("nullable").booleanValue())));
    return projected;
  }
  private List<Map<String,Object>> schemaDifferences(Lease l,ExecutionBundle b,String publication,
      VerticalSourceAdapter.Schema observed,boolean v4){
    var current=new TreeMap<String,JsonNode>();
    observed.fields().forEach(field->current.put(field.path("name").textValue(),field));
    var differences=new ArrayList<Map<String,Object>>();
    var baseline=v4?db.sql("""
      select schema_fields::text,schema_geometry::text from ouf_ingestion.api_page
      where scope_id=:s and publication_ref=:pub and jsonb_typeof(schema_fields)='array'
      order by page_no desc limit 1
      """).param("s",l.scope).param("pub",publication).query((rs,n)->
        new VerticalSourceAdapter.Schema(decodeSchema(rs.getString(1)),decodeSchema(rs.getString(2)))).optional():Optional.<VerticalSourceAdapter.Schema>empty();
    if(baseline.isEmpty()){
      if(!(b.configuration().get("expectedFieldNames") instanceof List<?> projected))return differences;
      var expected=new LinkedHashSet<String>();
      for(Object name:projected)if(name instanceof String field)expected.add(field);
      expected.stream().filter(field->!current.containsKey(field))
        .forEach(field->differences.add(Map.of("field",field,"change","REMOVED")));
      if(v4 && !expected.isEmpty() && expected.size()==projected.size())
        current.keySet().stream().filter(field->!expected.contains(field))
          .forEach(field->differences.add(Map.of("field",field,"change","ADDED")));
      return v4?differences.stream().limit(100).toList():differences;
    }
    var previous=new TreeMap<String,JsonNode>();
    baseline.get().fields().forEach(field->previous.put(field.path("name").textValue(),field));
    previous.forEach((name,field)->{
      if(!current.containsKey(name))differences.add(Map.of("field",name,"change","REMOVED"));
      else{
        var next=current.get(name);
        if(!field.path("type").equals(next.path("type")))differences.add(Map.of("field",name,"change","TYPE_CHANGED"));
        if(!field.path("nullable").equals(next.path("nullable")))differences.add(Map.of("field",name,"change","NULLABILITY_CHANGED"));
      }
    });
    current.keySet().stream().filter(name->!previous.containsKey(name))
      .forEach(name->differences.add(Map.of("field",name,"change","ADDED")));
    if(observed.key()!=null && observed.key().isArray() && b.configuration().get("identityFields") instanceof List<?> keys
        && !observed.key().equals(json.valueToTree(keys)))differences.add(Map.of("field","id","change","KEY_CHANGED"));
    var geometry=baseline.get().geometry();
    if(geometry!=null && !geometry.isNull() && !geometry.equals(observed.geometry()))
      differences.add(Map.of("field",geometry.path("field").asText("geometry"),"change","GEOMETRY_CHANGED"));
    return differences.stream().limit(100).toList();
  }
  boolean needsSchemaEvidence(UUID notice,VerticalSourceAdapter.Page page){
    if(notice==null)return true;
    return db.sql("""
      select payload#>'{observedSchema,fields}' is null
        or payload#>>'{observedSchema,schemaVersion}' is distinct from :version
        or payload#>>'{observedSchema,fieldsSha256}' is distinct from :fields
      from ouf_ingestion.api_schema_notice where notice_id=:id
      """).param("id",notice).param("version",page.version()).param("fields",page.fields()).query(Boolean.class).single();
  }
  @Transactional public boolean schemaReturned(Lease l,ExecutionBundle b,String publication,VerticalSourceAdapter.Profile profile){
    fence(l);if(!readSucceeded(l))return false;
    boolean reread=schemaSuspension(l).isPresent();
    String reason=null;
    if(reread || schemaChangeEnabled){
      reason=schemaResumeReason(l,b,publication,profile);
      if(reason==null)return false;
    }
    db.sql("""
      update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('reason',
        coalesce(cast(:reason as text),case when n.publication_ref=:pub then 'SCHEMA_RETURNED' else 'REVISION_ACTIVATED' end),
        'state','UPDATE','observationPolls',n.observation_polls+case when n.suspended_mode is not null then 1 else 0 end,
        'observedAt',clock_timestamp()) || case when n.suspended_mode is not null
          then jsonb_build_object('resumePublicationRef',cast(:pub as text)) else '{}'::jsonb end,
        target_page=null,target_generation=null,
        observation_polls=observation_polls+case when suspended_mode is not null then 1 else 0 end,
        version=version+case when suspended_mode is not null then 1 else 0 end
      from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id
      """).param("s",l.scope).param("pub",publication).param("reason",reason).update();
    if(reread)cancelUnconfirmedDelta(l);
    db.sql("update ouf_ingestion.api_cursor set block_code=null,resume_override=resume_override or :replay where scope_id=:s and block_code='SCHEMA_CHANGED'")
      .param("s",l.scope).param("replay",reread).update();
    if(!reread)advance(l);
    return true;
  }
  private String schemaResumeReason(Lease l,ExecutionBundle b,String publication,VerticalSourceAdapter.Profile profile){
    var notice=db.sql("""
      select n.payload::text from ouf_ingestion.api_cursor c join ouf_ingestion.api_schema_notice n using(notice_id)
      where c.scope_id=:s
      """).param("s",l.scope).query(String.class).single();
    var evidence=decodeSchema(notice);
    if(publication.equals(evidence.path("publicationRef").textValue())){
      return (!evidence.has("expectedSchemaVersion") || profile.version().equals(evidence.path("expectedSchemaVersion").textValue()))
          && profile.fields().equals(evidence.path("previousFingerprint").textValue())?"SCHEMA_RETURNED":null;
    }
    // The verified publication must bind the corrective activation to this comparison.
    if(!(b.configuration().get("publishedBundle") instanceof Map<?,?> published)
        || !(published.get("schemaChangeActivation") instanceof Map<?,?> approval))return null;
    for(String field:List.of("incidentKey","parentVersionId","observedSchemaRef")){
      String expected=evidence.path(field).textValue();
      if(expected==null || !expected.equals(approval.get(field)))return null;
    }
    var observed=evidence.path("observedSchema");
    return profile.version().equals(observed.path("schemaVersion").textValue())
        && profile.fields().equals(observed.path("fieldsSha256").textValue())
        && profile.epoch().equals(observed.path("epoch").textValue())?"REVISION_ACTIVATED":null;
  }
  private void cancelUnconfirmedDelta(Lease l){
    db.sql("""
      update ouf_ingestion.api_page p set cancelled=true from ouf_ingestion.api_cursor c
      where c.scope_id=:s and c.scope_id=p.scope_id and p.page_no>c.confirmed_page and not p.cancelled
        and p.position_mode in ('CURSOR','WATERMARK')
      """).param("s",l.scope).update();
  }
  private void resolveNotice(Lease l,long page){
    resolveNotice(l,page,null);
  }
  private void resolveNotice(Lease l,long page,Long generation){
    int changed=db.sql("""
      update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('state','RESOLVED','observedAt',clock_timestamp(),
        'confirmedCheckpointRef','api-position:'||c.scope_id||'/'||coalesce(n.target_page,:n),
        'reason',coalesce(n.payload->>'reason','SCHEMA_RETURNED')),version=version+1
      from ouf_ingestion.api_cursor c where c.scope_id=:s and c.notice_id=n.notice_id
        and (n.suspended_mode is null and cast(:g as bigint) is null and n.resume_page<=:n
          or n.target_page<=:n and n.target_generation is not distinct from cast(:g as bigint)
          and exists(select 1 from ouf_ingestion.api_page p where p.scope_id=c.scope_id and p.page_no=n.target_page
            and p.confirmed_at is not null and not p.cancelled))
      """).param("s",l.scope).param("n",page).param("g",generation).update();
    if(changed==1){
      db.sql("""
        update ouf_ingestion.runtime_issue i set status='RESOLVED',resolved_at=clock_timestamp(),
          resolution_reason='SOURCE_POSITION_CONFIRMED',lock_version=lock_version+1
        from ouf_ingestion.api_cursor c where c.scope_id=:s and c.notice_id=i.issue_id and i.status='OPEN'
        """).param("s",l.scope).update();
      db.sql("update ouf_ingestion.api_cursor set notice_id=null where scope_id=:s").param("s",l.scope).update();
    }
  }
  private byte[] bytes(Object o){try{return json.writeValueAsBytes(o);}catch(Exception e){throw VerticalSourceAdapter.badPage();}}
  private String encode(Object o){return new String(bytes(o),java.nio.charset.StandardCharsets.UTF_8);}
}
