package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class VerticalCursorRepository {
  private final JdbcClient db;
  private final DurablePipelineRepository durable;
  private final QuarantineService quarantine;
  private final RunExecutionRepository runs;
  private final ObjectMapper json;
  public VerticalCursorRepository(JdbcClient db,DurablePipelineRepository durable,QuarantineService quarantine,ObjectMapper json,RunExecutionRepository runs){
    this.runs=runs;this.db=db;this.durable=durable;this.quarantine=quarantine;this.json=json;
  }
  record Lease(UUID scope,String tenant,long generation,RunExecutionRepository.Claim claim){}
  record State(long confirmed,long last,String cursor,String tail,String epoch,String binding,String block,UUID notice){}
  record Page(long number,UUID run,String publication,int index,int size,boolean more,byte[] body,String version,String fields,VerticalSourceAdapter.Schema schema){}
  record Pending(String wire,UUID run,long sequence,String receipt,boolean supersededPublication,int attempts){}
  enum MissingDelivery { DEFERRED, READER_PAUSED, OWNER_PAUSED }
  private record Original(String handoff,String digest){}
  record Admission(VerticalCursorRepository repository,Lease lease,Page page,int index,
      VerticalSourceAdapter.Event event,JsonNode item,Duration retention){}

  private static IllegalStateException lost(){return new IllegalStateException("ING_PARTITION_LEASE_LOST");}
  @Transactional public Optional<Lease> acquire(RunExecutionRepository.Claim claim,ExecutionBundle b,VerticalSourceAdapter.Profile p){
    RunRecoveryBudget.requireCurrent(db,claim);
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
        (select lease_until from ouf_ingestion.ing_partition where run_id=:r and partition_key=:pk)
      where tenant_id=:t and source_id=:s and collection=:c
        and (recovery_session is null or exists(select 1 from ouf_ingestion.run_recovery_session g
          where g.session_id=api_cursor.recovery_session and g.run_id=:r and g.state='ACTIVE' and g.deadline_at>clock_timestamp()))
        and not exists(select 1 from ouf_ingestion.api_page p where p.scope_id=api_cursor.scope_id and p.quarantine_id is not null
          and p.page_no=api_cursor.last_page and p.item_run<>:r and api_cursor.block_code is null)
        and (writer_run is null or lease_until<=clock_timestamp())
      returning scope_id,generation
      """).param("r",claim.runId()).param("pk",claim.partitionKey()).param("t",tenant).param("s",b.sourceId()).param("c",p.collection())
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
      select confirmed_page,last_page,confirmed_cursor,p.next_cursor,c.epoch,c.binding_ref,block_code,notice_id
      from ouf_ingestion.api_cursor c left join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page
      where c.scope_id=:s
      """).param("s",l.scope).query((rs,n)->new State(rs.getLong(1),rs.getLong(2),rs.getString(3),rs.getString(4),
        rs.getString(5),rs.getString(6),rs.getString(7),rs.getObject(8,UUID.class))).single();
  }
  public Optional<Page> tail(Lease l,long page){
    return db.sql("""
      select page_no,run_id,publication_ref,next_index,item_count,has_more,page_body,rendered_schema,fields_sha256,
        schema_fields::text,schema_geometry::text
      from ouf_ingestion.api_page where scope_id=:s and page_no=:n
      """).param("s",l.scope).param("n",page).query((rs,n)->new Page(rs.getLong(1),rs.getObject(2,UUID.class),
        rs.getString(3),rs.getInt(4),rs.getInt(5),rs.getBoolean(6),rs.getBytes(7),rs.getString(8),rs.getString(9),
        new VerticalSourceAdapter.Schema(decodeSchema(rs.getString(10)),decodeSchema(rs.getString(11))))).optional();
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
    db.sql("update ouf_ingestion.api_cursor set block_code=:c,incident_id=coalesce(notice_id,incident_id,:id) where scope_id=:s")
      .param("c",reason).param("s",l.scope).param("id",UUID.randomUUID()).update();
    if(Set.of("POSITION_LOST","SOURCE_EPOCH_CHANGED").contains(reason)){
      // §8: an open schema notice stays open and now reports the lost position.
      db.sql("""
        update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('state','UPDATE',
          'positionState',cast(:c as text),'gapFromCheckpointRef',n.payload->>'frozenCheckpointRef',
          'observedAt',clock_timestamp()),version=n.version+1
        from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id
        """).param("c",reason).param("s",l.scope).update();
    }
    issue(l,reason);
  }
  /** §14: UDP answered 404 for a delivered handoff. The same envelope goes out again within the delivery budget. */
  @Transactional public void redeliver(Lease l,String handoff){
    fence(l);
    db.sql("""
      update ouf_ingestion.api_delivery d set receipt_ref=null,retry_at=clock_timestamp(),
        owner_run=case when owner.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS') then :r else owner.run_id end
      from ouf_ingestion.api_event e,ouf_ingestion.ing_run owner where d.owner_run=owner.run_id and e.handoff_id=d.handoff_id and e.scope_id=:s and d.handoff_id=:h
        and d.receipt_ref is not null and d.stop_code is null and e.outcome is null
      """).param("s",l.scope).param("h",handoff).param("r",l.claim.runId()).update();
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
  @Transactional public boolean beginRead(Lease l){
    fence(l);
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
    long delay=RetryPolicy.delay(attempts,0,wait);
    db.sql("""
      update ouf_ingestion.api_cursor set retry_run=:r,retry_at=case when :d>3155760000 then 'infinity'::timestamptz
      else clock_timestamp()+:d*interval '1 second' end,incident_id=coalesce(incident_id,:i),
      block_code=case when retry_attempts>=retry_limit or :d>=extract(epoch from retry_started_at+retry_seconds*interval '1 second'-clock_timestamp())
      then 'RETRY_EXHAUSTED' else block_code end
      where scope_id=:s
      """).param("d",delay).param("r",l.claim.runId()).param("i",UUID.randomUUID()).param("s",l.scope).update();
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
      where scope_id=:s and retry_started_at+retry_seconds*interval '1 second'<=clock_timestamp()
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
      update ouf_ingestion.api_cursor set retry_attempts=0,retry_started_at=null,retry_at=null,retry_run=null,incident_id=null,
        exhausted_run=null,recovery_session=null,retry_limit=128,retry_seconds=86400
      where scope_id=:s and retry_started_at is not null
      """).param("s",l.scope).update();
    if(changed!=1)throw new IllegalStateException("ING_RECOVERY_BUDGET_EXHAUSTED");
    return true;
  }
  @Transactional public boolean completeRead(Lease l){fence(l);return readSucceeded(l);}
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
    fence(l);
    var body=page.body();
    String next=VerticalSourceAdapter.required(body,"next");
    if(!body.path("hasMore").isBoolean() || !body.path("items").isArray() || body.get("items").size()>limit
        || next.equals(from) && (body.get("hasMore").booleanValue() || !body.get("items").isEmpty()))
      throw VerticalSourceAdapter.badPage();
    if(body.hasNonNull("positionExpiresAt")){
      try{java.time.OffsetDateTime.parse(VerticalSourceAdapter.required(body,"positionExpiresAt"));}
      catch(java.time.DateTimeException invalid){throw VerticalSourceAdapter.badPage();}
    }
    var s=state(l);
    if(s.block!=null || !Objects.equals(from,s.tail))throw lost();
    if(!readSucceeded(l))return false;
    db.sql("""
      insert into ouf_ingestion.api_page(scope_id,page_no,run_id,publication_ref,from_cursor,next_cursor,has_more,item_count,page_body,
        position_expires_at,rendered_schema,fields_sha256,schema_fields,schema_geometry)
      values(:s,:n,:r,:pub,:f,:next,:m,:i,:body,cast(:expires as timestamptz),:version,:fields,cast(:schema as jsonb),cast(:geometry as jsonb))
      """).param("s",l.scope).param("n",s.last+1).param("r",l.claim.runId()).param("pub",publication).param("f",from)
        .param("version",page.version()).param("fields",page.fields())
        .param("next",next).param("m",body.get("hasMore").booleanValue()).param("i",body.get("items").size())
        .param("schema",encode(page.schema()==null?null:page.schema().fields()))
        .param("geometry",encode(page.schema()==null?null:page.schema().geometry()))
        .param("body",bytes(body)).param("expires",body.path("positionExpiresAt").textValue()).update();
    db.sql("update ouf_ingestion.api_cursor set last_page=last_page+1 where scope_id=:s").param("s",l.scope).update();
    advance(l);
    return true;
  }
  // R2 and R4 span publications when the rendering is the same.
  @Transactional public boolean previouslySeen(Admission a){
    fence(a.lease);
    var e=a.event;
    var existing=db.sql("""
      select handoff_id,item_sha256 from ouf_ingestion.api_event where scope_id=:s and source_object_id=:id
        and revision=:r and rendered_schema=:v order by handoff_id limit 1
      """).param("s",a.lease.scope).param("id",e.id()).param("r",e.revision())
        .param("v",e.version()).query((rs,n)->new Original(rs.getString(1),rs.getString(2))).optional();
    if(existing.isEmpty())return false;
    var original=existing.get();
    if(!e.digest().equals(original.digest)){
      reject(a.lease,a.page,a.index,e.id(),"EVENT_CONFLICT",original.handoff);return true;
    }
    occurrence(a,original.handoff);
    advance(a.lease);
    return true;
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
    return durable.beginLakeWrite(command,effect,hash);
  }
  @Transactional public void admit(Admission a,DurablePipelineRepository.StageCommand c,UUID attempt,UUID lineage,UUID outbox){
    fence(a.lease);
    if(state(a.lease).block!=null)throw lost();
    durable.stageVerticalHistory(c,attempt,lineage);
    db.sql("""
      insert into ouf_ingestion.api_event(handoff_id,scope_id,source_object_id,revision,publication_ref,
        rendered_schema,item_sha256,lineage_id,first_envelope,retain_until)
      values(:h,:s,:id,:r,:pub,:v,:digest,:o,cast(:body as jsonb),clock_timestamp()+:keep*interval '1 second')
      """).param("h",a.event.wireId()).param("s",a.lease.scope).param("id",a.event.id()).param("r",a.event.revision())
        .param("pub",c.bundleRef()).param("v",a.event.version())
        .param("digest",a.event.digest()).param("o",lineage).param("body",encode(c.payload()))
        .param("keep",RetryPolicy.seconds(a.retention)).update();
    db.sql("insert into ouf_ingestion.api_delivery(handoff_id,local_id,run_id,owner_run,sequence_no) values(:h,:id,:r,:r,:n)")
      .param("h",a.event.wireId()).param("id",outbox).param("r",c.runId()).param("n",c.sequenceNo()).update();
    occurrence(a,a.event.wireId());
    fence(a.lease);
  }
  private void occurrence(Admission a,String original){
    db.sql("""
      insert into ouf_ingestion.api_occurrence(scope_id,page_no,item_index,original_handoff,quarantine_id)
      select scope_id,page_no,next_index,:h,quarantine_id from ouf_ingestion.api_page
      where scope_id=:s and page_no=:n and next_index=:i
      """).param("s",a.lease.scope).param("n",a.page.number).param("i",a.index).param("h",original).update();
    int advanced=db.sql("""
      update ouf_ingestion.api_page set next_index=next_index+1,item_run=null,quarantine_id=null,quarantine_index=null where scope_id=:s and page_no=:n and next_index=:i
      """).param("s",a.lease.scope).param("n",a.page.number).param("i",a.index).update();
    if(advanced!=1)throw lost();
    resolveQuarantine(a.lease,original);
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
        where o.scope_id=:s and o.original_handoff=:h and e.outcome<>'CONFLICT'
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
        join ouf_ingestion.ing_run r on r.run_id=d.owner_run where e.scope_id=:s and r.state='DRAINING'
          and d.receipt_ref is null and (r.publication_id<>(select publication_id from ouf_ingestion.ing_run where run_id=:r)
            or exists(select 1 from ouf_ingestion.api_cursor c where c.scope_id=e.scope_id and c.notice_id is not null)))
      """).param("s",l.scope).param("r",l.claim.runId()).query(Boolean.class).single();
  }
  public List<Pending> pending(Lease l){
    return db.sql("""
      select e.handoff_id,d.run_id,d.sequence_no,d.receipt_ref,original.publication_id<>reader.publication_id,d.attempts
      from ouf_ingestion.api_event e join ouf_ingestion.api_delivery d using(handoff_id)
      join ouf_ingestion.api_cursor c on c.scope_id=e.scope_id
      join ouf_ingestion.ing_run original on original.run_id=d.run_id
      join ouf_ingestion.ing_run reader on reader.run_id=:r
      where e.scope_id=:s and e.outcome is null and (d.receipt_ref is not null or original.publication_id<>reader.publication_id)
      order by (d.sequence_no>c.outcome_after) desc,d.sequence_no limit 100
      """).param("s",l.scope).param("r",l.claim.runId()).query((rs,n)->new Pending(rs.getString(1),rs.getObject(2,UUID.class),
          rs.getLong(3),rs.getString(4),rs.getBoolean(5),rs.getInt(6))).list();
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
    fence(l);
    int changed=db.sql("update ouf_ingestion.api_event set outcome=:o where scope_id=:s and handoff_id=:h and (outcome is null or outcome=:o)")
      .param("s",l.scope).param("h",handoff).param("o",outcome.name()).update();
    if(changed!=1)throw new IllegalStateException("ING_API_OUTCOME_DIVERGED");
    if(outcome==RuntimePorts.UdpOutcomePort.Outcome.CONFLICT)block(l,"EVENT_CONFLICT");
    else {resolveQuarantine(l,handoff);advance(l);}
  }
  private void advance(Lease l){
    var s=state(l);
    if(s.block!=null)return;
    for(long page=s.confirmed+1;page<=s.last;page++){
      var done=db.sql("""
        update ouf_ingestion.api_page p set confirmed_at=clock_timestamp()
        where scope_id=:s and page_no=:n and next_index=item_count and not exists(
          select 1 from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
          where o.scope_id=p.scope_id and o.page_no=p.page_no and (e.outcome is null or e.outcome='CONFLICT'))
        returning next_cursor
        """).param("s",l.scope).param("n",page).query(String.class).optional();
      if(done.isEmpty())break;
      db.sql("update ouf_ingestion.api_cursor set confirmed_page=:n,confirmed_cursor=:c where scope_id=:s")
        .param("s",l.scope).param("n",page).param("c",done.get()).update();
      resolveNotice(l,page);
    }
  }
  @Transactional public void observe(Lease l,ExecutionBundle b,VerticalSourceAdapter.Page page,JsonNode fields){
    fence(l);if(!readSucceeded(l))return;
    State s=state(l);
    UUID notice=s.notice==null?UUID.randomUUID():s.notice;
    String publication=CanonicalRecordPipeline.bundleRef(b);
    var observed=new LinkedHashMap<String,Object>();
    observed.put("schemaVersion",page.version());observed.put("fieldsSha256",page.fields());
    var differences=new ArrayList<Map<String,Object>>();
    if(fields!=null){
      observed.put("fields",fields);
      Set<String> names=new HashSet<>();fields.forEach(f->names.add(f.get("name").asText()));
      if(b.configuration().get("expectedFieldNames") instanceof List<?> projected)
        for(Object name:projected)if(!names.contains(name))differences.add(Map.of("field",name,"change","REMOVED"));
    }
    var profile=VerticalSourceAdapter.profile(b);
    String fingerprint=VerticalCanonicalJson.hash(json.valueToTree(Arrays.asList(page.version(),page.fields())));
    var payload=new LinkedHashMap<String,Object>();
    payload.put("incidentKey","ingestion:"+l.tenant+":"+b.sourceId()+":"+notice);
    payload.put("state","OPEN");
    payload.put("collection",profile.collection());
    payload.put("publicationRef",publication);
    payload.put("expectedSchemaRef",b.configuration().get("sourceSchemaRef"));
    payload.put("observedSchemaRef","api-schema:"+l.scope+"/"+fingerprint);
    payload.put("previousFingerprint",profile.fields());
    payload.put("observedFingerprint",page.fields()==null?"unverified:"+fingerprint:page.fields());
    payload.put("classification",differences.isEmpty()?"UNKNOWN":"BREAKING");
    payload.put("observedSchema",observed);
    payload.put("frozenCheckpointRef","api-position:"+l.scope+"/"+s.confirmed);
    payload.put("differences",differences);
    payload.put("observationPolls",1);
    if(b.configuration().get("publishedBundle") instanceof Map<?,?> published){
      if(published.get("createdFromOnboardingVersion") instanceof String parent)payload.put("parentVersionId",parent);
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
          then api_schema_notice.payload||(excluded.payload - ARRAY['frozenCheckpointRef','positionExpiresAt'])
          else api_schema_notice.payload end)
          - 'reason' || jsonb_build_object('state','UPDATE','observationPolls',api_schema_notice.observation_polls+1,'observedAt',clock_timestamp())
      """).param("id",notice).param("r",l.claim.runId()).param("s",l.scope).param("pub",publication).param("n",s.confirmed)
        .param("c",s.cursor).param("resume",s.last+1).param("key",payload.get("incidentKey")).param("body",encode(payload)).update();
    db.sql("update ouf_ingestion.api_cursor set block_code='SCHEMA_CHANGED',notice_id=:id where scope_id=:s")
      .param("id",notice).param("s",l.scope).update();
    db.sql("""
      insert into ouf_ingestion.runtime_issue(issue_id,run_id,source_id,type_code,severity,issue_code,evidence_ref,correlation_id)
      select :id,run_id,source_id,'COLLECTION','ERROR','ING_SCHEMA_CHANGED',:e,correlation_id
      from ouf_ingestion.ing_run where run_id=:r on conflict(issue_id) do nothing
      """).param("id",notice).param("r",l.claim.runId()).param("e","api-position:"+l.scope).update();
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
  @Transactional public boolean schemaReturned(Lease l,String publication){
    fence(l);if(!readSucceeded(l))return false;
    db.sql("""
      update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('reason',
        case when n.publication_ref=:pub then 'SCHEMA_RETURNED' else 'REVISION_ACTIVATED' end)
      from ouf_ingestion.api_cursor c where c.scope_id=:s and n.notice_id=c.notice_id
      """).param("s",l.scope).param("pub",publication).update();
    db.sql("update ouf_ingestion.api_cursor set block_code=null where scope_id=:s and block_code='SCHEMA_CHANGED'").param("s",l.scope).update();
    advance(l);
    return true;
  }
  private void resolveNotice(Lease l,long page){
    int changed=db.sql("""
      update ouf_ingestion.api_schema_notice n set payload=n.payload||jsonb_build_object('state','RESOLVED','observedAt',clock_timestamp()),version=version+1
      from ouf_ingestion.api_cursor c where c.scope_id=:s and c.notice_id=n.notice_id and n.resume_page<=:n
      """).param("s",l.scope).param("n",page).update();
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
