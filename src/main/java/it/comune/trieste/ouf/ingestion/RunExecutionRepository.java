package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import static it.comune.trieste.ouf.ingestion.RecoveryPredicates.*;

@Repository
public class RunExecutionRepository {
  private final JdbcClient sql;private final ObjectMapper json;
  public RunExecutionRepository(JdbcClient sql,ObjectMapper json){this.sql=sql;this.json=json;}
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.publication-checksums:}")
  private String mappingChecksums="";
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-v1-enabled:false}")
  private boolean codelists;
  private PeriodicProfile periodicProfile=PeriodicProfile.empty();
  @org.springframework.beans.factory.annotation.Autowired
  void configurePeriodic(PeriodicProfile profile){periodicProfile=profile;}
  private String reserved(){
    return String.join(",",MappingReservation.checksums(mappingChecksums));
  }
  boolean legacyReserved(UUID run,ExecutionBundle snapshot){
    return MappingReservation.reserved(mappingChecksums,snapshot.checksum()) || sql.sql("""
        select ouf_ingestion.periodic_reserved(tenant_id,source_id,:checksum)
          or (tenant_id=:tenant and jsonb_exists(cast(:sources as jsonb),source_id))
        from ouf_ingestion.ing_run where run_id=:run
        """).param("checksum",snapshot.checksum()).param("tenant",periodicProfile.tenant())
        .param("sources",periodicProfile.assignments()).param("run",run).query(Boolean.class).single();
  }
  // Only an already activated snapshot may acquire these leases.
  Claim claimLot(UUID run,String partition,String worker,ExecutionBundle bundle){
    return claimLot(run,partition,worker,bundle,false);
  }
  Claim claimLot(UUID run,String partition,String worker,ExecutionBundle bundle,boolean periodic){
    if(periodic)PeriodicScheduleRepository.enableWorker(sql);
    else RunStateRepository.enableTimeZeroWorker(sql);
    String pressure=sql.sql("select ouf_ingestion.refresh_pressure_state()").query(String.class).single();
    if(Set.of("HARD_PRESSURE","RECOVERY").contains(pressure))throw new LotRuntime.Transient(null);
    return sql.sql("""
        update ouf_ingestion.ing_partition p set lease_owner=:w,lease_generation=p.lease_generation+1,
          batch_started_at=clock_timestamp(),lease_until=clock_timestamp()+interval '2 minutes'
        from ouf_ingestion.ing_run r
        where p.run_id=r.run_id and r.run_id=:r and p.partition_key=:pk and %s
          and r.phase='FULL_SNAPSHOT' and r.bundle_checksum=:checksum and r.source_id=:source
          and ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum)=:periodic
          and (p.lease_until is null or p.lease_until<=clock_timestamp())
          and p.retry_at is null and p.retry_started_at is null and not %s
          and not exists(select 1 from ouf_ingestion.source_health sh where sh.source_id=r.source_id
            and greatest(sh.circuit_open_until,sh.retry_not_before)>clock_timestamp())
          and not exists(select 1 from ouf_ingestion.ing_partition other where other.run_id=r.run_id
            and other.partition_key<>:pk)
        returning p.lease_generation
        """.formatted(ACQUISITION_LANE,PENDING_LAKE_WRITE))
        .param("periodic",periodic).param("w",worker).param("r",run).param("pk",partition).param("checksum",bundle.checksum())
        .param("source",bundle.sourceId()).query((rs,n)->new Claim(run,partition,Map.of(),rs.getLong(1),worker))
        .optional().orElseThrow(()->new IllegalStateException("ING_PARTITION_UNAVAILABLE"));
  }
  void renewLot(Claim claim){
    RunRecoveryBudget.requireCurrent(sql,claim);
    int renewed=sql.sql("""
        update ouf_ingestion.ing_partition set lease_until=clock_timestamp()+interval '2 minutes'
        where run_id=:r and partition_key=:pk and lease_owner=:w and lease_generation=:g
          and lease_until>clock_timestamp() and state='RUNNING' and retry_started_at is null and retry_at is null
        """).param("r",claim.runId()).param("pk",claim.partitionKey()).param("w",claim.worker())
        .param("g",claim.generation()).update();
    if(renewed!=1)throw new IllegalStateException("ING_PARTITION_LEASE_LOST");
  }
  @Transactional public Optional<Claim> claim(String worker,Duration lease){
    RunStateRepository.enableTimeZeroWorker(sql);
    String pressure=sql.sql("select ouf_ingestion.refresh_pressure_state()").query(String.class).single();
    record Taken(Claim claim,boolean afterFailure) {}
    var taken=sql.sql("""
      with candidate as (
        select p.run_id,p.partition_key,r.publication_id,
               p.lease_owner is not null and p.retry_started_at is not null reclaiming,
               p.lease_owner is not null crashed
        from ouf_ingestion.ing_partition p join ouf_ingestion.ing_run r using(run_id)
        left join ouf_ingestion.source_health sh on sh.source_id=r.source_id
        where %s and (p.retry_at is null or %s<=clock_timestamp())
          and not coalesce(r.bundle_checksum=any(string_to_array(:reserved,',')),false)
          and not ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum)
          and not (r.tenant_id=:periodic_tenant and jsonb_exists(cast(:periodic_sources as jsonb),r.source_id))
          and not exists(select 1 from ouf_ingestion.api_cursor c where c.retry_run=r.run_id
            and c.block_code is distinct from 'RETRY_EXHAUSTED' and c.retry_at>clock_timestamp()
            and %s
            and not exists(select 1 from ouf_ingestion.run_recovery_session g where g.session_id=c.recovery_session
              and (g.deadline_at<=clock_timestamp() or g.attempts>=g.max_attempts)))
          and (p.retry_started_at is null or p.retry_started_at+interval '24 hours'<=clock_timestamp()
            or not exists(select 1 from ouf_ingestion.ing_schedule s where %s and not (%s)))
          and (p.lease_until is null or p.lease_until<clock_timestamp())
          and (not exists(select 1 from ouf_ingestion.run_recovery_session s where s.run_id=p.run_id)
            or not exists(select 1 from ouf_ingestion.ing_partition busy where busy.run_id=p.run_id and busy.lease_until>clock_timestamp()))
          and (:pressure not in ('HARD_PRESSURE','RECOVERY') or r.phase='DELTA')
        order by case when r.phase='DELTA' then 0 else 1 end,r.created_at,p.partition_key for update of p skip locked limit 1
      )
      update ouf_ingestion.ing_partition p set batch_started_at=clock_timestamp(),
        retry_at=case when c.reclaiming then coalesce(p.retry_at,clock_timestamp()) else p.retry_at end,
        lease_owner=:w,
        lease_until=clock_timestamp()+(:ms*interval '1 millisecond'),lease_generation=lease_generation+1
      from candidate c where p.run_id=c.run_id and p.partition_key=c.partition_key
      returning p.run_id,p.partition_key,p.checkpoint_json::text,p.lease_generation,
                c.publication_id is not null and (p.retry_at is not null or exists(
                  select 1 from ouf_ingestion.api_cursor a where a.retry_run=p.run_id)),
                c.crashed or (p.retry_at is not null and p.retry_code is not null) or exists(
                  select 1 from ouf_ingestion.api_cursor a where a.retry_run=p.run_id)
      """.formatted(ACQUISITION_LANE,ACQUISITION_RETRY_AT,codelists?"(c.codelist_v1 or c.retry_started_at+c.retry_seconds*interval '1 second'>clock_timestamp())":
          "c.retry_started_at+c.retry_seconds*interval '1 second'>clock_timestamp()",CURRENT_PUBLICATION,FRESH_DISCOVERY))
    .param("reserved",reserved()).param("periodic_tenant",periodicProfile.tenant()).param("periodic_sources",periodicProfile.assignments())
    .param("pressure",pressure).param("w",worker).param("ms",lease.toMillis()).query((rs,n)->new Taken(new Claim(rs.getObject(1,UUID.class),rs.getString(2),decodeMap(rs.getString(3)),rs.getLong(4),worker,rs.getBoolean(5)),rs.getBoolean(6))).optional();
    var claimed=taken.map(Taken::claim);
    if(claimed.isPresent()){
      var c=claimed.orElseThrow();
      // A worker can die between the POST and defer(). Re-enter the finite partition
      // budget before admitting a replay, including the time spent on the first write.
      int recovered=sql.sql("""
          update ouf_ingestion.ing_partition p set retry_started_at=coalesce((
              select min(e.intent_at) from ouf_ingestion.lake_write_evidence e
              where e.run_id=p.run_id and e.partition_key=p.partition_key and e.receipt_ref is null),clock_timestamp()),
            retry_attempts=1,retry_code='ING_LAKE_RECEIPT_MISSING',retry_at=clock_timestamp()+(:delay*interval '1 second'),lease_owner=null,lease_until=null
          where p.run_id=:r and p.partition_key=:p and retry_started_at is null and %s
          """.formatted(PENDING_LAKE_WRITE)).param("delay",RetryPolicy.delay(1,0,null)).param("r",c.runId()).param("p",c.partitionKey()).update();
      if(recovered!=0){
        sql.sql("""
            update ouf_ingestion.lake_write_evidence set cause_code='ING_LAKE_RECEIPT_MISSING',cause_at=clock_timestamp()
            where run_id=:r and partition_key=:p and receipt_ref is null and cause_code is null
            """).param("r",c.runId()).param("p",c.partitionKey()).update();
        return Optional.empty();
      }
      var stop=sql.sql("""
        select case when r.publication_id is not null and not exists(select 1 from ouf_ingestion.ing_schedule s
               where %1$s)
             then 'ING_ACTIVE_PUBLICATION_CHANGED'
             -- An outage of the Gateway also stops the discovery: the same publication, not verified lately, is unchanged.
             when %3$s
             then 'ING_RECOVERY_BUDGET_EXHAUSTED'
             when r.publication_id is not null and not exists(select 1 from ouf_ingestion.ing_schedule s
               where %1$s and %2$s)
             then 'ING_ACTIVE_PUBLICATION_CHANGED' else '' end
        from ouf_ingestion.ing_partition p join ouf_ingestion.ing_run r using(run_id)
        where p.run_id=:r and p.partition_key=:p and retry_started_at is not null
        """.formatted(CURRENT_PUBLICATION,FRESH_DISCOVERY,PARTITION_EXHAUSTED))
        .param("r",c.runId()).param("p",c.partitionKey()).query(String.class).optional();
      if(stop.isPresent() && !stop.get().isEmpty()){pause(c,stop.get());return Optional.empty();}
      boolean afterFailure=taken.orElseThrow().afterFailure();
      if(!RunRecoveryBudget.admit(sql,c,afterFailure))return Optional.empty();
      if(stop.isPresent() && afterFailure)sql.sql("update ouf_ingestion.ing_partition set retry_attempts=retry_attempts+1 where run_id=:r and partition_key=:p and retry_at is not null")
        .param("r",c.runId()).param("p",c.partitionKey()).update();
    }
    return claimed;
  }
  /** The owned partition serializes records; preserve every earlier failed attempt. */
  public void requireCurrent(Claim claim){RunRecoveryBudget.requireCurrent(sql,claim);}
  public int nextAttemptNumber(Claim claim,String sourceObjectId){
    RunRecoveryBudget.requireCurrent(sql,claim);
    long next=sql.sql("select coalesce((select max(a.attempt_no)::bigint from ouf_ingestion.processing_attempt a where a.run_id=p.run_id and a.source_object_id=:o),0)+1 from ouf_ingestion.ing_partition p join ouf_ingestion.ing_run r using(run_id) where p.run_id=:r and p.partition_key=:p and p.lease_owner=:w and p.lease_generation=:g and p.lease_until>transaction_timestamp() and p.state='RUNNING' and r.state='RUNNING'")
      .param("o",sourceObjectId).param("r",claim.runId()).param("p",claim.partitionKey()).param("w",claim.worker()).param("g",claim.generation()).query(Long.class).optional().orElseThrow(()->new IllegalStateException("ING_PARTITION_LEASE_LOST"));
    if(next<1||next>Integer.MAX_VALUE)throw new IllegalStateException("ING_ATTEMPT_LIMIT_REACHED");
    return (int)next;
  }
  public ExecutionBundle bundle(UUID run){String raw=sql.sql("select snapshot_json::text from ouf_ingestion.runtime_configuration_snapshot where run_id=:r").param("r",run).query(String.class).single();try{return json.readValue(raw,ExecutionBundle.class);}catch(Exception e){throw new IllegalStateException("ING_BUNDLE_SNAPSHOT_INVALID",e);}}
  public RunContext context(UUID run){return sql.sql("select source_id,correlation_id from ouf_ingestion.ing_run where run_id=:r").param("r",run).query((rs,n)->new RunContext(rs.getString(1),rs.getString(2))).single();}
  @Transactional public boolean defer(Claim c,String source,RunCoordinator.Failure failure,RunStateRepository health){
    record RetryState(int attempts, boolean progressed) {}
    var row=sql.sql("""
      select greatest(1,retry_attempts + case when retry_at is null and retry_started_at is not null then 1 else 0 end) attempts,
             checkpoint_json is distinct from cast(:checkpoint as jsonb) progressed
      from ouf_ingestion.ing_partition
      where run_id=:r and partition_key=:p and state='RUNNING' and lease_owner=:w
        and lease_generation=:g and lease_until>clock_timestamp() for update
      """).param("r",c.runId()).param("p",c.partitionKey()).param("w",c.worker()).param("g",c.generation())
      .param("checkpoint",encode(c.checkpoint())).query((rs,n)->new RetryState(rs.getInt("attempts"),rs.getBoolean("progressed"))).optional().orElseThrow(()->new IllegalStateException("ING_PARTITION_LEASE_LOST"));
    int attempts=row.attempts();
    long delay=health.recordFailure(source,failure.code(),failure.errorClass(),failure.retryAfter(),row.progressed());
    int changed=sql.sql("""
      update ouf_ingestion.ing_partition set retry_started_at=coalesce(retry_started_at,batch_started_at),
        retry_code=:code,retry_attempts=:a,retry_at=clock_timestamp()+(:d*interval '1 second'),lease_owner=null,lease_until=null
      where run_id=:r and partition_key=:p and :a<128 and clock_timestamp()+(:d*interval '1 second')
        < coalesce(retry_started_at,batch_started_at)+interval '24 hours'
        and not exists(select 1 from ouf_ingestion.run_recovery_session g where g.run_id=:r
          and (g.state='ACTIVE' and (g.attempts>=g.max_attempts or g.deadline_at<=clock_timestamp()+(:d*interval '1 second'))
            or %s))
      """.formatted(RunRecoveryBudget.UNPROVEN_PROBE)).param("code",failure.code()).param("a",attempts).param("d",Math.min(delay,RetryPolicy.SECONDS+1L)).param("r",c.runId()).param("p",c.partitionKey()).update();
    if(changed==1)return true;
    sql.sql("update ouf_ingestion.ing_partition set retry_code=:code,retry_at=(select retry_not_before from ouf_ingestion.source_health where source_id=:s),retry_started_at=coalesce(retry_started_at,batch_started_at),retry_attempts=:a where run_id=:r and partition_key=:p")
      .param("r",c.runId()).param("p",c.partitionKey()).param("a",attempts).param("s",source).param("code",failure.code()).update();
    pause(c,"ING_RECOVERY_BUDGET_EXHAUSTED");return false;
  }

  // A successful slice clears its wait. Keep the original recovery deadline and cumulative attempts for this run.
  @Transactional public void release(Claim c){owned(c,"update ouf_ingestion.ing_partition set retry_at=null,lease_owner=null,lease_until=null where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>transaction_timestamp()");}
  /** A slice that waits for its outcome has not failed: the wait carries no failure code. */
  @Transactional public void awaitVerticalOutcome(Claim c){
    owned(c,"""
      update ouf_ingestion.ing_partition set retry_code=null,retry_at=clock_timestamp()+interval '5 seconds',lease_owner=null,lease_until=null
      where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>transaction_timestamp()
      """);
  }
  @Transactional public void nonBlockingQuarantined(Claim c,long sequence,Map<String,Object> checkpoint,Map<String,Object> watermark){RunRecoveryBudget.requireCurrent(sql,c);int n=sql.sql("update ouf_ingestion.ing_partition set checkpoint_json=cast(:checkpoint as jsonb),committed_watermark_json=case when not exists(select 1 from ouf_ingestion.handoff_outbox h where h.run_id=:r and h.partition_key=:p and h.state<>'ACKED') then cast(:watermark as jsonb) else committed_watermark_json end,lock_version=lock_version+1 where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>transaction_timestamp()").param("checkpoint",encode(checkpoint)).param("watermark",encode(watermark)).param("r",c.runId()).param("p",c.partitionKey()).param("w",c.worker()).param("g",c.generation()).update();if(n!=1)throw new IllegalStateException("ING_PARTITION_LEASE_LOST");sql.sql("insert into ouf_ingestion.checkpoint_history(checkpoint_id,run_id,partition_key,sequence_no,checkpoint_json) values(:i,:r,:p,:s,cast(:j as jsonb)) on conflict(run_id,partition_key,sequence_no) do nothing").param("i",UUID.randomUUID()).param("r",c.runId()).param("p",c.partitionKey()).param("s",sequence).param("j",encode(checkpoint)).update();RunRecoveryBudget.requireCurrent(sql,c);}
  @Transactional public void pause(Claim c,RunCoordinator.Failure failure){
    pause(c,failure.code());RunStateRepository.recordReferenceFailure(sql,c.runId(),failure);
  }
  @Transactional public void pause(Claim c,String code){if("ING_RETRY_EXHAUSTED".equals(code))
      sql.sql("update ouf_ingestion.run_recovery_session set state='EXHAUSTED' where run_id=:r and state='ACTIVE'").param("r",c.runId()).update();
    if("ING_RECOVERY_BUDGET_EXHAUSTED".equals(code))RunRecoveryBudget.exhausted(sql,c.runId());owned(c,"update ouf_ingestion.ing_partition set state='PAUSED',lease_owner=null,lease_until=null where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>transaction_timestamp()");sql.sql("update ouf_ingestion.ing_run set state='PAUSED',failure_code=:c,updated_at=transaction_timestamp() where run_id=:r and state='RUNNING'").param("c",safe(code)).param("r",c.runId()).update();}
  @Transactional public void inputExhausted(Claim c){owned(c,"update ouf_ingestion.ing_partition set state='DRAINING',lease_owner=null,lease_until=null where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g and lease_until>transaction_timestamp()");sql.sql("update ouf_ingestion.ing_run set state='DRAINING',updated_at=transaction_timestamp() where run_id=:r and state='RUNNING' and not exists(select 1 from ouf_ingestion.ing_partition where run_id=:r and state<>'DRAINING')").param("r",c.runId()).update();}
  // Inside commitLot only, with the checkpoint and both leases fenced in the same transaction.
  void completePeriodic(Claim c){
    // Keep ownership through DRAINING. Both clocks must still be live when positions are published.
    owned(c,"""
        update ouf_ingestion.ing_partition set state='DRAINING'
        where run_id=:r and partition_key=:p and lease_owner=:w and lease_generation=:g
          and lease_until>clock_timestamp() and state='RUNNING' and retry_started_at is null and retry_at is null
        """);
    LotJson.require(sql.sql("""
        update ouf_ingestion.ing_run set state='DRAINING',updated_at=clock_timestamp()
        where run_id=:run and state='RUNNING'
        """).param("run",c.runId()).update()==1);
    LotJson.require(sql.sql("""
        update ouf_ingestion.ing_partition p set state='SUCCEEDED',lease_owner=null,lease_until=null
        where p.run_id=:run and p.partition_key=:pk and p.state='DRAINING' and p.lease_generation=:generation
          and p.lease_owner=:worker and p.lease_until>clock_timestamp()
          and not exists(select 1 from ouf_ingestion.handoff_outbox h where h.run_id=p.run_id and h.state<>'ACKED')
          and not exists(select 1 from ouf_ingestion.api_delivery d where d.owner_run=p.run_id and d.receipt_ref is null)
        """).param("run",c.runId()).param("pk",c.partitionKey()).param("generation",c.generation())
        .param("worker",c.worker()).update()==1);
    LotJson.require(sql.sql("""
        update ouf_ingestion.ing_run r set state='SUCCEEDED',updated_at=clock_timestamp()
        where r.run_id=:run and r.state in ('DRAINING','VERTICAL_DRAINING')
          and not exists(select 1 from ouf_ingestion.ing_partition p where p.run_id=r.run_id and p.state<>'SUCCEEDED')
          and not exists(select 1 from ouf_ingestion.ing_quarantine q where q.run_id=r.run_id and q.blocking
            and q.lifecycle_state in ('OPEN','RETRY_READY','REPROCESSING'))
        """).param("run",c.runId()).update()==1);
  }
  @Transactional public int completeDrained(){sql.sql("update ouf_ingestion.ing_partition p set state='SUCCEEDED' where p.state='DRAINING' and exists(select 1 from ouf_ingestion.ing_run r where r.run_id=p.run_id and not ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum) and r.state in ('DRAINING','VERTICAL_DRAINING')) and not exists(select 1 from ouf_ingestion.handoff_outbox h where h.run_id=p.run_id and h.partition_key=p.partition_key and h.state<>'ACKED') and not exists(select 1 from ouf_ingestion.api_delivery d where d.owner_run=p.run_id and d.receipt_ref is null)").update();int completed=sql.sql("update ouf_ingestion.ing_run r set state=case when exists(select 1 from ouf_ingestion.ing_quarantine q where q.run_id=r.run_id and not q.blocking) or exists(select 1 from ouf_ingestion.runtime_issue i where i.run_id=r.run_id and i.severity='WARNING' and i.status='OPEN') then 'COMPLETED_WITH_WARNINGS' else 'SUCCEEDED' end,updated_at=transaction_timestamp() where r.state in ('DRAINING','VERTICAL_DRAINING') and not ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum) and not exists(select 1 from ouf_ingestion.ing_partition p where p.run_id=r.run_id and p.state<>'SUCCEEDED') and not exists(select 1 from ouf_ingestion.ing_quarantine q where q.run_id=r.run_id and q.blocking and q.lifecycle_state in ('OPEN','RETRY_READY','REPROCESSING'))").update();
    sql.sql("update ouf_ingestion.run_recovery_session s set state='COMPLETED' from ouf_ingestion.ing_run r where s.run_id=r.run_id and s.state='ACTIVE' and r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS')").update();
    sql.sql("update ouf_ingestion.runtime_issue i set status='RESOLVED',resolution_reason='RECOVERY_COMPLETED',resolved_at=clock_timestamp(),lock_version=lock_version+1 from ouf_ingestion.ing_run r where i.run_id=r.run_id and i.issue_code in ('ING_RECOVERY_BUDGET_EXHAUSTED','ING_HANDOFF_BLOCKED') and i.status='OPEN' and r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS')").update();
    sql.sql("""
      with finished as (
        update ouf_ingestion.api_time_zero z set completed_at=clock_timestamp()
        from ouf_ingestion.ing_run r where z.run_id=r.run_id and z.periodic_t0 is null and z.completed_at is null and z.checkpoint_ref is not null
          and r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS')
        returning r.schedule_id,z.publication_id,z.tenant_id,z.periodic_t0
      )
      update ouf_ingestion.ing_schedule s set next_run_at=coalesce(f.periodic_t0,clock_timestamp())+s.interval_seconds*interval '1 second'
      from finished f where s.schedule_id=f.schedule_id and s.publication_id=f.publication_id and s.tenant_id=f.tenant_id
      """).update();
    return completed;
  }
  private void owned(Claim c,String statement){int n=sql.sql(statement).param("r",c.runId()).param("p",c.partitionKey()).param("w",c.worker()).param("g",c.generation()).update();if(n!=1)throw new IllegalStateException("ING_PARTITION_LEASE_LOST");}
  @SuppressWarnings("unchecked")private Map<String,Object> decodeMap(String raw){try{return json.readValue(raw,Map.class);}catch(Exception e){throw new IllegalStateException("ING_CHECKPOINT_INVALID",e);}}
  private String encode(Object value){try{return json.writeValueAsString(value);}catch(Exception e){throw new IllegalStateException("ING_CHECKPOINT_INVALID",e);}}
  private static String safe(String code){return code!=null&&code.matches("ING_[A-Z0-9_]{1,76}")?code:"ING_EXECUTION_FAILED";}
  public record Claim(UUID runId,String partitionKey,Map<String,Object> checkpoint,long generation,String worker,boolean publicationRetry){
    public Claim(UUID run,String partition,Map<String,Object> checkpoint,long generation,String worker){this(run,partition,checkpoint,generation,worker,false);}
  }
  public record RunContext(String sourceId,String correlationId){}
}
