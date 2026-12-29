package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ReplayRepository {
  private final JdbcClient sql;public ReplayRepository(JdbcClient sql){this.sql=sql;}

  @Transactional public Optional<Claim> claim(String worker,Duration lease){
    if(!"NORMAL".equals(sql.sql("select ouf_ingestion.refresh_pressure_state()").query(String.class).single()))
      return Optional.empty();
    var started=sql.sql("""
        with candidate as (
          select e.replay_id,coalesce(e.first_attempt_at,
            (select min(a.created_at) from ouf_ingestion.replay_attempt a where a.replay_id=e.replay_id),
            clock_timestamp()) as started
          from ouf_ingestion.replay_execution e
          join ouf_ingestion.replay_request r using(replay_id)
          join ouf_ingestion.ing_quarantine q using(quarantine_id)
          where q.lifecycle_state='REPROCESSING' and e.next_attempt_at<=clock_timestamp()
            and (e.state in ('QUEUED','RETRY_WAIT') or e.state='RUNNING' and e.lease_until<=clock_timestamp())
          order by e.next_attempt_at,e.replay_id for update of e,q skip locked limit 1
        ), claimed as (
          update ouf_ingestion.replay_execution e set state='RUNNING',attempts=least(attempts+1,max_attempts),
            cumulative_attempts=greatest(attempts,cumulative_attempts)+1,
            first_attempt_at=c.started,
            next_attempt_at=clock_timestamp()+case when greatest(attempts,cumulative_attempts)+1>=max_attempts
              or c.started<=clock_timestamp()-interval '24 hours' then interval '900 seconds' else interval '0 seconds' end,
            claimed_by=:w,lease_until=clock_timestamp()+:ms*interval '1 millisecond',updated_at=clock_timestamp()
          from candidate c where e.replay_id=c.replay_id returning e.replay_id,e.cumulative_attempts
        )
        insert into ouf_ingestion.replay_attempt(replay_attempt_id,replay_id,attempt_no,worker_id,outcome)
        select gen_random_uuid(),replay_id,cumulative_attempts,:w,'STARTED' from claimed returning replay_id,attempt_no
        """).param("w",worker).param("ms",lease.toMillis())
        .query((rs,n)->new Started(rs.getObject(1,UUID.class),rs.getInt(2))).optional();
    return started.map(s->details(s.replayId(),s.attemptNo(),worker));
  }

  private static final String LIVE="""
       where replay_id=:r and state='RUNNING' and claimed_by=:w and cumulative_attempts=:n and lease_until>clock_timestamp()
      """;

  @Transactional public void succeeded(Claim c,RuntimePorts.ReplayExecutionPort.Receipt receipt){
    if(!receipt.durable() || receipt.processingAttemptId()==null || receipt.downstreamReceiptRef()==null
        || receipt.downstreamReceiptRef().isBlank())throw new IllegalStateException("ING_REPLAY_OUTCOME_NOT_DURABLE");
    int n=sql.sql("""
        update ouf_ingestion.replay_execution set state='SUCCEEDED',claimed_by=null,lease_until=null,last_error_code=null,
          result_attempt_id=:a,downstream_receipt_ref=:d,completed_at=clock_timestamp(),updated_at=clock_timestamp()
        """+LIVE).param("a",receipt.processingAttemptId()).param("d",receipt.downstreamReceiptRef())
        .param("r",c.replayId()).param("w",c.worker()).param("n",c.attemptNo()).update();
    if(n!=1)throw new IllegalStateException("ING_REPLAY_LEASE_LOST");
    append(c,"SUCCEEDED",null,receipt.processingAttemptId());
    if(sql.sql("""
        update ouf_ingestion.ing_quarantine set state='RELEASED',lifecycle_state='RESOLVED',
          lifecycle_version=lifecycle_version+1,resolved_at=clock_timestamp()
        where quarantine_id=:q and lifecycle_state='REPROCESSING'
        """).param("q",c.quarantineId()).update()!=1)throw new IllegalStateException("ING_QUARANTINE_STATE_CONFLICT");
    QueueIncident.resolve(sql,c.replayId(),"DURABLE_DOWNSTREAM_ACK");
  }

  @Transactional public void failed(Claim c,String code,Duration delay){
    boolean spent=sql.sql("""
        update ouf_ingestion.replay_execution set state='RETRY_WAIT',claimed_by=null,lease_until=null,
          next_attempt_at=clock_timestamp()+greatest(:seconds,case when cumulative_attempts>=max_attempts
            or first_attempt_at<=clock_timestamp()-interval '24 hours' then 900 else 0 end)*interval '1 second',
          last_error_code=:code,updated_at=clock_timestamp()
        """+LIVE+" returning cumulative_attempts>=max_attempts or first_attempt_at<=clock_timestamp()-interval '24 hours'")
        .param("seconds",RetryPolicy.seconds(delay)).param("code",safe(code)).param("r",c.replayId())
        .param("w",c.worker()).param("n",c.attemptNo()).query(Boolean.class).optional()
        .orElseThrow(()->new IllegalStateException("ING_REPLAY_LEASE_LOST"));
    append(c,"FAILED_RETRYABLE",safe(code),null);
    if(spent)QueueIncident.open(sql,c.replayId(),c.originalRunId(),"ING_REPLAY_DELAYED");
  }

  @Transactional public void refused(Claim c,String code){
    if(sql.sql("""
        update ouf_ingestion.replay_execution set state='FAILED',claimed_by=null,lease_until=null,
          last_error_code=:code,completed_at=clock_timestamp(),updated_at=clock_timestamp()
        """+LIVE).param("code",safe(code)).param("r",c.replayId()).param("w",c.worker())
        .param("n",c.attemptNo()).update()!=1)throw new IllegalStateException("ING_REPLAY_LEASE_LOST");
    append(c,"FAILED_TERMINAL",safe(code),null);
    sql.sql("""
        update ouf_ingestion.ing_quarantine set state='OPEN',lifecycle_state='OPEN',lifecycle_version=lifecycle_version+1
        where quarantine_id=:q and lifecycle_state='REPROCESSING'
        """).param("q",c.quarantineId()).update();
    QueueIncident.resolve(sql,c.replayId(),"REPLAY_REFUSED");
  }
  public Map<String,Object> view(UUID replay){return sql.sql("select r.replay_id,r.quarantine_id,r.replay_mode,r.original_run_id,r.original_bundle_ref,r.target_bundle_ref,r.raw_object_ref,r.parent_attempt_id,r.correlation_id,r.tenant_id,e.state,greatest(e.attempts,e.cumulative_attempts) attempts,e.max_attempts,e.next_attempt_at,e.result_attempt_id,e.last_error_code,e.completed_at from ouf_ingestion.replay_request r join ouf_ingestion.replay_execution e using(replay_id) where r.replay_id=:r").param("r",replay).query().singleRow();}
  private Claim details(UUID replay,int attempt,String worker){Map<String,Object> r=sql.sql("select replay_id,quarantine_id,replay_mode,original_run_id,original_bundle_ref,target_bundle_ref,raw_object_ref,parent_attempt_id,correlation_id from ouf_ingestion.replay_request where replay_id=:r").param("r",replay).query().singleRow();return new Claim(replay,(UUID)r.get("quarantine_id"),String.valueOf(r.get("replay_mode")),(UUID)r.get("original_run_id"),String.valueOf(r.get("original_bundle_ref")),String.valueOf(r.get("target_bundle_ref")),String.valueOf(r.get("raw_object_ref")),(UUID)r.get("parent_attempt_id"),String.valueOf(r.get("correlation_id")),attempt,worker);}
  private void append(Claim c,String outcome,String code,UUID attempt){sql.sql("insert into ouf_ingestion.replay_attempt(replay_attempt_id,replay_id,attempt_no,worker_id,outcome,safe_error_code,processing_attempt_id) values(:i,:r,:n,:w,:o,:c,:a)").param("i",UUID.randomUUID()).param("r",c.replayId()).param("n",c.attemptNo()).param("w",c.worker()).param("o",outcome).param("c",code).param("a",attempt).update();}
  private static String safe(String code){return code!=null&&code.matches("[A-Z0-9_]{1,80}")?code:"ING_REPLAY_FAILED";}
  private record Started(UUID replayId,int attemptNo){}
  public record Claim(UUID replayId,UUID quarantineId,String replayMode,UUID originalRunId,String originalBundleRef,String targetBundleRef,String rawObjectRef,UUID parentAttemptId,String correlationId,int attemptNo,String worker){}
}
