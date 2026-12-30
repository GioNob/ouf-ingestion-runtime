package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.slf4j.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Restarts by itself a run stopped by an outage longer than its budget.
 *
 * WAITING (PAUSED, budget spent) -> PROBING once per interval, debited before I/O
 *   -> WAITING when the baseline check or the repeated operation still fails
 *   -> RUNNING when it succeeds, within a new finite session (RunRecoveryBudget.PROBE)
 *   -> REFUSED on a definitive refusal: only a person can go on.
 * The previous sessions, their attempts and the open incident are never rewritten.
 */
@Component
@ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
class RunRecoveryProbe {
  private static final Logger LOG=LoggerFactory.getLogger(RunRecoveryProbe.class);
  record Candidate(UUID run,long version,String tenant,String correlation) {}
  private final JdbcClient db;
  private final ObjectMapper json;
  private final ObjectProvider<RunLifecycleService> controls;
  private final TransactionTemplate transactions;
  private final Duration interval;

  RunRecoveryProbe(JdbcClient db,ObjectMapper json,ObjectProvider<RunLifecycleService> controls,
      PlatformTransactionManager manager,@Value("${ouf.ingestion.recovery.probe-interval:PT15M}") Duration interval){
    this.db=db;this.json=json;this.controls=controls;this.transactions=new TransactionTemplate(manager);this.interval=Duration.ofSeconds(RetryPolicy.probeSeconds(interval));
  }

  @Scheduled(fixedDelayString="${ouf.ingestion.recovery.probe-poll:PT1M}",initialDelayString="${ouf.ingestion.recovery.probe-poll:PT1M}")
  void tick(){
    // Leave capacity for other scheduled work, even if a probe lasts longer than its interval.
    try{for(int i=0;i<8 && !Thread.currentThread().isInterrupted();i++)if(probeOne().isEmpty())break;}
    catch(RuntimeException unavailable){LOG.warn("ING_RECOVERY_PROBE_UNAVAILABLE");}
  }

  Optional<UUID> probeOne(){
    var service=controls.getIfAvailable();
    if(service==null)return Optional.empty();
    var claimed=claim();
    if(claimed.isEmpty())return Optional.empty();
    var c=claimed.get();
    try{
      service.probe(c.run(),c.version(),c.tenant(),c.correlation());
      log("INGESTION_RECOVERY_PROBE_STARTED",c,null);
    }catch(RuntimeException failure){
      var result=RunCoordinator.classify(failure);
      String code=result.code();
      transactions.executeWithoutResult(tx->{
        if(db.sql("""
            update ouf_ingestion.ing_run set recovery_retry_at=clock_timestamp()+:delay*interval '1 second'
            where run_id=:run and state='PAUSED' and control_version=:version
            """).param("run",c.run()).param("version",c.version())
            .param("delay",Math.max(interval.toSeconds(),RetryPolicy.afterProgress(result.retryAfter()))).update()==1
            && LotFailure.of(failure).definitive())
          audit("RUN_RECOVERY_REFUSED",c,Map.of("reasonCode",code,"version",c.version()));
      });
      log("INGESTION_RECOVERY_PROBE_FAILED",c,code);
    }
    return Optional.of(c.run());
  }

  /**
   * The debit commits before any remote call: a crash or another replica cannot ask twice in one interval. The first
   * statement may see the audit as it was before another replica committed its debit and released the row, so the
   * debit is read again under the lock.
   */
  private Optional<Candidate> claim(){
    return transactions.execute(tx->{
      var due=db.sql("""
          select r.run_id,r.control_version,r.tenant_id,r.correlation_id from ouf_ingestion.ing_run r
          where %s and coalesce(r.paused_at,r.updated_at)<=clock_timestamp()-:seconds*interval '1 second'
            and not %s and not exists(select 1 from ouf_ingestion.audit_event a
              where a.correlation_id=r.correlation_id and a.resource_type='RUN' and a.resource_id=r.run_id::text
                and a.event_type='RUN_RECOVERY_PROBED' and a.created_at>clock_timestamp()-:seconds*interval '1 second')
          order by r.paused_at,r.run_id limit 1 for update of r skip locked
          """.formatted(RecoveryPredicates.PROBE_ELIGIBLE,RecoveryPredicates.PROBE_REFUSED)).param("seconds",interval.toSeconds())
          .query((rs,n)->new Candidate(rs.getObject(1,UUID.class),rs.getLong(2),rs.getString(3),rs.getString(4))).optional();
      if(due.isPresent() && probedLately(due.get()))return Optional.empty();
      due.ifPresent(c->audit("RUN_RECOVERY_PROBED",c,Map.of("version",c.version())));
      return due;
    });
  }

  private boolean probedLately(Candidate c){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.audit_event a where a.correlation_id=:c and a.resource_type='RUN'
          and a.resource_id=:r and a.event_type='RUN_RECOVERY_PROBED'
          and a.created_at>clock_timestamp()-:seconds*interval '1 second')
        """).param("c",c.correlation()).param("r",c.run().toString()).param("seconds",interval.toSeconds())
        .query(Boolean.class).single();
  }

  private void audit(String event,Candidate c,Map<String,Object> detail){
    var actor=RunRecoveryBudget.service(c.tenant());
    String body;
    try{body=json.writeValueAsString(detail);}
    catch(com.fasterxml.jackson.core.JsonProcessingException e){throw new IllegalStateException("ING_AUDIT_WRITE_FAILED",e);}
    db.sql("""
        insert into ouf_ingestion.audit_event(event_id,event_type,actor_subject,actor_type,resource_type,resource_id,
          correlation_id,detail_json,tenant_id,authorization_decision_ref,created_at)
        values(:i,:e,:a,:type,'RUN',:r,:c,cast(:detail as jsonb),:t,:d,clock_timestamp())
        """).param("i",UUID.randomUUID()).param("e",event).param("a",actor.subject()).param("type",actor.actorType())
        .param("r",c.run().toString()).param("c",c.correlation()).param("detail",body).param("t",c.tenant())
        .param("d",actor.decisionRef()).update();
  }

  private static void log(String event,Candidate c,String code){
    (code==null?LOG.atInfo():LOG.atWarn()).addKeyValue("event",event).addKeyValue("runId",c.run())
        .addKeyValue("correlationId",c.correlation()).addKeyValue("errorCode",code).log("Ingestion automatic recovery");
  }
}
