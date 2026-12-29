package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;

@SpringBootTest class ReplayWorkerRuntimeTest {
  @DynamicPropertySource static void db(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_ING_DB_URL"));r.add("spring.datasource.username",()->required("OUF_ING_DB_USER"));r.add("spring.datasource.password",()->required("OUF_ING_DB_PASSWORD"));}
  @Autowired ReplayRepository replays;@Autowired QuarantineService quarantine;@Autowired IngestionMetrics metrics;@Autowired JdbcClient sql;
  @BeforeEach void isolateReplayQueue(){sql.sql("update ouf_ingestion.replay_execution set state='CANCELLED',claimed_by=null,lease_until=null,completed_at=transaction_timestamp() where state in ('QUEUED','RUNNING','RETRY_WAIT')").update();}
  @Test void durableReplayCreatesNewAttemptHistoryAndReleasesQuarantine(){Fixture f=fixture();AtomicInteger calls=new AtomicInteger();RuntimePorts.ReplayExecutionPort executor=(replay,q,bundle,corr)->{calls.incrementAndGet();UUID attempt=UUID.randomUUID();sql.sql("insert into ouf_ingestion.processing_attempt(attempt_id,run_id,source_object_id,attempt_no,adapter_id,bundle_version,state) values(:a,:r,'object',2,'replay','2','SUCCEEDED')").param("a",attempt).param("r",f.run).update();return new RuntimePorts.ReplayExecutionPort.Receipt(attempt,"receipt://durable",true);};assertThat(new ReplayWorker(replays,executor,metrics).executeOne("worker")).isTrue();assertThat(calls).hasValue(1);assertThat(replays.view(f.replay)).containsEntry("state","SUCCEEDED").containsEntry("attempts",1).containsEntry("replay_mode","REPROCESS_TARGET").containsEntry("original_bundle_ref","b:1:h").containsEntry("raw_object_ref","object://payload").containsEntry("parent_attempt_id",f.attempt);assertThat(quarantine.get(f.quarantine)).containsEntry("state","RELEASED").containsEntry("lifecycle_state","RESOLVED");assertThat(sql.sql("select outcome from ouf_ingestion.replay_attempt where replay_id=:r order by created_at").param("r",f.replay).query(String.class).list()).containsExactly("STARTED","SUCCEEDED");}
  @Test void failureIsRetryableAndDoesNotReleaseQuarantine(){Fixture f=fixture();RuntimePorts.ReplayExecutionPort executor=(r,q,b,c)->{throw new RuntimeException("sensitive downstream text");};new ReplayWorker(replays,executor,metrics).executeOne("worker");assertThat(replays.view(f.replay)).containsEntry("state","RETRY_WAIT").containsEntry("last_error_code","ING_REPLAY_EXECUTION_FAILED");assertThat(quarantine.get(f.quarantine)).containsEntry("state","REPLAY_REQUESTED").containsEntry("lifecycle_state","REPROCESSING");assertThat(sql.sql("select safe_error_code from ouf_ingestion.replay_attempt where replay_id=:r and outcome='FAILED_RETRYABLE'").param("r",f.replay).query(String.class).single()).isEqualTo("ING_REPLAY_EXECUTION_FAILED");}
  @Test void competingWorkerCannotClaimActiveLease(){Fixture f=fixture();assertThat(replays.claim("one",Duration.ofMinutes(5))).isPresent();assertThat(replays.claim("two",Duration.ofMinutes(5))).isEmpty();assertThat(replays.view(f.replay)).containsEntry("state","RUNNING");}
  @Test void terminalFailureReopensQuarantineWithoutDeletingEvidence(){Fixture f=fixture();sql.sql("update ouf_ingestion.replay_execution set max_attempts=1 where replay_id=:r").param("r",f.replay).update();new ReplayWorker(replays,(r,q,b,c)->{throw new IllegalArgumentException("ING_REPLAY_CONTENT_INVALID");},metrics).executeOne("terminal-worker");assertThat(replays.view(f.replay)).containsEntry("state","FAILED").containsEntry("last_error_code","ING_REPLAY_CONTENT_INVALID");assertThat(quarantine.get(f.quarantine)).containsEntry("lifecycle_state","OPEN").containsEntry("lifecycle_version",3L).containsEntry("evidence_ref","evidence://1");}
  @Test void firstClaimAfterUpgradeUsesTheOriginalReplayAgeEvenIfWorkerCrashes(){
    var f=fixture();
    sql.sql("""
        insert into ouf_ingestion.replay_attempt(replay_attempt_id,replay_id,attempt_no,worker_id,outcome,created_at)
        values(gen_random_uuid(),:r,1,'legacy','STARTED',clock_timestamp()-interval '25 hours')
        """).param("r",f.replay).update();
    sql.sql("""
        update ouf_ingestion.replay_execution set state='RETRY_WAIT',attempts=1,first_attempt_at=null
        where replay_id=:r
        """).param("r",f.replay).update();
    assertThat(replays.claim("current",Duration.ofMinutes(5)).orElseThrow().attemptNo()).isEqualTo(2);
    assertThat(sql.sql("""
        select first_attempt_at<clock_timestamp()-interval '24 hours'
          and next_attempt_at>clock_timestamp()+interval '14 minutes' and attempts<max_attempts
        from ouf_ingestion.replay_execution where replay_id=:r
        """).param("r",f.replay).query(Boolean.class).single()).isTrue();
    sql.sql("update ouf_ingestion.replay_execution set lease_until=clock_timestamp() where replay_id=:r")
        .param("r",f.replay).update();
    assertThat(replays.claim("restart",Duration.ofMinutes(5))).isEmpty();
  }
  @Test void spentReplayRecoversAfterCrashWithOneEffectAndRejectsLateWorker(){
    var f=fixture();
    sql.sql("update ouf_ingestion.replay_execution set max_attempts=1 where replay_id=:r").param("r",f.replay).update();
    var first=replays.claim("same-worker",Duration.ofMinutes(5)).orElseThrow();
    sql.sql("""
        update ouf_ingestion.replay_execution set lease_until=clock_timestamp()-interval '1 second',
          first_attempt_at=clock_timestamp()-interval '25 hours',next_attempt_at=clock_timestamp()
        where replay_id=:r
        """).param("r",f.replay).update();
    var next=replays.claim("same-worker",Duration.ofMinutes(5)).orElseThrow();
    assertThat(next.attemptNo()).isEqualTo(2);
    assertThatThrownBy(()->replays.failed(first,"ING_LATE",Duration.ofSeconds(1))).hasMessage("ING_REPLAY_LEASE_LOST");
    replays.failed(next,"ING_OUTAGE",Duration.ofSeconds(5));
    assertThat(replays.claim("new-worker",Duration.ofMinutes(5))).isEmpty();
    assertThat(sql.sql("""
        select state='RETRY_WAIT' and next_attempt_at>clock_timestamp()+interval '14 minutes'
        from ouf_ingestion.replay_execution where replay_id=:r
        """).param("r",f.replay).query(Boolean.class).single()).isTrue();
    var lost=new java.util.concurrent.atomic.AtomicBoolean();
    var receipts=new HashMap<UUID,RuntimePorts.ReplayExecutionPort.Receipt>();
    var effects=new AtomicInteger();
    RuntimePorts.ReplayExecutionPort peer=(id,q,b,c)->{
      var receipt=receipts.computeIfAbsent(id,key->{
        effects.incrementAndGet();
        var attempt=UUID.randomUUID();
        sql.sql("""
            insert into ouf_ingestion.processing_attempt(attempt_id,run_id,source_object_id,attempt_no,adapter_id,bundle_version,state)
            values(:id,:run,'object',2,'replay','2','SUCCEEDED')
            """).param("id",attempt).param("run",f.run).update();
        return new RuntimePorts.ReplayExecutionPort.Receipt(attempt,"receipt",true);
      });
      if(!lost.getAndSet(true))throw new LotRuntime.Transient(Duration.ofHours(2));
      return receipt;
    };
    for(int i=0;i<2;i++){
      sql.sql("update ouf_ingestion.replay_execution set next_attempt_at=clock_timestamp() where replay_id=:r").param("r",f.replay).update();
      assertThat(new ReplayWorker(replays,peer,metrics).executeOne("new-worker")).isTrue();
      if(i==0)assertThat(sql.sql("""
          select state='RETRY_WAIT' and next_attempt_at>clock_timestamp()+interval '119 minutes'
          from ouf_ingestion.replay_execution where replay_id=:r
          """).param("r",f.replay).query(Boolean.class).single()).isTrue();
    }
    assertThat(effects).hasValue(1);
    assertThat(replays.view(f.replay)).containsEntry("state","SUCCEEDED").containsEntry("attempts",4)
        .containsEntry("result_attempt_id",receipts.get(f.replay).processingAttemptId());
    assertThat(sql.sql("select status from ouf_ingestion.runtime_issue where run_id=:run and issue_code='ING_REPLAY_DELAYED'")
        .param("run",f.run).query(String.class).list()).containsExactly("RESOLVED");
  }

  private Fixture fixture(){UUID run=UUID.randomUUID(),attempt=UUID.randomUUID();sql.sql("insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id,tenant_id) values(:r,:s,'b','1','h','REPLAY','RUNNING','corr','tenant')").param("r",run).param("s","source-"+run).update();sql.sql("insert into ouf_ingestion.processing_attempt(attempt_id,run_id,source_object_id,attempt_no,adapter_id,bundle_version,state) values(:a,:r,'object',1,'original','1','FAILED')").param("a",attempt).param("r",run).update();UUID q=quarantine.quarantine(run,attempt,"object","ING_DATA_INVALID","object://payload","evidence://1","corr");var actor=new TrustedAuthorizationContext.Context("human:test","HUMAN_USER","tenant",Set.of("ingestion.quarantine.replay"),"decision://1");quarantine.markRetryReady(q,0,actor,"corr");UUID replay=quarantine.requestReplay(q,"bundle://2",actor,"corr");return new Fixture(run,attempt,q,replay);}
  private record Fixture(UUID run,UUID attempt,UUID quarantine,UUID replay){}
  private static String required(String n){String v=System.getenv(n);if(v==null)throw new IllegalStateException(n+" required");return v;}
}
