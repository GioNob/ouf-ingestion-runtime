package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.AuthorizationDecision;
import it.comune.trieste.ouf.authorization.OwnerAuthorization;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@Transactional
@ExtendWith(OutputCaptureExtension.class)
class OperationalRunStateBridgeRuntimeTest {
  @Autowired JdbcClient sql;
  @Autowired OperationalAwarenessService operations;
  @Autowired RunStateRepository runs;
  @Autowired ObjectMapper json;
  @Autowired PlatformTransactionManager transactions;

  private final String tenant = "run-state-bridge-" + UUID.randomUUID();
  private final TrustedAuthorizationContext.Context actor =
    new TrustedAuthorizationContext.Context("operator","HUMAN",tenant,Set.of("ingestion.run.read"),"decision:fixture");

  @BeforeEach void allowFutureStatesInRolledBackFixture() {
    sql.sql("alter table ouf_ingestion.ing_run drop constraint ing_run_state_check").update();
    sql.sql("alter table ouf_ingestion.ing_schedule drop constraint ing_schedule_state_check").update();
  }

  @Test void statusAndHistoryProjectMixedPages(CapturedOutput output) {
    var drain = verticalSchedule("vertical-drain",120);
    var active = verticalSchedule("vertical-active",90);
    var csv = schedule("csv","DISABLED",60);
    var future = schedule("future","ACTIVE",60);
    UUID drainingRun = run(drain,"RUNNING");
    sql.sql("""
      insert into ouf_ingestion.runtime_configuration_snapshot
        (snapshot_id,run_id,bundle_id,bundle_version,bundle_checksum,snapshot_json)
      select gen_random_uuid(),:run,'bundle','1','checksum',discovered_bundle || '{"acquisitionMode":"PULL"}'::jsonb
      from ouf_ingestion.ing_schedule where schedule_id=:schedule
      """).param("run",drainingRun).param("schedule",drain.id()).update();
    sql.sql("update ouf_ingestion.ing_run set state='DRAINING' where run_id=:run")
      .param("run",drainingRun).update();
    UUID activeRun = run(active,"RUNNING");
    UUID csvRun = run(csv,"SUCCEEDED");
    UUID unknownRun = run(future,"FUTURE_RUN_STATE");

    var status = operations.status(null,10,actor);
    var history = operations.history(null,null,10,actor);
    for (var page : List.of(status,history)) {
      assertThat(page).hasSize(4);
      assertThat(row(page,drainingRun)).containsEntry("run_state","DRAINING").containsEntry("runState","DRAINING");
      assertThat(row(page,activeRun)).containsEntry("run_state","RUNNING").containsEntry("runState","RUNNING");
      assertThat(row(page,csvRun)).containsEntry("run_state","SUCCEEDED").containsEntry("runState","SUCCEEDED")
        .containsEntry("recoveryAction","TERMINAL");
      assertThat(row(page,unknownRun)).containsEntry("run_state","BLOCKED").containsEntry("runState","BLOCKED")
        .containsEntry("recoveryAction","NONE").doesNotContainKeys("retryAt","decisionDeadline","expectedVersion");
    }
    assertThat(row(status,drainingRun)).containsEntry("schedule_state","VERTICAL_ACTIVE").containsEntry("scheduleRecoveryAction","NONE");
    assertThat(row(history,drainingRun)).containsEntry("scheduleRecoveryAction","NONE");
    assertThat(row(status,unknownRun)).containsEntry("health_state","UNKNOWN");
    assertThat(output.getAll()).contains("ING_RUN_STATE_UNKNOWN runId=" + unknownRun);

    var reader = summaryReader();
    assertThat(operations.summary(future.source(),null,10,reader))
      .containsEntry("status","UNKNOWN").containsEntry("partial",false);
    assertThat(operations.summary(drain.source(),null,10,reader)).containsEntry("status","HEALTHY");
    assertThat(operations.summary(active.source(),null,10,reader)).containsEntry("status","HEALTHY");

    var lifecycle = new RunLifecycleService(sql,json,refs -> {},transactions);
    for (var expected : Map.of(drainingRun,"DRAINING",activeRun,"RUNNING",unknownRun,"BLOCKED").entrySet()) {
      assertThat(lifecycle.view(expected.getKey(),actor)).containsEntry("state",expected.getValue());
      assertThat(runs.run(expected.getKey())).containsEntry("state",expected.getValue());
    }
    assertThat(persistedRunState(drainingRun)).isEqualTo("VERTICAL_DRAINING");
    assertThat(persistedRunState(activeRun)).isEqualTo("RUNNING");
    assertThat(persistedRunState(unknownRun)).isEqualTo("FUTURE_RUN_STATE");
  }

  @Test void summaryReportsUnknownScheduleWithOrWithoutRun() {
    var withRun = schedule("future-with-run","FUTURE_SCHEDULE_STATE",60);
    UUID completed = run(withRun,"SUCCEEDED");
    var withoutRun = schedule("future-without-run","FUTURE_SCHEDULE_STATE",60);

    assertThat(operations.status(withRun.source(),10,actor)).singleElement().satisfies(row ->
      assertThat(row).containsEntry("schedule_state","UNKNOWN").containsEntry("run_state","SUCCEEDED")
        .containsEntry("job_ref",completed));
    assertThat(operations.status(withoutRun.source(),10,actor)).singleElement().satisfies(row ->
      assertThat(row).containsEntry("schedule_state","UNKNOWN").containsEntry("job_ref",null));

    var reader = summaryReader();
    for (var schedule : List.of(withRun,withoutRun)) {
      assertThat(operations.summary(schedule.source(),null,10,reader))
        .containsEntry("status","UNKNOWN").containsEntry("partial",false);
    }
    assertThat(operations.summary(null,null,1,reader)).containsEntry("status","UNKNOWN");
  }

  @Test void verticalScheduleReportsItsNativeStateAndRetry() {
    var pending = verticalSchedule("vertical-retry",60);
    sql.sql("update ouf_ingestion.ing_schedule set activation_failures=1 where schedule_id=:id")
      .param("id",pending.id()).update();
    assertThat(operations.status(pending.source(),10,actor)).singleElement().satisfies(row ->
      assertThat(row).containsEntry("schedule_state","VERTICAL_ACTIVE")
        .containsEntry("scheduleRecoveryAction","AUTOMATIC_RETRY").containsKey("scheduleRetryAt"));
  }

  @Test void candidateAdmitsVerticalSlotsAndCountsDrainingRunsAndLeases() {
    sql.sql("truncate ouf_ingestion.ing_schedule,ouf_ingestion.ing_run cascade").update();
    sql.sql("update ouf_ingestion.runtime_pressure_policy set state='NORMAL',global_running_limit=1 where policy_key='GLOBAL'").update();
    UUID drainingRun = run(schedule("vertical-drain","DISABLED",180),"VERTICAL_DRAINING");
    var due = verticalSchedule("vertical-due",120);
    var csv = schedule("csv","ACTIVE",60);

    Duration lease = Duration.ofMinutes(1);
    assertThat(runs.claimDue("candidate-worker",lease)).isEmpty();
    sql.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where run_id=:run")
      .param("run",drainingRun).update();
    var claimed = runs.claimDue("candidate-worker",lease).orElseThrow();
    assertThat(claimed.scheduleId()).isEqualTo(due.id());
    assertThat(sql.sql("select state from ouf_ingestion.ing_schedule where schedule_id=:id")
      .param("id",due.id()).query(String.class).single()).isEqualTo("VERTICAL_ACTIVE");
    assertThat(runs.claimDue("other-worker",lease)).isEmpty();
    runs.releaseSchedule(claimed,true);
    assertThat(runs.claimDue("other-worker",lease).orElseThrow().scheduleId()).isEqualTo(csv.id());
  }

  private TrustedAuthorizationContext.Context summaryReader() {
    var owner = mock(OwnerAuthorization.class);
    when(owner.decide(eq("operations.status.read"),any()))
      .thenReturn(new AuthorizationDecision(true,"ALLOW","decision:fixture","fixture",1,"TENANT_OPERATIONAL",Map.of()));
    return new TrustedAuthorizationContext.Context("operator","HUMAN",tenant,Set.of("operations.status.read"),"decision:fixture",owner);
  }

  private record Schedule(UUID id, String source, UUID publication) {}

  private Schedule schedule(String source, String state, int dueSecondsAgo) {
    var schedule = new Schedule(UUID.randomUUID(),tenant + "-" + source,UUID.randomUUID());
    insertSchedule(schedule,state,dueSecondsAgo,null);
    return schedule;
  }

  private Schedule verticalSchedule(String source, int dueSecondsAgo) {
    var schedule = new Schedule(UUID.randomUUID(),tenant + "-" + source,UUID.randomUUID());
    sql.sql("""
      insert into ouf_ingestion.api_time_zero
        (tenant_id,source_id,collection,publication_id,publication_ref,receipt_id,completed_at)
      values (:tenant,:source,'fixture',:publication,'fixture',:receipt,transaction_timestamp())
      """).param("tenant",tenant).param("source",schedule.source()).param("publication",schedule.publication())
      .param("receipt",UUID.randomUUID()).update();
    insertSchedule(schedule,"ACTIVE",dueSecondsAgo,"""
      {"configuration":{"publishedBundle":{"extractionProfile":{"runtime":{"execution":{
        "acquisitionMode":"VERTICAL_SOURCE_V1","readParameters":{"api":{"collection":"fixture"}}
      }}}}}}
      """);
    return schedule;
  }

  private void insertSchedule(Schedule schedule, String state, int dueSecondsAgo, String bundle) {
    sql.sql("""
      insert into ouf_ingestion.ing_schedule
        (schedule_id,tenant_id,source_id,interval_seconds,next_run_at,state,publication_id,discovery_verified_at,discovered_bundle)
      values (:id,:tenant,:source,60,transaction_timestamp() - :age * interval '1 second',
        :state,:publication,transaction_timestamp(),cast(:bundle as jsonb))
      """).param("id",schedule.id()).param("tenant",tenant).param("source",schedule.source())
      .param("age",dueSecondsAgo).param("state",state).param("publication",schedule.publication())
      .param("bundle",bundle).update();
  }

  private UUID run(Schedule schedule, String state) {
    UUID id = UUID.randomUUID();
    sql.sql("""
      insert into ouf_ingestion.ing_run
        (run_id,tenant_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id,schedule_id,publication_id)
      values (:id,:tenant,:source,'bundle','1','checksum','MANAGED_ONCE',:state,'correlation',:schedule,:publication)
      """).param("id",id).param("tenant",tenant).param("source",schedule.source()).param("state",state)
      .param("schedule",schedule.id()).param("publication",schedule.publication()).update();
    return id;
  }

  private String persistedRunState(UUID id) {
    return sql.sql("select state from ouf_ingestion.ing_run where run_id=:id").param("id",id).query(String.class).single();
  }

  private static Map<String,Object> row(List<Map<String,Object>> page, UUID runId) {
    return page.stream().filter(row -> runId.equals(row.get("job_ref"))).findFirst().orElseThrow();
  }
}
