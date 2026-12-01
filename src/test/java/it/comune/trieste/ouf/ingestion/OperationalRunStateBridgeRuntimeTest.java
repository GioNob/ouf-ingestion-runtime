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
    var drain = schedule("vertical-drain","VERTICAL_ACTIVE",120);
    var active = schedule("vertical-active","VERTICAL_ACTIVE",90);
    var csv = schedule("csv","DISABLED",60);
    var future = schedule("future","ACTIVE",60);
    UUID drainingRun = run(drain,"VERTICAL_DRAINING");
    // V30 uses VERTICAL_ACTIVE on schedules. Also exercise the alias on a future run.
    UUID activeRun = run(active,"VERTICAL_ACTIVE");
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
    assertThat(row(status,drainingRun)).containsEntry("schedule_state","ACTIVE").containsEntry("scheduleRecoveryAction","NONE");
    assertThat(row(history,drainingRun)).containsEntry("scheduleRecoveryAction","NONE");
    assertThat(row(status,unknownRun)).containsEntry("health_state","UNKNOWN");
    assertThat(output.getAll()).contains("ING_RUN_STATE_UNKNOWN runId=" + unknownRun);

    var reader = summaryReader();
    assertThat(operations.summary(future.source(),null,10,reader))
      .containsEntry("status","UNKNOWN").containsEntry("partial",false);
    assertThat(operations.summary(active.source(),null,10,reader)).containsEntry("status","HEALTHY");

    var lifecycle = new RunLifecycleService(sql,json,refs -> {},transactions);
    for (var expected : Map.of(drainingRun,"DRAINING",activeRun,"RUNNING",unknownRun,"BLOCKED").entrySet()) {
      assertThat(lifecycle.view(expected.getKey(),actor)).containsEntry("state",expected.getValue());
      assertThat(runs.run(expected.getKey())).containsEntry("state",expected.getValue());
    }
    assertThat(persistedRunState(drainingRun)).isEqualTo("VERTICAL_DRAINING");
    assertThat(persistedRunState(activeRun)).isEqualTo("VERTICAL_ACTIVE");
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

  @Test void schedulerKeepsVerticalSlotsAndRunsOutsideLegacyAdmission() {
    // Scheduler admission is global. The fixture and its constraints roll back together.
    sql.sql("truncate ouf_ingestion.ing_schedule,ouf_ingestion.ing_run cascade").update();
    sql.sql("update ouf_ingestion.runtime_pressure_policy set state='NORMAL',global_running_limit=1 where policy_key='GLOBAL'").update();
    var drain = schedule("vertical-drain","VERTICAL_ACTIVE",180);
    var active = schedule("vertical-active","VERTICAL_ACTIVE",120);
    var leased = schedule("vertical-leased","VERTICAL_ACTIVE",110);
    sql.sql("""
      update ouf_ingestion.ing_schedule set lease_owner='vertical-worker',lease_until=transaction_timestamp()+interval '5 minutes'
      where schedule_id=:id
      """).param("id",leased.id()).update();
    var typed = schedule("vertical-typed","ACTIVE",100);
    sql.sql("""
      update ouf_ingestion.ing_schedule set discovered_bundle=
        '{"configuration":{"publishedBundle":{"extractionProfile":{"runtime":{"execution":{"acquisitionMode":"VERTICAL_SOURCE_V1"}}}}}}'
      where schedule_id=:id
      """).param("id",typed.id()).update();
    var csv = schedule("csv","ACTIVE",60);
    schedule("csv-waiting","ACTIVE",45);
    UUID drainingRun = run(drain,"VERTICAL_DRAINING");
    UUID activeRun = run(active,"VERTICAL_ACTIVE");
    UUID runningRun = run(schedule("vertical-running","DISABLED",60),"RUNNING");
    sql.sql("""
      insert into ouf_ingestion.runtime_configuration_snapshot
        (snapshot_id,run_id,bundle_id,bundle_version,bundle_checksum,snapshot_json)
      values (:id,:run,'bundle','1','checksum','{"acquisitionMode":"VERTICAL_SOURCE_V1"}')
      """).param("id",UUID.randomUUID()).param("run",runningRun).update();
    UUID legacyRun = run(schedule("already-admitted","DISABLED",60),"DRAINING");

    Duration lease = Duration.ofMinutes(1);
    assertThat(runs.claimDue("bridge-worker",lease)).isEmpty();
    sql.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where run_id=:run")
      .param("run",legacyRun).update();
    assertThat(runs.claimDue("bridge-worker",lease).orElseThrow().scheduleId()).isEqualTo(csv.id());
    assertThat(runs.claimDue("other-worker",lease)).isEmpty();
    for (var vertical : List.of(drain,active)) {
      assertThat(sql.sql("select state,lease_owner from ouf_ingestion.ing_schedule where schedule_id=:id")
        .param("id",vertical.id()).query().singleRow())
        .containsEntry("state","VERTICAL_ACTIVE").containsEntry("lease_owner",null);
    }
    assertThat(sql.sql("select state,lease_owner from ouf_ingestion.ing_schedule where schedule_id=:id")
      .param("id",leased.id()).query().singleRow())
      .containsEntry("state","VERTICAL_ACTIVE").containsEntry("lease_owner","vertical-worker");
    assertThat(persistedRunState(drainingRun)).isEqualTo("VERTICAL_DRAINING");
    assertThat(persistedRunState(activeRun)).isEqualTo("VERTICAL_ACTIVE");
    assertThat(persistedRunState(runningRun)).isEqualTo("RUNNING");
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
    sql.sql("""
      insert into ouf_ingestion.ing_schedule
        (schedule_id,tenant_id,source_id,interval_seconds,next_run_at,state,publication_id,discovery_verified_at)
      values (:id,:tenant,:source,60,transaction_timestamp() - :age * interval '1 second',:state,:publication,transaction_timestamp())
      """).param("id",schedule.id()).param("tenant",tenant).param("source",schedule.source())
      .param("age",dueSecondsAgo).param("state",state).param("publication",schedule.publication()).update();
    return schedule;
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
