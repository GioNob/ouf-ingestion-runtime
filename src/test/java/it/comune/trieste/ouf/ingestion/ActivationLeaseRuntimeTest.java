package it.comune.trieste.ouf.ingestion;
import static org.assertj.core.api.Assertions.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;

@SpringBootTest
@org.springframework.test.annotation.DirtiesContext
class ActivationLeaseRuntimeTest {
 @DynamicPropertySource static void database(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_ING_DB_URL"));r.add("spring.datasource.username",()->required("OUF_ING_DB_USER"));r.add("spring.datasource.password",()->required("OUF_ING_DB_PASSWORD"));}
 @Autowired ActivationRepository activations;@Autowired RunStateRepository state;@Autowired RunExecutionRepository snapshots;@Autowired JdbcClient db;
 @BeforeEach void isolate(){db.sql("update ouf_ingestion.ing_schedule set state='DISABLED'").update();db.sql("update ouf_ingestion.runtime_pressure_policy set global_running_limit=128,soft_outbox_limit=1000,hard_outbox_limit=5000,recovery_outbox_limit=500,state='NORMAL' where policy_key='GLOBAL'").update();}
 @AfterEach void releaseFixtureSchedules(){db.sql("update ouf_ingestion.ing_schedule set state='DISABLED' where source_id like 'lease-%' or source_id like 'version-%'").update();}
 @Test void expiredPreflightResumesSameRunAndFencesOldWorker(){String source="lease-"+UUID.randomUUID();var a=PublishedActivation.decode(PublishedActivationTest.envelope(source,true,1),"tenant-a",PublishedActivationTest.JSON);activations.reconcile(a);var first=state.claimDue("old",Duration.ofMinutes(2)).orElseThrow();UUID run=state.createPreflightRun(first,a.execution(),"corr");db.sql("update ouf_ingestion.ing_schedule set lease_until=transaction_timestamp()-interval '1 second' where source_id=:s").param("s",source).update();var recovered=state.claimDue("new",Duration.ofMinutes(2)).orElseThrow();assertThat(state.createPreflightRun(recovered,a.execution(),"corr-retry")).isEqualTo(run);assertThatThrownBy(()->state.completePreflight(first,run)).hasMessage("ING_SCHEDULE_LEASE_LOST");state.completePreflight(recovered,run);activations.reconcile(a);assertThat(db.sql("select state from ouf_ingestion.ing_schedule where source_id=:s").param("s",source).query(String.class).single()).isEqualTo("DISABLED");assertThat(db.sql("select count(*) from ouf_ingestion.ing_run where source_id=:s").param("s",source).query(Integer.class).single()).isEqualTo(1);}
 @Test void publicationChangePreservesRunSnapshotAndRejectsRegression(){String source="version-"+UUID.randomUUID();var a=PublishedActivation.decode(PublishedActivationTest.envelope(source,false,1),"tenant-a",PublishedActivationTest.JSON);activations.reconcile(a);var claim=state.claimDue("worker",Duration.ofMinutes(2)).orElseThrow();UUID run=state.createPreflightRun(claim,a.execution(),"corr");state.completePreflight(claim,run);var b=PublishedActivation.decode(PublishedActivationTest.envelope(source,false,2),"tenant-a",PublishedActivationTest.JSON);activations.reconcile(b);activations.reconcile(a);assertThat(snapshots.bundle(run).checksum()).isEqualTo(a.execution().checksum());assertThat(db.sql("select publication_id from ouf_ingestion.ing_schedule where source_id=:s").param("s",source).query(UUID.class).single()).isEqualTo(b.publicationId());assertThat(state.claimDue("parallel",Duration.ofMinutes(2))).isEmpty();}
 private PublishedActivation withoutRetries(String source){
  var e=PublishedActivationTest.envelope(source,false,1);var b=PublishedActivation.map(e,"bundle");
  PublishedActivation.map(PublishedActivation.map(b,"syncProfile"),"operationalPolicy").put("maxRetryAttempts",0);
  PublishedActivationTest.hash(b);e.put("checksum",b.get("checksum"));
  var a=PublishedActivation.decode(e,"tenant-a",PublishedActivationTest.JSON);activations.reconcile(a);return a;
 }
 private Map<String,Object> schedule(String source){
  return db.sql("select state,activation_blocked,activation_failures,next_run_at-clock_timestamp() between interval '14 minutes' and interval '15 minutes' waits_quarter_hour from ouf_ingestion.ing_schedule where source_id=:s").param("s",source).query().singleRow();
 }
 private void elapse(String source){
  db.sql("update ouf_ingestion.ing_schedule set next_run_at=clock_timestamp(),activation_first_failure_at=clock_timestamp()-interval '25 hours' where source_id=:s").param("s",source).update();
 }
 /** Beyond the published budget the schedule asks every fifteen minutes, and the first answer resumes the cadence. */
 @Test void recurrentPreflightProbesEveryQuarterHourAfterItsBudgetAndResumesAlone(){
  String source="lease-retry-"+UUID.randomUUID();var a=withoutRetries(source);
  var outage=new RunCoordinator.Failure("ING_GATEWAY_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);
  for(int attempt=1;attempt<4;attempt++){
   var c=state.claimDue("worker",Duration.ofMinutes(2)).orElseThrow();
   UUID run=state.createPreflightRun(c,a.execution(),"corr");state.activationFailed(c,run,outage);
   assertThat(state.run(run)).containsEntry("state","FAILED");
   activations.reconcile(a);
   assertThat(schedule(source)).containsEntry("state","ACTIVE").containsEntry("activation_blocked",false)
     .containsEntry("activation_failures",attempt).containsEntry("waits_quarter_hour",true);
   assertThat(state.claimDue("early",Duration.ofMinutes(2))).isEmpty();
   elapse(source);
  }
  var c=state.claimDue("recovered",Duration.ofMinutes(2)).orElseThrow();
  UUID run=state.createPreflightRun(c,a.execution(),"corr");state.completePreflight(c,run);
  assertThat(schedule(source)).containsEntry("state","ACTIVE").containsEntry("activation_failures",0);
 }
 @Test void withdrawalOrRefusalDuringTheOutageStopsTheRecurrentPreflight(){
  var outage=new RunCoordinator.Failure("ING_GATEWAY_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofHours(30));
  String withdrawn="lease-retry-"+UUID.randomUUID();var a=withoutRetries(withdrawn);
  state.activationFailed(state.claimDue("worker",Duration.ofMinutes(2)).orElseThrow(),null,outage);
  assertThat(db.sql("select next_run_at>clock_timestamp()+interval '29 hours' from ouf_ingestion.ing_schedule where source_id=:s").param("s",withdrawn).query(Boolean.class).single()).isTrue();
  activations.reconcile(new PublishedActivation(a.publicationId(),1,withdrawn,"tenant-a",false,a.once(),a.intervalSeconds(),a.execution()));
  elapse(withdrawn);
  assertThat(state.claimDue("withdrawn",Duration.ofMinutes(2))).isEmpty();
  String refused="lease-retry-"+UUID.randomUUID();withoutRetries(refused);
  state.activationFailed(state.claimDue("worker",Duration.ofMinutes(2)).orElseThrow(),null,outage);
  elapse(refused);
  state.activationFailed(state.claimDue("worker",Duration.ofMinutes(2)).orElseThrow(),null,new RunCoordinator.Failure("ING_PREFLIGHT_FAILED",AdapterSpi.ErrorClass.CONFIGURATION,null));
  assertThat(schedule(refused)).containsEntry("state","PAUSED").containsEntry("activation_blocked",true);
  elapse(refused);
  assertThat(state.claimDue("refused",Duration.ofMinutes(2))).isEmpty();
 }
 /** Left out by Onboarding for a moment, not withdrawn: the cadence goes on when the source is listed again. */
 @Test void aRecurrentSourceLeftOutOfTheListResumesWhenItReturns() throws Exception {
  String source="lease-omitted-"+UUID.randomUUID();
  var envelope=PublishedActivationTest.envelope(source,false,1);
  var a=PublishedActivation.decode(envelope,"tenant-a",PublishedActivationTest.JSON);activations.reconcile(a);
  try(var owner=new PublicationOwner(envelope)){
   var coordinator=new RunCoordinator(state,owner.client,owner.client);
   owner.status=403;
   assertThat(coordinator.dispatchOne("worker")).isEmpty();
   assertThat(schedule(source)).containsEntry("state","ACTIVE").containsEntry("activation_blocked",false).containsEntry("activation_failures",1);
   elapse(source);
   db.sql("update ouf_ingestion.ing_schedule set discovery_verified_at=clock_timestamp()-interval '6 minutes' where source_id=:s").param("s",source).update();
   assertThat(coordinator.dispatchOne("missing")).isEmpty();
   var reader=new TrustedAuthorizationContext.Context("reader","HUMAN","tenant-a",Set.of(),"decision:synthetic");
   assertThat(new OperationalAwarenessService(db).status(source,1,reader)).singleElement().satisfies(row->
     assertThat(row).containsEntry("scheduleRecoveryAction","WAITING_FOR_PUBLICATION_VERIFICATION").containsKey("personMessage").doesNotContainKeys("retryAt","scheduleRetryAt"));
   owner.status=200;activations.reconcile(a);
   assertThat(coordinator.dispatchOne("returned")).isPresent();
   assertThat(schedule(source)).containsEntry("state","ACTIVE").containsEntry("activation_failures",0);
   // Withdrawn while it was missing: the list says so, and nothing starts.
   owner.withdraw();
   elapse(source);
   db.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where source_id=:s and state<>'FAILED'").param("s",source).update();
   assertThat(coordinator.dispatchOne("withdrawn")).isEmpty();
   assertThat(schedule(source)).containsEntry("state","PAUSED").containsEntry("activation_blocked",true);
   activations.reconcile(a);elapse(source);
   assertThat(coordinator.dispatchOne("listed")).isEmpty();
  }
 }
 private static String required(String n){String v=System.getenv(n);if(v==null)throw new IllegalStateException(n+" required");return v;}
}
