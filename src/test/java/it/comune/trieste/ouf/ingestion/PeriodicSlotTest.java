package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

class PeriodicSlotTest {
  private static JsonNode fixture(String name) throws Exception {
    try (var in = PeriodicSlotTest.class.getResourceAsStream("/periodic-"+name+"-c8.json")) {
      return parse(Objects.requireNonNull(in).readAllBytes());
    }
  }

  private static UUID id(JsonNode node,String key) { return UUID.fromString(str(node,key)); }

  @Test void exactGridIncludesLateTimeZeroAndCoalescesOnlyUnreservedIntervals() {
    var t0 = Instant.parse("2026-01-15T09:00:00.123456Z");
    var next = t0.plusSeconds(60);
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.deadline(t0,t0,60,t0.minusNanos(1000)));
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.deadline(t0,next,60,next.minusNanos(1000)));
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.deadline(t0,next.plusNanos(1000),60,next.plusSeconds(1)));
    assertEquals(new PeriodicSlot.Deadline(t0,0),PeriodicSlot.deadline(t0,t0,60,t0.plusSeconds(7200)));
    assertEquals(new PeriodicSlot.Deadline(next,0),PeriodicSlot.deadline(t0,next,60,next));
    assertEquals(new PeriodicSlot.Deadline(t0.plusSeconds(7200),119),
        PeriodicSlot.deadline(t0,next,60,t0.plusSeconds(7259)));
  }

  @Test void threeCanonicalRequestsAndCommandsMatchC8() throws Exception {
    var vector = fixture("slot");
    var proof = PeriodicPreflight.of(fixture("preflight").required("P"));
    assertEquals(str(vector,"queryHash"),h(PeriodicSlot.query(proof.scope())));
    assertEquals(vector.required("Q"),PeriodicSlot.query(proof.scope()));
    var t0 = Instant.parse("2026-01-15T09:00:00Z");
    var first = vector.at("/slots/0/request");
    var prior = new PeriodicSlot.Checkpoint(id(first,"scopeId"),0,0,null,null,null);
    assertEquals(3,vector.required("slots").size());
    for (int i=0;i<3;i++) {
      var item = vector.required("slots").required(i);
      var expected = item.required("request");
      var due = t0.plusSeconds(60L*i);
      UUID lot = id(expected.required("lot"),"lotId"), run = id(expected.required("lot"),"ingestionRunId");
      var actual = PeriodicSlot.request(proof,id(first,"publicationId"),id(first,"receiptId"),
          PeriodicSlot.deadline(t0,due,60,due).dueAt(),2,prior,expected.required("base"),lot,run);
      assertArrayEquals(canonical(expected),canonical(actual));
      assertEquals(str(item,"requestHash"),h(actual));
      assertEquals(str(expected,"commandHash"),h(obj().set("lot",actual.required("lot"))));
      prior = new PeriodicSlot.Checkpoint(prior.scopeId(),i+1,i+1,lot,run,
          h(JSON.getNodeFactory().textNode("outcome-"+(i+1))));
    }
  }

  @Test void noFallbackOnChangedHeadMissingReceiptOrInvalidIdentity() throws Exception {
    var p = PeriodicPreflight.of(fixture("preflight").required("P"));
    var r = fixture("slot").at("/slots/1/request");
    ObjectNode head = r.required("base").deepCopy();
    var prior = new PeriodicSlot.Checkpoint(id(r,"scopeId"),7,1,id(head,"lotId"),id(head,"ingestionRunId"),str(head,"outcomeHash"));
    var due = Instant.parse(str(r,"dueAt"));
    UUID publication = id(r,"publicationId"), receipt = id(r,"receiptId");
    UUID lot = id(r.required("lot"),"lotId"), run = id(r.required("lot"),"ingestionRunId");
    var valid = PeriodicSlot.request(p,publication,receipt,due,23,prior,head,lot,run);
    assertEquals(8,valid.path("snapshotGeneration").intValue());
    assertEquals(23,valid.at("/lot/revision").intValue());
    assertEquals(2,valid.at("/lot/sequenceNo").intValue());
    assertEquals(8,valid.required("lot").size());
    for (var bad : List.of(fixture("slot").at("/slots/0/request/base"),head.deepCopy().put("sequenceNo",2),
        head.deepCopy().putNull("lotId"),head.deepCopy().put("visibleHash",str(head,"outcomeHash")),
        head.deepCopy().put("partitionKey","other"),head.deepCopy().put("extra",false),without(head,"scope"))) {
      assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.request(p,publication,receipt,due,2,prior,bad,lot,run));
    }
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.request(p,publication,null,due,2,prior,head,lot,run));
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.request(p,publication,receipt,due,2,prior,head,run,run));
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.request(p,new UUID(0,0),receipt,due,2,prior,head,lot,run));
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlot.request(p,publication,receipt,due,0,prior,head,lot,run));
  }

  @Test void disabledAndPartialProfilesCannotEvenQueryTheScheduler() {
    var runs = new RunStateRepository(null,JSON);
    assertTrue(runs.claimPeriodicDue("off",Duration.ofMinutes(2)).isEmpty());
    runs.configurePeriodic(PeriodicProfile.empty(),null,true,true,true,false,true,true,true);
    assertTrue(runs.claimPeriodicDue("no-iam",Duration.ofMinutes(2)).isEmpty());
    assertThrows(IllegalArgumentException.class,() -> new PeriodicProfile("tenant","{\"source\":{}}"));
  }

  @Test void vetoDuringReadsChangesOnlyTheAffectedSourceFence() throws Exception {
    var scope = fixture("slot").at("/Q/scope");
    var root = obj();
    String before = PeriodicSlotDispatcher.sourceEvidence(root,scope);
    var event = root.putObject("AUTHORIZATION").putObject("one").put("tenant",str(scope,"tenant"))
        .put("eventId",UUID.randomUUID().toString()).put("sourceId","other").put("allowed",false);
    assertEquals(before,PeriodicSlotDispatcher.sourceEvidence(root,scope));
    event.put("sourceId",str(scope,"sourceId"));
    assertNotEquals(before,PeriodicSlotDispatcher.sourceEvidence(root,scope));
    root.putObject("conflicts").put(h(arr().add(str(scope,"tenant")).add(str(scope,"sourceId"))),"collision");
    assertThrows(IllegalArgumentException.class,() -> PeriodicSlotDispatcher.sourceEvidence(root,scope));
  }

  @Test void headUsesOnlyTheReaderScopeAndDoesNotRetryOrInventZeroOnTimeout() throws Exception {
    var scope = fixture("slot").at("/Q/scope");
    var directory = Files.createTempDirectory("periodic-reader-");
    var projected = directory.resolve("ouf.udp.lot.ingestion.head.read");
    var calls = new ArrayList<java.net.http.HttpRequest>();
    try {
      Files.writeString(projected,"synthetic");
      var credentials = new LotCredentials(directory,digest(new byte[]{1}));
      var client = new PublicationGatewayClient(JSON,"https://gateway.invalid",directory.resolve("unused").toString(),
          str(scope,"tenant"),(request,handler) -> {
            calls.add(request);
            return CompletableFuture.failedFuture(new HttpTimeoutException("synthetic"));
          });
      assertThrows(RuntimePorts.GatewayFailure.class,() -> client.lotHead(scope,credentials));
      var call = calls.getFirst();
      assertEquals("POST",call.method());
      assertEquals("/api/internal/v1/udp/lot-head/INGESTION",call.uri().getRawPath());
      assertTrue(call.uri().getRawQuery()==null && call.headers().firstValue("Idempotency-Key").isEmpty());
      assertEquals((long)canonical(PeriodicSlot.query(scope)).length,call.bodyPublisher().orElseThrow().contentLength());
      ObjectNode wrong = scope.deepCopy();
      assertThrows(IllegalArgumentException.class,() -> client.lotHead(wrong.put("tenant","other"),credentials));
      ObjectNode large = scope.deepCopy();
      assertThrows(IllegalArgumentException.class,() -> client.lotHead(large.put("sourceId","x".repeat(4096)),credentials));
      assertEquals(1,calls.size());
    } finally {
      Files.deleteIfExists(projected);
      Files.deleteIfExists(directory);
    }
  }

  private static final class Bank {
    final DriverManagerDataSource ds = new DriverManagerDataSource(env("OUF_ING_DB_URL"),env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD"));
    final JdbcClient db = JdbcClient.create(ds);
    final DataSourceTransactionManager manager = new DataSourceTransactionManager(ds);
    final TransactionTemplate tx = new TransactionTemplate(manager);
    final PeriodicFixture f = PeriodicFixture.slot();
    final PeriodicPreflight p = f.proof;
    final PublishedActivation publication = f.mappingPublication(f.active);
    final PeriodicReservationRepository reservations = new PeriodicReservationRepository(db);
    final RunStateRepository runs = new RunStateRepository(db,JSON);
    final PeriodicScheduleRepository schedules;
    final PeriodicSlotRepository slots = new PeriodicSlotRepository(db,runs,JSON);
    final PeriodicSlotRepository replica = new PeriodicSlotRepository(JdbcClient.create(ds),runs,JSON);
    final MappingInstallation peer;

    Bank(Path dir) {
      Flyway.configure().dataSource(ds).schemas("ouf_ingestion").target("31").load().migrate();
      peer=f.replica(dir,reservations);
      var provider=new StaticListableBeanFactory(Map.of("peer",peer)).getBeanProvider(MappingInstallation.class);
      var commits=new PeriodicCommit(manager,provider,reservations);
      schedules=new PeriodicScheduleRepository(db,JSON,commits);
      runs.configurePeriodic(f.profile,commits,true,true,true,true,true,true,true);
      assertTrue(tx.execute(status -> peer.receive(p)).booleanValue());
      f.attest(peer.compatibility(f.candidate,p.body()));
      tx.executeWithoutResult(status -> reservations.observe(publication,p.scope()));
      var missing=new PublishedActivation(publication.publicationId(),1,f.source,f.tenant,true,false,
          publication.intervalSeconds(),publication.execution());
      var verification=reservations.beginVerification(p).orElseThrow();
      var until=peer.verifyPeriodicPublication(publication,p);
      assertThrows(IllegalArgumentException.class,()->schedules.reconcile(missing,p,verification,until));
      assertEquals(0,count(db,f.source));
      schedules.reconcile(publication,p,verification,until);
      Flyway.configure().dataSource(ds).schemas("ouf_ingestion").load().migrate();
    }

    String block() {
      return db.sql("select coalesce(periodic_block_code,'') from ouf_ingestion.ing_schedule where source_id=:s")
          .param("s",f.source).query(String.class).single();
    }
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void discoverySuspensionFencesLateFailureWithoutLosingBudget(@TempDir Path dir) {
    var b=new Bank(dir);
    var a=b.slots.claim("first").orElseThrow();
    var verification=b.reservations.beginVerification(b.p).orElseThrow();
    b.tx.executeWithoutResult(status->b.schedules.failed(b.publication,b.p,verification,
        new RuntimePorts.GatewayFailure("ING_ACTIVATION_GATEWAY_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE)));
    var lost=assertThrows(IllegalStateException.class,()->b.tx.executeWithoutResult(status->b.slots.renew(a,b.p)));
    b.tx.executeWithoutResult(status->b.slots.failed(a,lost));
    assertEquals("",b.block());
    assertTrue(b.replica.claim("suspended").isEmpty());
    b.db.sql("update ouf_ingestion.periodic_reservation set verification_retry_at=clock_timestamp() where source_id=:s")
        .param("s",b.f.source).update();
    b.schedules.reconcile(b.publication,b.p,b.reservations.beginVerification(b.p).orElseThrow(),
        b.peer.verifyPeriodicPublication(b.publication,b.p));
    var next=b.replica.claim("resumed").orElseThrow();
    assertTrue(next.claim().generation()>a.claim().generation());
    assertEquals(a.number()+1,next.number());
    assertEquals(a.claim().dueAt(),next.claim().dueAt());
    assertEquals(a.receipt(),next.receipt());
    assertEquals(a.origin(),next.origin());
    assertEquals(0,count(b.db,b.f.source));
  }

  private static Optional<UUID> dispatch(Bank b,Path dir,List<String> calls,Runnable onActive) throws Exception {
    var client=PeriodicSlotDispatchTest.gateway(b.f,dir,calls,onActive);
    var reader=b.f.replica(dir,b.reservations,client);
    var provider=new StaticListableBeanFactory(Map.of("reader",reader)).getBeanProvider(MappingInstallation.class);
    // Standalone test, reproduce the method transaction boundaries without a Spring proxy.
    var slots=new PeriodicSlotRepository(b.db,b.runs,JSON){
      @Override public Instant renew(Attempt a,PeriodicPreflight p){
        return b.tx.execute(status->super.renew(a,p));
      }
      @Override public void failed(Attempt a,RuntimeException failure){
        b.tx.executeWithoutResult(status->super.failed(a,failure));
      }
      @Override public UUID prepare(Attempt a,PeriodicPreflight p,PublicationGatewayClient.VerifiedSlot v){
        return b.tx.execute(status->super.prepare(a,p,v));
      }
    };
    var dispatcher=new PeriodicSlotDispatcher(b.f.profile,b.reservations,slots,client,provider,"reader-i");
    return dispatcher.dispatch("reader");
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void expiredHeadsBlockUntilRequalificationAcrossRestart(@TempDir Path dir) throws Exception {
    var b=new Bank(dir);
    var calls=new ArrayList<String>();
    var now=Instant.now();
    PeriodicSlotDispatchTest.decisions(b.f,b.peer,now.minusSeconds(120),now.minusSeconds(60));
    assertTrue(dispatch(b,dir,calls,()->{}).isEmpty());
    assertTrue(calls.isEmpty());
    assertEquals("ING_PERIODIC_REQUALIFICATION_REQUIRED",b.block());
    assertTrue(b.replica.claim("restart").isEmpty());
    assertEquals(0,count(b.db,b.f.source));
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void vetoDuringDispatchLeavesNoPersistentSlot(@TempDir Path dir) throws Exception {
    var b=new Bank(dir);
    var calls=new ArrayList<String>();
    var now=Instant.now();
    PeriodicSlotDispatchTest.decisions(b.f,b.peer,now.minusSeconds(1),now.plusSeconds(600));
    assertTrue(dispatch(b,dir,calls,()->PeriodicSlotDispatchTest.deny(b.f,b.peer,now)).isEmpty());
    assertThrows(IllegalArgumentException.class,()->b.peer.authority.preventive(b.p));
    assertEquals(1,calls.size());
    assertTrue(calls.getFirst().endsWith("/active"));
    assertEquals(0,count(b.db,b.f.source));
    assertTrue(b.db.sql("""
        select z.run_id is null and z.periodic_t0=s.next_run_at and s.lease_owner is null
          and s.periodic_block_code is not null and s.periodic_attempts=1
          and not exists(select 1 from ouf_ingestion.periodic_slot where source_id=:s)
        from ouf_ingestion.ing_schedule s join ouf_ingestion.api_time_zero z using(source_id)
        where s.source_id=:s
        """).param("s",b.f.source).query(Boolean.class).single());
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void pressureStatesAndExhaustionSurviveClaimRefresh(@TempDir Path dir) {
    var b=new Bank(dir);
    var db=b.db;
    String policy=" from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL'";
    int original=db.sql("select recovery_outbox_limit"+policy).query(Integer.class).single();
    String state=db.sql("select state"+policy).query(String.class).single();
    try {
      // V13 permits a dedicated recovery threshold below the empty backlog.
      db.sql("update ouf_ingestion.runtime_pressure_policy set state='HARD_PRESSURE',recovery_outbox_limit=-1 where policy_key='GLOBAL'").update();
      assertTrue(b.slots.claim("hard").isEmpty());
      assertEquals("HARD_PRESSURE",db.sql("select state"+policy).query(String.class).single());
      db.sql("update ouf_ingestion.runtime_pressure_policy set recovery_outbox_limit=0 where policy_key='GLOBAL'").update();
      assertTrue(b.slots.claim("recovering").isEmpty());
      assertEquals("RECOVERY",db.sql("select state"+policy).query(String.class).single());
    } finally {
      db.sql("update ouf_ingestion.runtime_pressure_policy set state=:state,recovery_outbox_limit=:limit where policy_key='GLOBAL'")
          .param("state",state).param("limit",original).update();
    }
    db.sql("""
        update ouf_ingestion.ing_schedule set periodic_attempts=128,periodic_started_at=clock_timestamp()
        where source_id=:s
        """).param("s",b.f.source).update();
    assertTrue(b.slots.claim("exhausted").isEmpty());
    assertTrue(b.replica.claim("restart").isEmpty());
    assertEquals("ING_PERIODIC_SLOT_EXHAUSTED",b.block());
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void populatedV31TwoWorkersExpiredLeaseAtomicRollbackAndRestart(@TempDir Path dir) throws Exception {
    var b=new Bank(dir);
    var db=b.db;
    var tx=b.tx;
    var p=b.p;
    var publication=b.publication;
    var slots=b.slots;
    var replica=b.replica;
    String source=b.f.source,tenant=b.f.tenant;
    // Age the untouched synthetic calendar before the first claim. No sleeps.
    tx.executeWithoutResult(status -> {
      db.sql("update ouf_ingestion.api_time_zero set periodic_t0=periodic_t0-interval '6 minutes' where source_id=:s")
          .param("s",source).update();
      db.sql("update ouf_ingestion.ing_schedule set next_run_at=next_run_at-interval '6 minutes' where source_id=:s")
          .param("s",source).update();
    });
    var t0 = db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single();
    db.sql("insert into ouf_ingestion.source_health(source_id,retry_not_before) values(:s,clock_timestamp()+interval '1 hour')")
        .param("s",source).update();
    assertTrue(slots.claim("delayed").isEmpty());
    db.sql("update ouf_ingestion.source_health set retry_not_before=null where source_id=:s").param("s",source).update();
    PeriodicSlotRepository.Attempt stale;
    try (var pool = Executors.newFixedThreadPool(2)) {
      var one = pool.submit(() -> slots.claim("one"));
      var two = pool.submit(() -> replica.claim("two"));
      var winners = List.of(one.get(15,TimeUnit.SECONDS),two.get(15,TimeUnit.SECONDS)).stream()
          .flatMap(Optional::stream).toList();
      assertEquals(1,winners.size());
      stale = winners.getFirst();
    }
    assertEquals(publication,slots.publication(stale));
    assertEquals(t0.toInstant(),stale.origin());
    tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      db.sql("update ouf_ingestion.ing_schedule set lease_until=clock_timestamp()-interval '1 second' where source_id=:s")
          .param("s",source).update();
    });
    var retry = replica.claim("replacement").orElseThrow();
    assertTrue(retry.claim().generation()>stale.claim().generation());
    assertEquals(2,retry.number());
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> slots.renew(stale,p)));
    tx.executeWithoutResult(status -> replica.failed(retry,new LotRuntime.Transient(Duration.ofHours(2))));
    assertTrue(slots.claim("early").isEmpty());
    assertTrue(db.sql("""
        select periodic_retry_at>clock_timestamp()+interval '119 minutes' and next_run_at=periodic_t0
        from ouf_ingestion.ing_schedule join ouf_ingestion.api_time_zero using(source_id) where source_id=:s
        """).param("s",source).query(Boolean.class).single());
    db.sql("update ouf_ingestion.ing_schedule set periodic_retry_at=clock_timestamp() where source_id=:s")
        .param("s",source).update();
    var current = slots.claim("resumed").orElseThrow();
    assertEquals(3,current.number());
    var client=PeriodicSlotDispatchTest.gateway(b.f,dir,new ArrayList<>(),()->{});
    var reader=b.f.replica(dir,b.reservations,client);
    PeriodicSlotDispatchTest.decisions(b.f,reader,Instant.now().minusSeconds(1),p.expiresAt());
    var verified=client.verifySlot(publication,p,reader,()->tx.executeWithoutResult(status->slots.renew(current,p)));
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> slots.prepare(stale,p,verified)));
    tx.executeWithoutResult(status -> {
      slots.prepare(current,p,verified);
      status.setRollbackOnly();
    });
    assertEquals(0,count(db,source));
    var schedule = current.claim().scheduleId();
    assertTrue(slots.pending(schedule).isEmpty());
    UUID run = tx.execute(status -> slots.prepare(current,p,verified));
    // Lost reply after commit. A late failure cannot clear or move the committed slot.
    tx.executeWithoutResult(status -> replica.failed(current,new LotRuntime.Transient(null)));
    var saved = replica.pending(schedule).orElseThrow();
    assertArrayEquals(canonical(saved),canonical(slots.pending(schedule).orElseThrow()));
    assertEquals(run,id(saved.required("lot"),"ingestionRunId"));
    assertEquals(t0.toInstant().toString(),str(saved,"dueAt"));
    assertEquals(1,count(db,source));
    assertEquals(1,db.sql("""
        select count(*) from ouf_ingestion.ing_run r join ouf_ingestion.ing_partition p using(run_id)
        join ouf_ingestion.runtime_configuration_snapshot x using(run_id)
        join ouf_ingestion.periodic_slot l using(run_id) join ouf_ingestion.api_time_zero z using(run_id)
        join ouf_ingestion.ing_schedule s on s.schedule_id=l.schedule_id
        where r.run_id=:run and r.phase='FULL_SNAPSHOT' and r.state='PREFLIGHT' and p.state='PREFLIGHT'
          and p.partition_key='default' and x.snapshot_json=s.discovered_bundle and l.due_at=z.periodic_t0
          and s.next_run_at=l.due_at+interval '120 seconds' and z.checkpoint_ref is null
          and l.sequence_no=1 and l.snapshot_generation=1
        """).param("run",run).query(Integer.class).single());
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status ->
        new RunExecutionRepository(db,JSON).claimLot(run,"default","no-items",publication.execution())));
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> slots.prepare(current,p,verified)));
    assertEquals(1,count(db,source));
    assertThrows(IllegalArgumentException.class,() -> b.reservations.predecessorChecksums(""));
    assertTrue(replica.claim("open").isEmpty());

    // Simulate only the downstream checkpoint boundary (tasks 62/63).
    String outcome = h(JSON.getNodeFactory().textNode("synthetic-outcome"));
    tx.executeWithoutResult(status -> completedFixture(db,saved,outcome));
    // A changed bundle, scope UUID and fresh due time cannot buy K another sequence 1.
    assertThrows(org.springframework.dao.DataIntegrityViolationException.class,() -> tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      var other = new ExecutionBundle("other","2",digest(new byte[]{2}),source,"PULL",
          publication.execution().bindingRef(),publication.execution().configuration());
      var duplicate = new RunStateRepository.ScheduleClaim(schedule,tenant,source,120,"changed",
          UUID.randomUUID(),other.checksum(),t0.plusSeconds(120),current.claim().generation());
      UUID secondRun = UUID.randomUUID();
      b.runs.insertPreflight(duplicate,other,"synthetic",secondRun);
      db.sql("""
          insert into ouf_ingestion.periodic_slot(run_id,schedule_id,due_at,skipped_intervals,
            tenant_id,source_id,type_code,partition_key,scope_id,snapshot_generation,sequence_no,lot_id,
            request_body,request_hash,command_hash)
          select :newRun,schedule_id,due_at+interval '120 seconds',0,tenant_id,source_id,type_code,partition_key,
            :newScope,1,sequence_no,:newLot,request_body,request_hash,command_hash
          from ouf_ingestion.periodic_slot where run_id=:run
          """).param("newRun",secondRun).param("newScope",UUID.randomUUID()).param("newLot",UUID.randomUUID())
          .param("run",run).update();
    }));
    assertEquals(1,count(db,source));
    assertTrue(slots.claim("no-receipt").isEmpty());
    db.sql("update ouf_ingestion.periodic_slot set receipt_ack_at=clock_timestamp() where run_id=:run")
        .param("run",run).update();
    var successor = slots.claim("successor").orElseThrow();
    assertThrows(IllegalArgumentException.class,() -> tx.executeWithoutResult(status ->
        slots.prepare(successor,p,verified))); // old zero is no longer an admissible response
    assertEquals(1,count(db,source));
    var head = new PeriodicSlot.Checkpoint(id(saved,"scopeId"),1,1,id(saved.required("lot"),"lotId"),run,outcome);
    var second = tx.execute(status -> slots.prepare(successor,p,
        new PublicationGatewayClient.VerifiedSlot(verified.revision(),verified.until(),head.base(p.scope()))));
    var next = replica.pending(schedule).orElseThrow();
    assertNotEquals(run,second);
    assertEquals(saved.required("scopeId"),next.required("scopeId"));
    assertEquals(2,next.at("/lot/sequenceNo").intValue());
    assertEquals(2,next.path("snapshotGeneration").intValue());
    assertEquals(2,count(db,source));
    assertTrue(db.sql("""
        select z.run_id=:first and l.skipped_intervals>=2
          and l.due_at=z.periodic_t0+(1+l.skipped_intervals)*interval '120 seconds'
        from ouf_ingestion.periodic_slot l join ouf_ingestion.api_time_zero z using(tenant_id,source_id)
        where l.run_id=:second
        """).param("first",run).param("second",second).query(Boolean.class).single());
  }

  private static void completedFixture(JdbcClient db,JsonNode request,String outcome) {
    var lot = request.required("lot");
    UUID run = id(lot,"ingestionRunId"), scope = id(request,"scopeId");
    db.sql("""
        insert into ouf_ingestion.api_cursor(scope_id,tenant_id,source_id,collection,epoch,binding_ref,
            confirmed_page,last_page,snapshot_generation,snapshot_completed_at)
        select :scope,tenant_id,source_id,'test','test','gateway://sources/test',2,2,1,clock_timestamp()
        from ouf_ingestion.ing_run where run_id=:r
        """).param("scope",scope).param("r",run).update();
    db.sql("""
        insert into ouf_ingestion.api_snapshot(scope_id,generation,epoch,publication_ref,state,base_page,applied_page,delta_mode)
        values(:scope,1,'test',:ref,'COMPLETE',0,2,'SNAPSHOT')
        """).param("scope",scope).param("ref",str(lot.required("scope"),"bundleRef")).update();
    db.sql("""
        insert into ouf_ingestion.checkpoint_history(checkpoint_id,run_id,partition_key,sequence_no,checkpoint_json)
        values(:id,:run,'default',1,cast(:proof as jsonb))
        """).param("id",UUID.randomUUID()).param("run",run).param("proof",obj().put("scopeId",scope.toString())
        .put("page",2).put("lotHash",h(lot)).toString()).update();
    db.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where run_id=:r").param("r",run).update();
    db.sql("update ouf_ingestion.ing_partition set state='SUCCEEDED' where run_id=:r").param("r",run).update();
    db.sql("update ouf_ingestion.api_time_zero set checkpoint_ref=:ref,completed_at=clock_timestamp() where run_id=:r")
        .param("ref","api-position:"+scope+"/2").param("r",run).update();
    db.sql("update ouf_ingestion.periodic_slot set outcome_hash=:h,reconciled_at=clock_timestamp() where run_id=:r")
        .param("h",outcome).param("r",run).update();
  }

  private static int count(JdbcClient db,String source) {
    return db.sql("select count(*) from ouf_ingestion.ing_run where source_id=:s").param("s",source)
        .query(Integer.class).single();
  }

  private static String env(String name) { return Objects.requireNonNull(System.getenv(name),name); }
}
