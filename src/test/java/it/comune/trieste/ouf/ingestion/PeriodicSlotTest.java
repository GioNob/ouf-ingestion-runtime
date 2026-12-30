package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpTimeoutException;
import java.nio.file.Files;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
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
    runs.configurePeriodic(PeriodicProfile.empty(),true,true,true,false,true,true,true);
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

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_SLOT_FIXTURE",matches="synthetic")
  void populatedV31TwoWorkersExpiredLeaseAtomicRollbackAndRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
    var ds = new DriverManagerDataSource(env("OUF_ING_DB_URL"),env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD"));
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").target("31").load().migrate();
    var db = JdbcClient.create(ds);
    // This version starts only after its migrations. The populated V31 borrows the V37 clock, then migrates for real.
    db.sql("alter table ouf_ingestion.periodic_reservation add column verification_started_at timestamptz").update();
    var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    String source = "slot-"+UUID.randomUUID();
    ObjectNode body = fixture("preflight").required("P").deepCopy();
    body.withObject("/scope").put("sourceId",source);
    var until = db.sql("select clock_timestamp()+interval '6 hours'").query(OffsetDateTime.class).single().toInstant();
    var p = PeriodicPreflight.of(body.put("expiresAt",until.toString()).put("attestationExpiresAt",until.toString()));
    String tenant = str(p.scope(),"tenant");
    var profile = new PeriodicProfile(tenant,obj().set(source,obj().put("typeCode","Sportello")
        .put("collection","synthetic").put("bindingRef","gateway://sources/synthetic")).toString());
    var reservations = new PeriodicReservationRepository(db);
    var schedules = new PeriodicScheduleRepository(db,JSON);
    var publication = publication(p);
    assertTrue(tx.execute(status -> reservations.receive(p)).booleanValue());
    reservations.checked(p);
    tx.executeWithoutResult(status -> reservations.observe(publication,p.scope()));
    var missing = new PublishedActivation(publication.publicationId(),1,source,tenant,true,false,60,publication.execution());
    var verification = reservations.beginVerification(p).orElseThrow();
    assertThrows(IllegalArgumentException.class,() -> tx.executeWithoutResult(status ->
        schedules.reconcile(missing,p,verification,until)));
    assertEquals(0,count(db,source));
    tx.executeWithoutResult(status -> schedules.reconcile(publication,p,verification,until));
    db.sql("alter table ouf_ingestion.periodic_reservation drop column verification_started_at").update();
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").target("36").load().migrate();
    var jdbc=new org.springframework.jdbc.core.JdbcTemplate(ds);
    var mandate=CodelistExchangeTest.fresh();
    var uuid=UUID.randomUUID();
    var legacy=mandate.deepCopy().put("operationId",uuid.toString());
    String previous=h(arr().add(legacy.required("lotRef")).add(legacy.required("generation")));
    jdbc.update("""
        insert into ouf_ingestion.codelist_work(tenant,source_id,work_key,kind,operation_id,dependency,request,
          started_at,attempts,cumulative,fence)
        values(?,?,?,'FIRST_LOT',?,?,?,now(),1,1,7)
        """,str(legacy,"tenant"),str(legacy,"sourceId"),previous,uuid,str(legacy,"epoch"),canonical(legacy));
    var finalPage=CodelistExchangeTest.fixture("SNAPSHOT").at("/response/body/page");
    ObjectNode oldPage=finalPage.deepCopy();
    oldPage.put("next","c1").put("hasMore",true).put("snapshotComplete",false).putArray("items");
    var legacyCheckpoint=obj().put("pages",1).put("next","c1").put("snapshotId",str(oldPage,"snapshotId"))
        .put("snapshotAt",str(oldPage,"snapshotAt")).put("chain",h(arr().addNull().add(h(oldPage))));
    jdbc.update("update ouf_ingestion.codelist_work set checkpoint=? where work_key=?",canonical(legacyCheckpoint),previous);
    jdbc.update("""
        insert into ouf_ingestion.codelist_first_page(tenant,source_id,work_key,ordinal,evidence_ref,expires_at,digest,content)
        values(?,?,?,1,?,?::timestamptz,?,?)
        """,str(legacy,"tenant"),str(legacy,"sourceId"),previous,str(legacy,"evidenceRef"),str(legacy,"expiresAt"),
        h(oldPage),canonical(oldPage));
    db.sql("""
        update ouf_ingestion.ing_schedule set periodic_block_code='ING_ACTIVATION_GATEWAY_401',
          periodic_attempts=7,periodic_retry_at=now()+interval '2 hours' where source_id=:s
        """).param("s",source).update();
    db.sql("update ouf_ingestion.periodic_reservation set verification_block_code='ING_ACTIVATION_GATEWAY_425' where source_id=:s")
        .param("s",source).update();
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").load().migrate();
    assertTrue(db.sql("""
        select periodic_block_code is null and periodic_attempts=7 and periodic_retry_at>now()+interval '119 minutes'
        from ouf_ingestion.ing_schedule where source_id=:s
        """).param("s",source).query(Boolean.class).single());
    assertTrue(db.sql("select verification_block_code is null from ouf_ingestion.periodic_reservation where source_id=:s")
        .param("s",source).query(Boolean.class).single());
    var owner=org.mockito.Mockito.mock(CodelistPrepublicationReader.Source.class);
    org.mockito.Mockito.when(owner.probeMandate(mandate,8)).thenReturn(CodelistRecoveryRuntimeTest.mandateProbe(mandate,8,"CURRENT"));
    org.mockito.Mockito.when(owner.authorized(mandate)).thenReturn(true);
    org.mockito.Mockito.when(owner.authorizedSnapshot(mandate,"c1",8))
        .thenReturn(finalPage);
    var reader=new CodelistPrepublicationReader(new CodelistRecoveryRepository(jdbc,tx,1),owner);
    assertTrue(reader.accept(mandate));
    reader.tick();
    var restartedReader=new CodelistPrepublicationReader(new CodelistRecoveryRepository(jdbc,tx,1),owner);
    assertTrue(restartedReader.accept(mandate));
    restartedReader.tick();
    assertTrue(restartedReader.result(mandate).isPresent());
    org.mockito.Mockito.verify(owner).authorizedSnapshot(mandate,"c1",8);
    assertEquals(1,jdbc.queryForObject("select count(*) from ouf_ingestion.codelist_work where kind='FIRST_LOT'",Integer.class));
    org.mockito.Mockito.verify(owner,org.mockito.Mockito.never()).authorizedSnapshot(
        org.mockito.Mockito.any(),org.mockito.Mockito.isNull(),org.mockito.Mockito.anyLong());
    assertEquals(h(oldPage.required("next")),jdbc.queryForObject(
        "select successor_hash from ouf_ingestion.codelist_first_page where work_key=? and ordinal=1",String.class,previous));
    assertEquals(2,jdbc.queryForObject("select count(*) from ouf_ingestion.codelist_first_page where work_key=?",Integer.class,previous));
    assertEquals(uuid,jdbc.queryForObject("select operation_id from ouf_ingestion.codelist_work where work_key=?",UUID.class,previous));
    tx.executeWithoutResult(status->{
      db.sql("update ouf_ingestion.periodic_reservation set verification_attempts=127 where source_id=:s")
          .param("s",source).update();
      var last=reservations.beginVerification(p).orElseThrow();
      schedules.failed(publication,p,last,new LotRuntime.Transient(null));
      assertTrue(db.sql("""
          select verification_attempts=128 and verification_block_code is null
            and verification_retry_at between now()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
          from ouf_ingestion.periodic_reservation where source_id=:s
          """).param("s",source).query(Boolean.class).single());
      db.sql("update ouf_ingestion.periodic_reservation set verification_retry_at=now() where source_id=:s")
          .param("s",source).update();
      assertEquals(129,reservations.beginVerification(p).orElseThrow().attempt());
      assertTrue(reservations.beginVerification(p).isEmpty());
      status.setRollbackOnly();
    });
    db.sql("update ouf_ingestion.ing_schedule set periodic_attempts=0,periodic_retry_at=null where source_id=:s")
        .param("s",source).update();
    var runs = new RunStateRepository(db,JSON);
    runs.configurePeriodic(profile,true,true,true,true,true,true,true);
    runs.periodicIdentity(p.certificate());
    var slots = new PeriodicSlotRepository(db,runs,JSON);
    var replica = new PeriodicSlotRepository(JdbcClient.create(ds),runs,JSON);
    for(int code:List.of(401,408,425,429,500,507,599,403,422)){
      tx.executeWithoutResult(status -> {
        String block="ING_ACTIVATION_GATEWAY_"+code;
        db.sql("update ouf_ingestion.ing_schedule set periodic_block_code=:block where source_id=:s")
            .param("block",block).param("s",source).update();
        schedules.reconcile(publication,p,reservations.beginVerification(p).orElseThrow(),until);
        assertEquals(code==422?block:"",db.sql("""
            select coalesce(periodic_block_code,'') from ouf_ingestion.ing_schedule where source_id=:s
            """).param("s",source).query(String.class).single());
        status.setRollbackOnly();
      });
    }
    {
      tx.executeWithoutResult(status -> {
        db.sql("""
            update ouf_ingestion.periodic_reservation set verification_started_at=now()-interval '25 hours',
              verification_attempts=1 where source_id=:s
            """).param("s",source).update();
        var claim=reservations.beginVerification(p).orElseThrow();
        var after=Duration.ofSeconds(30);
        schedules.failed(publication,p,claim,new LotRuntime.Transient(after));
        long expected=900;
        assertTrue(db.sql("""
            select verification_retry_at between now()+:seconds*interval '1 second'
              and clock_timestamp()+:seconds*interval '1 second'
            from ouf_ingestion.periodic_reservation where source_id=:s
            """).param("seconds",expected).param("s",source).query(Boolean.class).single());
        status.setRollbackOnly();
      });
    }
    // From the first failure a reader sees the source, the reason and the next attempt, never a position.
    var operations=new OperationalAwarenessService(db);
    var viewer=new TrustedAuthorizationContext.Context("reader","HUMAN",tenant,Set.of(),"decision:synthetic");
    var stranger=new TrustedAuthorizationContext.Context("reader","HUMAN","another-tenant",Set.of(),"decision:synthetic");
    assertTrue(operations.status(null,10,viewer).stream().noneMatch(row -> row.containsKey("waitOperation")));
    for(int code:List.of(403,503))tx.executeWithoutResult(status -> {
      schedules.failed(publication,p,reservations.beginVerification(p).orElseThrow(),
          RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",code,null,null));
      String next=db.sql("select verification_retry_at from ouf_ingestion.periodic_reservation where source_id=:s")
          .param("s",source).query(OffsetDateTime.class).single().toInstant().toString();
      for(var rows:List.of(operations.status(source,10,viewer),operations.status(null,10,viewer),
          operations.timeZero(source,publication.publicationId(),viewer),operations.delta(source,viewer))){
        assertEquals(1,rows.size());
        var row=rows.getFirst();
        assertEquals(List.of(source,"VERIFICATION","ING_ACTIVATION_GATEWAY_"+code,"AUTOMATIC_RETRY",next,1,"POLL",false),
            List.of(row.get("sourceId"),row.get("waitOperation"),row.get("error_code"),row.get("recoveryAction"),
                row.get("retryAt"),row.get("waitAttempts"),row.get("nextAction"),row.get("positionConfirmed")));
        assertFalse(row.containsKey("nextActor") || row.containsKey("confirmedCheckpointRef"));
        assertEquals(code==403,row.containsKey("personMessage"));
      }
      assertTrue(operations.status(null,10,stranger).isEmpty() && operations.status(source,10,stranger).isEmpty());
      assertEquals(1,db.sql("""
          select count(*) from ouf_ingestion.operational_event where source_id=:s and event_type='PERIODIC_RETRY_WAIT'
            and severity='WARN' and error_code=:code and detail_json='{"operation":"VERIFICATION","attempt":1}'
          """).param("s",source).param("code","ING_ACTIVATION_GATEWAY_"+code).query(Integer.class).single());
      status.setRollbackOnly();
    });
    tx.executeWithoutResult(status -> {
      schedules.failed(publication,p,reservations.beginVerification(p).orElseThrow(),new IllegalArgumentException("ING_CONTENT_DRIFT"));
      var row=operations.status(source,10,viewer).getFirst();
      assertEquals(List.of("ING_CONTENT_DRIFT","NEW_PUBLICATION_REQUIRED","BLOCKED","HUMAN_THS"),
          List.of(row.get("error_code"),row.get("recoveryAction"),row.get("nextAction"),row.get("nextActor")));
      assertFalse(row.containsKey("retryAt"));
      status.setRollbackOnly();
    });
    tx.executeWithoutResult(status -> {
      db.sql("update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp() where source_id=:s").param("s",source).update();
      var row=operations.status(null,10,viewer).getFirst();
      assertEquals(List.of("ATTESTATION","ING_PERIODIC_ATTESTATION_PENDING","WAITING_FOR_PUBLICATION_VERIFICATION"),
          List.of(row.get("waitOperation"),row.get("error_code"),row.get("recoveryAction")));
      status.setRollbackOnly();
    });
    // Age the untouched synthetic calendar before the first claim. No sleeps.
    tx.executeWithoutResult(status -> {
      db.sql("update ouf_ingestion.api_time_zero set periodic_t0=periodic_t0-interval '3 minutes' where source_id=:s")
          .param("s",source).update();
      db.sql("update ouf_ingestion.ing_schedule set next_run_at=next_run_at-interval '3 minutes' where source_id=:s")
          .param("s",source).update();
    });
    var t0 = db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single();
    db.sql("insert into ouf_ingestion.source_health(source_id,retry_not_before) values(:s,clock_timestamp()+interval '1 hour')")
        .param("s",source).update();
    assertTrue(tx.execute(status -> slots.claim("delayed")).isEmpty());
    db.sql("update ouf_ingestion.source_health set retry_not_before=null where source_id=:s").param("s",source).update();
    tx.executeWithoutResult(status -> {
      db.sql("update ouf_ingestion.runtime_pressure_policy set state='HARD_PRESSURE' where policy_key='GLOBAL'").update();
      assertTrue(slots.claim("under-pressure").isEmpty());
      status.setRollbackOnly();
    });
    tx.executeWithoutResult(status -> {
      db.sql("""
          update ouf_ingestion.ing_schedule set periodic_attempts=128,periodic_started_at=now()-interval '25 hours',
            periodic_block_code='ING_PERIODIC_SLOT_EXHAUSTED',periodic_retry_at=now()+interval '2 hours'
          where source_id=:s
          """).param("s",source).update();
      assertTrue(slots.claim("exhausted").isEmpty());
      schedules.reconcile(publication,p,reservations.beginVerification(p).orElseThrow(),until);
      var enabled=new PeriodicSlotRepository(db,runs,JSON);
      assertTrue(enabled.claim("too-early").isEmpty());
      db.sql("update ouf_ingestion.ing_schedule set periodic_retry_at=now()-interval '1 minute' where source_id=:s")
          .param("s",source).update();
      var resumed=enabled.claim("restart").orElseThrow();
      assertEquals(129,resumed.number());
      enabled.renew(resumed,p);
      enabled.failed(resumed,new LotRuntime.Transient(Duration.ofHours(30)));
      assertEquals(1,db.sql("""
          select count(*) from ouf_ingestion.periodic_retry_alert where source_id=:s and operation='SLOT'
          """).param("s",source).query(Integer.class).single());
      assertTrue(db.sql("""
          select periodic_block_code is null and periodic_retry_at>now()+interval '29 hours'
          from ouf_ingestion.ing_schedule where source_id=:s
          """).param("s",source).query(Boolean.class).single());
      status.setRollbackOnly();
    });
    // The same spent slot is due again, but its owner decided during the outage.
    for(String decision:List.of("none","withdrawn","refused"))tx.executeWithoutResult(status -> {
      db.sql("""
          update ouf_ingestion.ing_schedule set periodic_attempts=128,periodic_started_at=now()-interval '25 hours',
            periodic_retry_at=now()-interval '1 minute' where source_id=:s
          """).param("s",source).update();
      switch(decision){
        case "withdrawn" -> {
          var withdrawn=new PublishedActivation(publication.publicationId(),publication.sequence(),source,tenant,false,false,
              publication.intervalSeconds(),publication.execution(),publication.timeZeroReceipt());
          schedules.suspend(withdrawn);
        }
        case "refused" -> {
          slots.failed(slots.claim("refused").orElseThrow(),new IllegalArgumentException("ING_CONTENT_DRIFT"));
          db.sql("update ouf_ingestion.ing_schedule set periodic_retry_at=now()-interval '1 minute' where source_id=:s")
              .param("s",source).update();
        }
        default -> {}
      }
      assertEquals(decision.equals("none"),slots.claim("after-"+decision).isPresent(),decision);
      status.setRollbackOnly();
    });
    PeriodicSlotRepository.Attempt stale;
    try (var pool = Executors.newFixedThreadPool(2)) {
      var one = pool.submit(() -> tx.execute(status -> slots.claim("one")));
      var two = pool.submit(() -> tx.execute(status -> replica.claim("two")));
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
    var retry = tx.execute(status -> replica.claim("replacement")).orElseThrow();
    assertTrue(retry.claim().generation()>stale.claim().generation());
    assertEquals(2,retry.number());
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> slots.renew(stale,p)));
    tx.executeWithoutResult(status -> replica.failed(retry,new LotRuntime.Transient(Duration.ofHours(2))));
    var waiting=operations.status(null,10,viewer).getFirst();
    assertEquals(List.of("SLOT","ING_DEPENDENCY_UNAVAILABLE","AUTOMATIC_RETRY",2),
        List.of(waiting.get("waitOperation"),waiting.get("error_code"),waiting.get("recoveryAction"),waiting.get("waitAttempts")));
    assertTrue(tx.execute(status -> slots.claim("early")).isEmpty());
    assertTrue(db.sql("""
        select periodic_retry_at>clock_timestamp()+interval '119 minutes' and next_run_at=periodic_t0
        from ouf_ingestion.ing_schedule join ouf_ingestion.api_time_zero using(source_id) where source_id=:s
        """).param("s",source).query(Boolean.class).single());
    db.sql("update ouf_ingestion.ing_schedule set periodic_retry_at=now()-interval '1 minute' where source_id=:s")
        .param("s",source).update();
    var current = tx.execute(status -> slots.claim("resumed")).orElseThrow();
    assertEquals(3,current.number());
    var verified = new PublicationGatewayClient.VerifiedSlot(2,until,
        new PeriodicSlot.Checkpoint(UUID.randomUUID(),0,0,null,null,null).base(p.scope()));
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
          and s.next_run_at=l.due_at+interval '60 seconds' and z.checkpoint_ref is null
          and l.sequence_no=1 and l.snapshot_generation=1
        """).param("run",run).query(Integer.class).single());
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status ->
        new RunExecutionRepository(db,JSON).claimLot(run,"default","no-items",publication.execution())));
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> slots.prepare(current,p,verified)));
    assertEquals(1,count(db,source));
    assertThrows(IllegalArgumentException.class,() -> reservations.predecessorChecksums(""));
    assertTrue(tx.execute(status -> replica.claim("open")).isEmpty());

    // Real PULL snapshot, V30 trigger, leases and checkpoint transaction. Only the external owners are synthetic.
    var execution = new RunExecutionRepository(db,JSON);
    var consumer = new PeriodicRunRepository(db){
      @Override public void start(JsonNode grant){
        tx.executeWithoutResult(status -> super.start(grant));
        // Lose only the first run's RUNNING reply. The successor starts normally.
        if(run.equals(id(grant.required("lot"),"ingestionRunId")))throw PeriodicWorkerFixture.disconnected();
      }
      @Override public void reconcile(JsonNode grant,String proof,String outcome,JsonNode receipt){
        tx.executeWithoutResult(status -> super.reconcile(grant,proof,outcome,receipt));
      }
    };
    var cursors = new VerticalCursorRepository(db,null,null,JSON,execution){
      @Override public Lease claimLot(JsonNode lot,JsonNode grant,ExecutionBundle bundle,String worker,Lease prior){
        return tx.execute(status -> super.claimLot(lot,grant,bundle,worker,prior));
      }
      @Override public void commitLot(JsonNode state,JsonNode grant,ExecutionBundle bundle,String proof,Lease lease){
        tx.executeWithoutResult(status -> super.commitLot(state,grant,bundle,proof,lease));
        if(lease!=null)throw PeriodicWorkerFixture.disconnected();
      }
    };
    var f = new PeriodicWorkerFixture(dir,saved,p,publication.execution());
    PeriodicWorkerFixture.excludeSecond(f.plan);
    f.crashAfterFiles=true;
    var interrupted=f.worker(true,consumer,cursors);
    assertThrows(PeriodicWorkerFixture.Crash.class,interrupted::poll);
    assertTrue(Files.exists(dir.resolve(h(f.lot).substring(7)+".activation")));
    assertEquals("PREFLIGHT",consumer.read(run).state());
    f.elapse("periodic-start");
    var worker=f.worker(true,consumer,cursors);
    worker.poll();
    assertEquals("RUNNING",consumer.read(run).state());
    assertTrue(f.journal().isEmpty());
    db.sql("update ouf_ingestion.ing_schedule set discovery_verified_at=clock_timestamp()-interval '2 hours' where schedule_id=:id")
        .param("id",schedule).update();
    assertThrows(LotRuntime.Transient.class,() -> consumer.read(run));
    tx.executeWithoutResult(status -> {
      db.sql("update ouf_ingestion.ing_schedule set periodic_verified_until=clock_timestamp() where schedule_id=:id")
          .param("id",schedule).update();
      assertThrows(LotRuntime.Transient.class,() -> consumer.read(run));
      status.setRollbackOnly();
    });
    f.elapse("periodic-start");
    worker.poll();
    assertTrue(f.journal().isEmpty() && f.reads==0 && f.grants==1);
    var refresh=reservations.beginVerification(p).orElseThrow();
    tx.executeWithoutResult(status -> schedules.reconcile(publication,p,refresh,until));
    f.elapse("periodic-start");
    worker.poll();
    assertEquals(saved,consumer.read(run).request());
    assertEquals(1,f.grants);
    assertTrue(f.journal().at("/jobs/verify").has("receipt"));
    // V30 must be active. Roll back this probe before exercising the full checkpoint transaction.
    tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      assertEquals("VERTICAL_DRAINING",db.sql("""
          update ouf_ingestion.ing_run set state='DRAINING' where run_id=:run returning state
          """).param("run",run).query(String.class).single());
      status.setRollbackOnly();
    });
    var outage=reservations.beginVerification(p).orElseThrow();
    tx.executeWithoutResult(status -> schedules.failed(publication,p,outage,new LotRuntime.Transient(Duration.ofHours(2))));
    worker.poll();
    assertEquals(0,f.reads);
    assertTrue(f.journal().at("/jobs/read").has("notBefore") && !f.journal().at("/jobs/read").has("stop"));
    db.sql("update ouf_ingestion.periodic_reservation set verification_retry_at=now()-interval '1 minute' where source_id=:s")
        .param("s",source).update();
    var recovered=reservations.beginVerification(p).orElseThrow();
    tx.executeWithoutResult(status -> schedules.reconcile(publication,p,recovered,until));
    f.retryJob("read");
    for(int i=0;i<8 && !cursors.recordedLot(f.lot);i++)worker.poll();
    var committed=consumer.read(run);
    assertTrue(committed.complete() && !f.journal().has("finished"));
    assertTrue(f.journal().at("/jobs/checkpoint/reconciling").asBoolean());
    String outcome=committed.outcome();
    var state=f.journal();
    String proof=LotRuntime.checkpointProof(state);
    cursors.commitLot(state,f.grant,publication.execution(),proof,null);
    assertThrows(IllegalArgumentException.class,() -> consumer.prove(committed,f.grant,h(arr())));
    assertEquals(1,db.sql("select count(*) from ouf_ingestion.checkpoint_history where run_id=:run")
        .param("run",run).query(Integer.class).single());
    f.retryJob("checkpoint");
    var restarted=f.worker(true,consumer,cursors);
    restarted.poll();
    assertTrue(f.journal().path("finished").asBoolean());
    assertEquals(run,id(f.journal().required("lot"),"ingestionRunId"));
    assertEquals(1,f.grants);
    assertEquals(1,f.reads);

    // A changed bundle, scope UUID and fresh due time cannot buy K another sequence 1.
    assertThrows(org.springframework.dao.DataIntegrityViolationException.class,() -> tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      var other = new ExecutionBundle("other","2",digest(new byte[]{2}),source,"PULL",
          publication.execution().bindingRef(),publication.execution().configuration());
      var duplicate = new RunStateRepository.ScheduleClaim(schedule,tenant,source,60,"changed",
          UUID.randomUUID(),other.checksum(),t0.plusSeconds(60),current.claim().generation());
      UUID secondRun = UUID.randomUUID();
      runs.insertPreflight(duplicate,other,"synthetic",secondRun);
      db.sql("""
          insert into ouf_ingestion.periodic_slot(run_id,schedule_id,due_at,skipped_intervals,
            tenant_id,source_id,type_code,partition_key,scope_id,snapshot_generation,sequence_no,lot_id,
            request_body,request_hash,command_hash)
          select :newRun,schedule_id,due_at+interval '60 seconds',0,tenant_id,source_id,type_code,partition_key,
            :newScope,1,sequence_no,:newLot,request_body,request_hash,command_hash
          from ouf_ingestion.periodic_slot where run_id=:run
          """).param("newRun",secondRun).param("newScope",UUID.randomUUID()).param("newLot",UUID.randomUUID())
          .param("run",run).update();
    }));
    assertEquals(1,count(db,source));
    assertTrue(tx.execute(status -> slots.claim("no-receipt")).isEmpty());
    f.loseAck=true;
    restarted.poll();
    assertTrue(f.db().has("accepted") && consumer.closing(publication));
    assertTrue(tx.execute(status -> slots.claim("missing-ack")).isEmpty());
    f.elapse("periodic-close");
    f.worker(false,consumer,cursors).poll();
    assertEquals(2,f.receipts);
    assertEquals(PeriodicAssent.receipt(saved,committed.checkpoint()),f.db().required("accepted"));
    assertTrue(!consumer.closing(publication));
    assertTrue(db.sql("select reconciled_at is not null and receipt_ack_at is not null from ouf_ingestion.periodic_slot where run_id=:run")
        .param("run",run).query(Boolean.class).single());
    var successor = tx.execute(status -> slots.claim("successor")).orElseThrow();
    assertThrows(IllegalArgumentException.class,() -> tx.executeWithoutResult(status ->
        slots.prepare(successor,p,verified))); // old zero is no longer an admissible response
    assertEquals(1,count(db,source));
    var head = new PeriodicSlot.Checkpoint(id(saved,"scopeId"),1,1,id(saved.required("lot"),"lotId"),run,outcome);
    var second = tx.execute(status -> slots.prepare(successor,p,
        new PublicationGatewayClient.VerifiedSlot(2,until,head.base(p.scope()))));
    var next = replica.pending(schedule).orElseThrow();
    assertNotEquals(run,second);
    assertEquals(saved.required("scopeId"),next.required("scopeId"));
    assertEquals(2,next.at("/lot/sequenceNo").intValue());
    assertEquals(2,next.path("snapshotGeneration").intValue());
    assertEquals(2,count(db,source));
    assertTrue(db.sql("""
        select z.run_id=:first and l.skipped_intervals>=2
          and l.due_at=z.periodic_t0+(1+l.skipped_intervals)*interval '60 seconds'
        from ouf_ingestion.periodic_slot l join ouf_ingestion.api_time_zero z using(tenant_id,source_id)
        where l.run_id=:second
        """).param("first",run).param("second",second).query(Boolean.class).single());

    // Same authority history, second snapshot. An EXCLUDE consumes a native position only.
    var delta=new PeriodicWorkerFixture(dir,next,p,publication.execution());
    delta.grant.set("events",f.grant.required("events"));
    delta.excludedItem=true;
    PeriodicWorkerFixture.excludeSecond(delta.plan);
    var nextWorker=delta.worker(true,consumer,cursors);
    for(int i=0;i<10 && !cursors.recordedLot(delta.lot);i++)nextWorker.poll();
    assertTrue(consumer.read(second).complete());
    assertEquals("out of scope",delta.journal().at("/rows/0/excluded").textValue());
    assertTrue(delta.journal().required("handoffs").isEmpty());
    assertTrue(db.sql("""
        select exists(select 1 from ouf_ingestion.api_page p
          join ouf_ingestion.api_cursor c using(scope_id)
          join ouf_ingestion.checkpoint_history h on h.run_id=p.run_id
          where p.run_id=:run and p.page_no=2 and p.snapshot_generation=2
            and p.next_index=1 and p.item_count=1 and p.confirmed_at is not null
            and c.confirmed_page=2 and c.snapshot_generation=2
            and h.checkpoint_json->>'basePage'='1' and h.checkpoint_json->>'proof'=:proof
            and not exists(select 1 from ouf_ingestion.api_occurrence o where o.scope_id=p.scope_id and o.page_no=2)
            and not exists(select 1 from ouf_ingestion.api_delivery d where d.owner_run=p.run_id)
            and not exists(select 1 from ouf_ingestion.api_event e where e.scope_id=p.scope_id))
        """).param("run",second).param("proof",LotRuntime.checkpointProof(delta.journal())).query(Boolean.class).single());
    delta.retryJob("checkpoint");
    delta.worker(false,consumer,cursors).poll();
    delta.worker(false,consumer,cursors).poll();
    assertTrue(delta.journal().path("finished").asBoolean() && !consumer.closing(publication));
    assertEquals(0,delta.receipts);
    assertEquals(1,delta.reads);
    assertEquals(1,delta.grants);
  }

  private static PublishedActivation publication(PeriodicPreflight p) {
    var pub = UUID.randomUUID();
    String source = str(p.scope(),"sourceId");
    var read = Map.of("api",Map.of("collection","synthetic","deltaMode","SNAPSHOT","pageSize",10,
        "schemaVersion","1","fieldsSha256","a".repeat(64)));
    var execution = Map.of("acquisitionMode",VerticalSourceAdapter.MODE,"readParameters",read);
    var extraction = Map.of("runtime",Map.of("execution",execution),"sync",Map.of("epoch","epoch-a",
        "mode","SNAPSHOT","deltaModes",List.of("SNAPSHOT"),"bootstrap","SNAPSHOT","deletions","EXPLICIT",
        "retention","PT6H","maxLateness","PT1M","pageSize",10));
    var sync = Map.of("pollInterval","PT1M","bootstrap","FULL_SNAPSHOT","incremental","SNAPSHOT_DIFF",
        "pageSize",10,"operationalPolicy",Map.of("sourceTimeoutSeconds",10));
    var nativeBundle = Map.of("extractionProfile",extraction,"syncProfile",sync,
        "source",Map.of("sourceKind","EXTERNAL_API","acquisitionMode","PULL"),
        "semanticMapping",Map.of("sourceType",Map.of("typeCode","Sportello")));
    var config = Map.<String,Object>of("extractionProfile",extraction,"syncProfile",sync,"publishedBundle",nativeBundle,
        "publicationId",pub.toString(),"publicationSequence",1L,"readParameters",read,"adapterId",VerticalSourceAdapter.ID,
        "adapterProfileRef","adapter://vertical-source/1","identityFields",List.of("id"),
        "changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));
    var bundle = new ExecutionBundle("bundle-a","1",p.checksum(),source,"PULL","gateway://sources/synthetic",config);
    return new PublishedActivation(pub,1,source,str(p.scope(),"tenant"),true,false,60,bundle,UUID.randomUUID());
  }

  private static int count(JdbcClient db,String source) {
    return db.sql("select count(*) from ouf_ingestion.ing_run where source_id=:s").param("s",source)
        .query(Integer.class).single();
  }

  private static String env(String name) { return Objects.requireNonNull(System.getenv(name),name); }
}
