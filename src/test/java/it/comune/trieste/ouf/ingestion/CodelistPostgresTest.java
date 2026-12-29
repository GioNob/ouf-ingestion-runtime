package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class CodelistPostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;
  @Autowired PeriodicReservationRepository reservations;
  @Autowired PeriodicScheduleRepository schedules;
  @Autowired RuntimeIssueService issues;

  private static JsonNode uniqueMandate(){
    var draft=CodelistExchangeTest.fresh().put("operationId",UUID.randomUUID().toString())
        .put("expiresAt",Instant.now().plus(Duration.ofHours(24)).toString());
    draft.withObject("/proposal").put("node","first"+UUID.randomUUID());
    return CodelistExchange.upgrade(draft);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  @org.springframework.transaction.annotation.Transactional
  void longWaitChecksExpiryAndSpentWindowWithoutMovingRemoteDue(boolean expires){
    var store=new CodelistRecoveryRepository(db,tx,2);
    var peer=mock(CodelistPrepublicationReader.Source.class);
    var reader=new CodelistPrepublicationReader(store,peer);
    var request=uniqueMandate();
    if(!expires)((ObjectNode)request).put("expiresAt",Instant.now().plus(Duration.ofHours(72)).toString());
    assertTrue(reader.accept(request));
    var c=store.claim("FIRST_LOT").orElseThrow();
    store.reading(c,"MANDATE");
    store.pause(c,new LotRuntime.Transient(Duration.ofHours(48)));
    var key=c.key();
    String query="select due from ouf_ingestion.codelist_work where work_key=?";
    var due=db.queryForObject(query,java.sql.Timestamp.class,key);
    reader.tick();
    assertTrue(store.result(request).isEmpty());
    assertEquals(1,db.update("""
        update ouf_ingestion.codelist_work set started_at=now()-interval '24 hours',
          mandate_expires_at=mandate_expires_at-interval '24 hours 1 minute'
        where work_key=? and not spent and not incident_open and due>=now()+interval '48 hours'
        """,key));
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    new CodelistPrepublicationReader(restarted,peer).tick();
    assertEquals(due,db.queryForObject(query,java.sql.Timestamp.class,key));
    verifyNoInteractions(peer);
    if(expires){
      assertEquals("ING_CODELIST_MANDATE_EXPIRED",assertThrows(CodelistExchange.Refusal.class,
          ()->restarted.result(request)).getMessage());
    }else{
      assertTrue(db.queryForObject("""
          select incident_open and spent and attempts=1 and cumulative=1 and recovery_issue is not null
          from ouf_ingestion.codelist_work where work_key=?
          """,Boolean.class,key));
    }
    db.update("update ouf_ingestion.codelist_work set due=now(),retry_after=now() where work_key=?",key);
    if(expires)assertTrue(restarted.claim("FIRST_LOT").isEmpty());
    else assertTrue(restarted.claim("FIRST_LOT").orElseThrow().spent());
  }

  @Test @org.springframework.transaction.annotation.Transactional
  void mandateDuringLongSnapshotDelayCannotReplenishSourceOrIgnoreRevocation(){
    var request=uniqueMandate();
    var owner=CodelistRecoveryRuntimeTest.mandateGateway(request);
    var store=new CodelistRecoveryRepository(db,tx,2);
    assertTrue(new CodelistPrepublicationReader(store,owner).accept(request));
    var c=store.claim("FIRST_LOT").orElseThrow();
    store.reading(c,"SNAPSHOT");
    db.update("update ouf_ingestion.codelist_work set attempts=128,cumulative=128 where work_key=?",c.key());
    store.pause(c,new LotRuntime.Transient(Duration.ofHours(2)));
    for(String status:List.of("CURRENT","REVOKED")){
      db.update("update ouf_ingestion.codelist_work set mandate_due=now() where work_key=?",c.key());
      doAnswer(i->CodelistRecoveryRuntimeTest.mandateProbe(request,
          i.<JsonNode>getArgument(1).path("fence").asLong(),status)).when(owner).post(eq("PROBE_MANDATE"),any());
      new CodelistPrepublicationReader(new CodelistRecoveryRepository(db,tx,2),owner).tick();
      if(status.equals("CURRENT"))assertTrue(db.queryForObject("""
          select attempts=128 and cumulative=128 and spent and incident_open and session_no=1
            and probe_operation='SNAPSHOT' and due>=now()+interval '2 hours' and lease_until is null
          from ouf_ingestion.codelist_work where work_key=?
          """,Boolean.class,c.key()));
    }
    assertEquals("ING_CODELIST_MANDATE_REVOKED",assertThrows(CodelistExchange.Refusal.class,
        ()->store.result(request)).getMessage());
    verify(owner,never()).probe(any(),any(),any(),anyLong());
    verify(owner,never()).authorizedSnapshot(any(),any(),anyLong());
  }

  @Test @org.springframework.transaction.annotation.Transactional
  void secondPage404AndProbe404KeepCursorAndRetryAcrossRestart(){
    var request=uniqueMandate();
    var owner=CodelistRecoveryRuntimeTest.mandateGateway(request);
    var store=new CodelistRecoveryRepository(db,tx,2);
    var reader=new CodelistPrepublicationReader(store,owner);
    assertTrue(reader.accept(request));
    String cursor="pagina:2"+"A".repeat(4088);
    ObjectNode last=CodelistExchangeTest.fixture("SNAPSHOT").at("/response/body/page").deepCopy();
    var first=last.deepCopy().put("next",cursor).put("hasMore",true).put("snapshotComplete",false);
    first.putArray("items");
    doReturn(true).when(owner).authorized(request);
    doReturn(first).when(owner).authorizedSnapshot(eq(request),isNull(),anyLong());
    doThrow(CodelistExchange.failure(404,List.of("7200"),"relay")).when(owner).post(eq("SNAPSHOT"),any());
    doThrow(CodelistExchange.failure(404,List.of("7200"),"relay")).when(owner).post(eq("PROBE_SNAPSHOT"),any());
    doAnswer(i->CodelistRecoveryRuntimeTest.mandateProbe(request,i.getArgument(1),"CURRENT"))
        .when(owner).probeMandate(eq(request),anyLong());
    reader.tick();
    reader.tick();
    for(int i=0;i<2;i++){
      reader=new CodelistPrepublicationReader(new CodelistRecoveryRepository(db,tx,2),owner);
      reader.tick();
      verify(owner,times(i)).probe(eq("SNAPSHOT"),eq(request),eq(cursor),anyLong());
      assertEquals(1,db.update("""
          update ouf_ingestion.codelist_work set due=now(),retry_after=now()
          where work_key=? and due>=now()+interval '2 hours' and finished_at is null
          """,str(request,"operationId")));
      if(i==1){
        doReturn("proof").when(owner).probe(eq("SNAPSHOT"),eq(request),eq(cursor),anyLong());
        doReturn(last).when(owner).authorizedSnapshot(eq(request),eq(cursor),anyLong());
      }
      reader.tick();
    }
    assertTrue(store.result(request).isPresent());
    verify(owner,times(1)).authorizedSnapshot(eq(request),isNull(),anyLong());
    verify(owner,times(2)).authorizedSnapshot(eq(request),eq(cursor),anyLong());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"REVOKED","EXPIRED","CURRENT"})
  @org.springframework.transaction.annotation.Transactional
  void firstLotIncidentSurvivesRestartUntilProofOrProgress(String state){
    var draft=CodelistExchangeTest.fresh().put("operationId",UUID.randomUUID().toString());
    draft.withObject("/proposal").put("node","first"+UUID.randomUUID());
    var request=CodelistExchange.upgrade(draft);
    String key=str(request,"operationId"),tenant=str(request,"tenant");
    var actor=new TrustedAuthorizationContext.Context("operator","HUMAN",tenant,Set.of(),"decision");
    var store=new CodelistRecoveryRepository(db,tx,2);
    var gateway=CodelistRecoveryRuntimeTest.mandateGateway(request);
    var reader=new CodelistPrepublicationReader(store,gateway);
    assertTrue(reader.accept(request));
    db.update("""
        update ouf_ingestion.codelist_work set attempts=128,cumulative=128,started_at=now()-interval '25 hours',
          due=now()-interval '2 days' where tenant=? and work_key=?
        """,tenant,key);
    var lost=store.claim("FIRST_LOT").orElseThrow();
    assertTrue(lost.spent());
    String issue="select recovery_issue from ouf_ingestion.codelist_work where tenant=? and work_key=?";
    var id=db.queryForObject(issue,UUID.class,tenant,key);
    assertEquals("ING_CODELIST_FIRST_LOT_WAIT",issues.get(id,actor).get("issue_code"));
    long version=((Number)issues.get(id,actor).get("lock_version")).longValue();
    for(String target:List.of("RESOLVED","DISMISSED")){
      var rejected=assertThrows(org.springframework.web.server.ResponseStatusException.class,
          ()->issues.close(id,target,"manual",version,actor,"attempt"));
      assertEquals(409,rejected.getStatusCode().value());
    }
    String due="update ouf_ingestion.codelist_work set lease_until=null,due=now()-interval '2 days' where tenant=? and work_key=?";
    db.update(due,tenant,key);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    var worker=new CodelistPrepublicationReader(restarted,gateway);
    var paused=restarted.claim("FIRST_LOT").orElseThrow();
    assertThrows(IllegalStateException.class,()->store.pause(lost,new CodelistExchange.Refusal(410)));
    doThrow(CodelistExchange.failure(403,List.of("7200"),"relay")).when(gateway).post(eq("PROBE_MANDATE"),any());
    worker.read(paused);
    assertTrue(db.queryForObject("""
        select incident_open and finished_at is null and lease_until is null and spent and attempts=130
          and due>=now()+interval '2 hours' and retry_after>=now()+interval '2 hours'
        from ouf_ingestion.codelist_work where tenant=? and work_key=?
        """,Boolean.class,tenant,key));
    assertEquals(id,db.queryForObject(issue,UUID.class,tenant,key));
    db.update(due,tenant,key);
    db.update("update ouf_ingestion.codelist_work set retry_after=now() where tenant=? and work_key=?",tenant,key);
    var claim=restarted.claim("FIRST_LOT").orElseThrow();
    doReturn(CodelistRecoveryRuntimeTest.mandateProbe(request,claim.fence(),state))
        .when(gateway).post(eq("PROBE_MANDATE"),any());
    worker.read(claim);
    verify(gateway,never()).authorized(any());
    verify(gateway,never()).authorizedSnapshot(any(),any(),anyLong());
    if("CURRENT".equals(state)){
      assertEquals("OPEN",issues.get(id,actor).get("status"));
      var next=restarted.claim("FIRST_LOT").orElseThrow();
      assertEquals(1,next.attempts());
      assertFalse(next.spent());
      doReturn(true).when(gateway).authorized(request);
      var page=CodelistExchangeTest.fixture("SNAPSHOT").at("/response/body/page");
      doReturn(page).when(gateway).authorizedSnapshot(request,null,next.fence());
      worker.read(next);
      assertTrue(restarted.result(request).isPresent());
      assertEquals("ING_CODELIST_FIRST_LOT_ENDED",issues.get(id,actor).get("issue_code"));
      // Releasing cached evidence needs fresh authorization. A later outage gets its own incident.
      var release=restarted.release(request,restarted.result(request).orElseThrow()).orElseThrow();
      db.update("update ouf_ingestion.codelist_work set started_at=now()-interval '25 hours' where work_key=?",key);
      restarted.pause(release,new LotRuntime.Transient(null));
      var later=db.queryForObject(issue,UUID.class,tenant,key);
      assertNotEquals(id,later);
      assertEquals("OPEN",issues.get(later,actor).get("status"));
      db.update(due,tenant,key);
      var retry=restarted.claim("FIRST_LOT").orElseThrow();
      doReturn(CodelistRecoveryRuntimeTest.mandateProbe(request,retry.fence(),"CURRENT"))
          .when(gateway).post(eq("PROBE_MANDATE"),any());
      worker.read(retry);
      worker.read(restarted.claim("FIRST_LOT").orElseThrow());
      assertEquals("RESOLVED",issues.get(later,actor).get("status"));
      verify(gateway,times(1)).authorizedSnapshot(any(),any(),anyLong());
    }else{
      var refusal=assertThrows(CodelistExchange.Refusal.class,()->store.result(request));
      assertEquals("REVOKED".equals(state)?403:410,refusal.status);
      assertEquals("ING_CODELIST_MANDATE_"+state,refusal.getMessage());
      assertEquals(refusal.getMessage(),issues.get(id,actor).get("issue_code"));
      assertEquals("MANDATE_"+state,issues.get(id,actor).get("resolution_reason"));
      assertTrue(db.queryForObject("""
          select finished_at is not null and lease_until is null and not incident_open and spent
            and attempts=131 and cumulative=131 and session_no=1 and checkpoint is null
          from ouf_ingestion.codelist_work where tenant=? and work_key=?
          """,Boolean.class,tenant,key));
    }
    assertEquals(List.of("OPEN","RESOLVED"),db.queryForList("""
        select body->>'lifecycle_state' from ouf_ingestion.incident_transition
        where tenant_id=? and issue_id=? order by issue_version
        """,String.class,tenant,id));
  }

  @Test @org.springframework.transaction.annotation.Transactional
  void revokedProbeResolvesTheSameIncidentAndSurvivesRestart(){
    ObjectNode request=CodelistExchangeTest.fixture("RECHECK").at("/request/body").deepCopy();
    String tenant="tenant-"+UUID.randomUUID();
    request.put("tenant",tenant);
    String source=str(request,"sourceId"),key=CodelistRecoveryWorker.key(request);
    var actor=new TrustedAuthorizationContext.Context("operator","HUMAN",tenant,Set.of(),"decision");
    var store=new CodelistRecoveryRepository(db,tx,2);
    assertTrue(store.enqueue("RECOVERY",key,"UDP",request));
    db.update("""
        update ouf_ingestion.codelist_work set attempts=128,cumulative=128,started_at=now()-interval '25 hours',
          due=now()-interval '2 days' where tenant=? and work_key=?
        """,tenant,key);
    var lost=store.claim("RECOVERY").orElseThrow();
    assertTrue(lost.spent());
    var opened=issues.search("OPEN",null,source,null,10,actor);
    assertEquals(1,opened.size());
    var id=(UUID)opened.getFirst().get("issue_id");
    db.update("""
        update ouf_ingestion.codelist_work set lease_until=now()-interval '1 minute',due=now()-interval '2 days'
        where tenant=? and work_key=?
        """,tenant,key);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    var claim=restarted.claim("RECOVERY").orElseThrow();
    assertThrows(IllegalStateException.class,()->store.finish(lost,CodelistRecoveryWorker.completion(request,"DELETED",null)));
    assertEquals("OPEN",issues.get(id,actor).get("status"));
    var reply=CodelistRecoveryRuntimeTest.terminal("REVOKED",claim.fence()).put("requestHash",h(request));
    var gateway=CodelistRecoveryRuntimeTest.gateway(request,reply,claim.fence());
    new CodelistRecoveryWorker(restarted,mock(CodelistIndexCache.class),gateway).run(claim);
    verify(gateway,never()).read(any(),anyLong());
    assertTrue(db.queryForObject("""
        select not incident_open and finished_at is not null and lease_until is null and reason='REVOKED'
          and session_no=1 and spent and attempts=130 and cumulative=130
        from ouf_ingestion.codelist_work where tenant=? and work_key=?
        """,Boolean.class,tenant,key));
    assertEquals(0,db.queryForObject("select count(*) from ouf_ingestion.codelist_history where tenant=?",Integer.class,tenant));
    assertTrue(store.enqueue("RECOVERY",key,"UDP",request));
    var event=store.result(request).orElseThrow();
    assertEquals("REVOKED",str(event,"result"));
    assertFalse(event.has("value"));
    assertEquals("RESOLVED",issues.get(id,actor).get("status"));
    assertEquals("Il vocabolario è stato ritirato.",issues.explain(id,actor).get("personMessage"));
    assertEquals(List.of("OPEN","RESOLVED"),db.queryForList("""
        select body->>'lifecycle_state' from ouf_ingestion.incident_transition
        where tenant_id=? and issue_id=? order by issue_version
        """,String.class,tenant,id));
  }

  @Test @org.springframework.transaction.annotation.Transactional
  void unreadableRecoveryKeepsBytesAndDoesNotStarveNextSource(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    var tenant="broken-"+UUID.randomUUID();
    var bad=new byte[]{'{'};
    db.update("""
        insert into ouf_ingestion.codelist_work(tenant,source_id,work_key,kind,operation_id,dependency,request,due)
        values(?,'bad','bad','RECOVERY',?,'UDP',?,now()-interval '2 days'),
              (?,'good','good','RECOVERY',?,'UDP',?,now()-interval '1 day')
        """,tenant,UUID.randomUUID(),bad,tenant,UUID.randomUUID(),canonical(obj()));
    assertTrue(store.claim("RECOVERY").isEmpty());
    assertTrue(db.queryForObject("""
        select incident_open and request=? and reason='ING_CODELIST_STORED_UNREADABLE' and finished_at is null
          and lease_until is null and due>now()+interval '14 minutes' and cumulative=1
        from ouf_ingestion.codelist_work where tenant=? and work_key='bad'
        """,Boolean.class,bad,tenant));
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    assertEquals("good",restarted.claim("RECOVERY").orElseThrow().source());
  }

  @Test void spentRecheckReservesOneProbeAcrossRestart(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var cache=mock(CodelistIndexCache.class);
    var store=new CodelistRecoveryRepository(db,tx,2);
    String key=CodelistRecoveryWorker.key(request),tenant=str(request,"tenant");
    assertTrue(store.enqueue("RECOVERY",key,"UDP",request));
    assertEquals(1,db.update("""
        update ouf_ingestion.codelist_work set attempts=127,cumulative=127,started_at=now()-interval '2 hours',
          due=now()-interval '1 minute' where tenant=? and work_key=?
        """,tenant,key));
    var last=store.claim("RECOVERY").orElseThrow();
    assertEquals(128,last.attempts());
    store.pause(last,new LotRuntime.Transient(null));
    assertQuarterHour(tenant,key);
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '1 minute' where tenant=? and work_key=?",tenant,key);
    var lost=store.claim("RECOVERY").orElseThrow();
    assertTrue(lost.spent());
    assertQuarterHour(tenant,key);
    db.update("update ouf_ingestion.codelist_work set lease_until=now()-interval '1 minute' where tenant=? and work_key=?",tenant,key);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    var worker=new CodelistRecoveryWorker(restarted,cache,owner);
    worker.tick();
    verifyNoInteractions(owner);
    when(owner.probeRead(any(),anyLong()))
        .thenThrow(new LotRuntime.Transient(null)).thenReturn(CodelistExchangeTest.fixture("PROBE_READ").at("/response/body"));
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '1 minute' where tenant=? and work_key=?",tenant,key);
    worker.tick();
    worker.tick();
    verify(owner).probeRead(any(),anyLong());
    assertQuarterHour(tenant,key);
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '1 minute' where tenant=? and work_key=?",tenant,key);
    worker.tick();
    verify(owner,times(2)).probeRead(any(),anyLong());
    verifyNoMoreInteractions(owner);
    var resumed=restarted.claim("RECOVERY").orElseThrow();
    assertFalse(resumed.spent());
    assertEquals(1,resumed.attempts());
    restarted.finish(resumed,obj());
  }

  private void assertQuarterHour(String tenant,String key){
    assertTrue(db.queryForObject("""
        select incident_open and spent and due between now()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        from ouf_ingestion.codelist_work where tenant=? and work_key=?
        """,Boolean.class,tenant,key));
  }

  @Test void delayedVerificationSurvivesExpiryRenewalAndExhaustion(){
    ObjectNode p=CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body").deepCopy();
    p.withObject("/scope").put("sourceId","delay-"+UUID.randomUUID());
    var now=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    String until=now.plusSeconds(300).toString(),later=now.plusSeconds(14400).toString();
    var first=PeriodicPreflight.of(p.put("expiresAt",until).put("attestationExpiresAt",until));
    var next=PeriodicPreflight.of(p.deepCopy().put("expiresAt",later).put("attestationExpiresAt",later));
    assertTrue(reservations.exchange(first,null,0));
    reservations.checkedExchange(first);
    String name=PeriodicPreflight.name(first.scope());
    db.update("""
        update ouf_ingestion.periodic_reservation set observed_publication=?,verification_attempts=127
        where preflight_name=?
        """,UUID.randomUUID(),name);
    var claim=reservations.beginVerification(first).orElseThrow();
    var activation=mock(PublishedActivation.class);
    when(activation.enabled()).thenReturn(true);
    when(activation.tenantId()).thenReturn(str(first.scope(),"tenant"));
    when(activation.sourceId()).thenReturn(str(first.scope(),"sourceId"));
    schedules.failed(activation,first,claim,RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",429,
        Duration.ofHours(2),null));
    assertTrue(db.queryForObject("""
        select verification_block_code is null and verification_retry_at>expires_at
        from ouf_ingestion.periodic_reservation where preflight_name=?
        """,Boolean.class,name));
    db.update("""
        update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp()-interval '1 second'
        where preflight_name=?
        """,name);
    assertTrue(reservations.exchange(next,null,0));
    reservations.checkedExchange(next);
    assertTrue(reservations.beginVerification(next).isEmpty());
    db.update("update ouf_ingestion.periodic_reservation set verification_retry_at=now()-interval '1 minute' where preflight_name=?",name);
    var resumed=reservations.beginVerification(next).orElseThrow();
    assertEquals(129,resumed.attempt());
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.periodic_retry_alert where source_id=? and operation='VERIFICATION'
        """,Integer.class,str(first.scope(),"sourceId")));
    assertTrue(resumed.generation()>claim.generation());
    schedules.failed(activation,next,resumed,new IllegalArgumentException("ING_CONTENT_DRIFT"));
    assertTrue(reservations.beginVerification(next).isEmpty());
    assertEquals(0,db.queryForObject("""
        select count(*) from ouf_ingestion.periodic_retry_alert where source_id=? and operation='VERIFICATION'
        """,Integer.class,str(first.scope(),"sourceId")));
  }

  /** The same practice without the codelist exchange: 24 hours of outage, a new P, then the check passes. */
  @Test void ordinaryVerificationOutlivesADayOfOutageAndResumesWithANewProof(){
    ObjectNode p=ordinary("outage");
    var first=expiring(p,3600);
    assertTrue(reservations.receive(first));
    reservations.checked(first);
    var publication=UUID.randomUUID();
    observed(first,publication,"verification_attempts=127,verification_started_at=clock_timestamp()-interval '25 hours'");
    var activation=activation(first);
    var last=reservations.beginVerification(first).orElseThrow();
    schedules.failed(activation,first,last,new LotRuntime.Transient(null));
    assertProbing(first);
    // Before the next probe is due a restart or another replica cannot ask again.
    assertTrue(new PeriodicReservationRepository(org.springframework.jdbc.core.simple.JdbcClient.create(db))
        .beginVerification(first).isEmpty());
    // P lasts at most 24 hours. The owner issues the same mandate with a later expiry.
    var next=expiring(p,7200);
    assertTrue(reservations.receive(next),"an early route renewal preserves the outage clock");
    assertTrue(reservations.beginVerification(first).isEmpty());
    assertTrue(reservations.receive(next));
    assertTrue(reservations.receive(next));
    assertTrue(reservations.beginVerification(next).isEmpty(),"the new proof must pass CHECK first");
    reservations.checked(next);
    db.update("update ouf_ingestion.periodic_reservation set verification_retry_at=clock_timestamp() where preflight_name=?",name(first));
    var resumed=reservations.beginVerification(next).orElseThrow();
    assertEquals(129,resumed.attempt());
    assertTrue(resumed.generation()>last.generation());
    schedules.failed(activation,next,resumed,new LotRuntime.Transient(null));
    assertProbing(next);
  }

  @Test void withdrawalOrAnotherMandateDuringTheOutageNeverResumes(){
    for(String end:List.of("disabled","refused","other-mandate")){
      ObjectNode p=ordinary(end);
      var first=expiring(p,3600);
      assertTrue(reservations.receive(first));
      reservations.checked(first);
      observed(first,UUID.randomUUID(),"verification_attempts=127");
      var activation=activation(first);
      var claim=reservations.beginVerification(first).orElseThrow();
      schedules.failed(activation,first,claim,new LotRuntime.Transient(null));
      var next=expiring(p,7200);
      switch(end){
        case "disabled" -> db.update("update ouf_ingestion.periodic_reservation set observed_disabled=true where preflight_name=?",name(first));
        case "refused" -> {
          db.update("update ouf_ingestion.periodic_reservation set verification_retry_at=null where preflight_name=?",name(first));
          var probe=reservations.beginVerification(first).orElseThrow();
          schedules.failed(activation,first,probe,new IllegalArgumentException("ING_CONTENT_DRIFT"));
        }
        default -> next=expiring(p.deepCopy().put("generation","another"),7200);
      }
      db.update("""
          update ouf_ingestion.periodic_reservation set verification_retry_at=null,
            expires_at=case when ? then expires_at else clock_timestamp()-interval '1 second' end where preflight_name=?
          """,end.equals("refused"),name(first));
      assertTrue(reservations.beginVerification(first).isEmpty(),end);
      if(end.equals("refused"))
        db.update("update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp()-interval '1 second' where preflight_name=?",name(first));
      assertFalse(reservations.receive(next),end);
      assertTrue(reservations.beginVerification(next).isEmpty(),end);
    }
  }

  private static ObjectNode ordinary(String label){
    ObjectNode p=CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body").deepCopy();
    p.remove("extensions");
    p.withObject("/scope").put("sourceId",label+"-"+UUID.randomUUID());
    return p;
  }
  private static PeriodicPreflight expiring(ObjectNode p,long seconds){
    String until=Instant.now().plusSeconds(seconds).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString();
    return PeriodicPreflight.of(p.deepCopy().put("expiresAt",until).put("attestationExpiresAt",until));
  }
  private static String name(PeriodicPreflight p){return PeriodicPreflight.name(p.scope());}
  private void observed(PeriodicPreflight p,UUID publication,String clocks){
    db.update("update ouf_ingestion.periodic_reservation set observed_publication=?,"+clocks+" where preflight_name=?",publication,name(p));
  }
  private static PublishedActivation activation(PeriodicPreflight p){
    var activation=mock(PublishedActivation.class);
    when(activation.enabled()).thenReturn(true);
    when(activation.tenantId()).thenReturn(str(p.scope(),"tenant"));
    when(activation.sourceId()).thenReturn(str(p.scope(),"sourceId"));
    return activation;
  }
  private void assertProbing(PeriodicPreflight p){
    assertTrue(db.queryForObject("""
        select verification_block_code is null
          and verification_retry_at between clock_timestamp()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        from ouf_ingestion.periodic_reservation where preflight_name=?
        """,Boolean.class,name(p)));
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.periodic_retry_alert where source_id=? and operation='VERIFICATION'
        """,Integer.class,str(p.scope(),"sourceId")));
  }

  @Test void firstLotAtomicSnapshotReleaseAndDrift(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    var source=mock(CodelistPrepublicationReader.Source.class);
    var reader=new CodelistPrepublicationReader(store,source);
    var mandate=CodelistExchangeTest.fresh();
    var page=CodelistExchangeTest.fixture("SNAPSHOT").at("/response/body/page");
    when(source.authorized(mandate)).thenReturn(true);
    when(source.authorizedSnapshot(eq(mandate),isNull(),anyLong())).thenReturn(page);
    assertTrue(reader.accept(mandate));
    assertTrue(reader.result(mandate).isEmpty());
    reader.tick();
    var restarted=new CodelistPrepublicationReader(new CodelistRecoveryRepository(db,tx,2),source);
    assertTrue(restarted.accept(mandate));
    assertEquals(CodelistExchangeTest.fixture("FIRST_LOT").at("/response/body/evidence"),
        restarted.result(mandate).orElseThrow().required("evidence"));
    verify(source,times(3)).authorized(mandate);
    assertThrows(CodelistExchange.Refusal.class,()->reader.accept(mandate.deepCopy()
        .put("expiresAt",Instant.now().plusSeconds(600).toString())));
    var other=mandate.deepCopy().put("operationId",h(arr().add("other")));
    String key=str(other,"operationId");
    assertTrue(store.enqueue("FIRST_LOT",key,"test-1",other));
    var claim=store.claim("FIRST_LOT").orElseThrow();
    ObjectNode different=page.deepCopy();
    different.put("inputHash",h(arr()));
    var checkpoint=obj().put("pages",1);
    checkpoint.putObject("pin").set("inputHash",different.required("inputHash"));
    assertThrows(IllegalArgumentException.class,()->store.page(claim,different,checkpoint,false));
    store.finish(claim,obj().put("refused",422));
    when(source.authorized(mandate)).thenReturn(false);
    assertThrows(LotRuntime.Transient.class,()->restarted.result(mandate));
    assertTrue(store.result(mandate).isEmpty());
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '2 days' where work_key=?",str(mandate,"operationId"));
    var pending=store.claim("FIRST_LOT").orElseThrow();
    when(source.probeMandate(mandate,pending.fence()))
        .thenReturn(CodelistRecoveryRuntimeTest.mandateProbe(mandate,pending.fence(),"REVOKED"));
    restarted.read(pending);
    assertEquals(403,assertThrows(CodelistExchange.Refusal.class,()->store.result(mandate)).status);
    verify(source,times(1)).authorizedSnapshot(any(),any(),anyLong());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={401,408,425,429,507,599,403,422})
  void preflightRenewalKeepsAckAndAttempts(int status){
    ObjectNode p=CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body").deepCopy();
    p.withObject("/scope").put("sourceId","renew-"+UUID.randomUUID());
    String until=Instant.now().plusSeconds(300).truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString();
    var first=PeriodicPreflight.of(p.put("expiresAt",until).put("attestationExpiresAt",until));
    assertTrue(reservations.exchange(first,null,0));
    String later=Instant.parse(until).plusSeconds(600).toString();
    var next=PeriodicPreflight.of(p.deepCopy().put("expiresAt",later).put("attestationExpiresAt",later));
    String name=PeriodicPreflight.name(first.scope());
    db.update("""
        update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp()-interval '1 second',
          verification_attempts=7,verification_block_code=? where preflight_name=?
        ""","ING_ACTIVATION_GATEWAY_"+status,name);
    // An untyped 403 of a service proves no revocation: only the judged request stays closed.
    if(status==422){
      assertFalse(reservations.exchange(next,null,0));
      return;
    }
    assertTrue(reservations.exchange(next,null,0));
    assertTrue(reservations.exchange(next,null,0));
    assertEquals(2,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_emission where preflight_name=? and ack->>'preflightHash'=digest
        """,Integer.class,name));
    assertEquals(7,db.queryForObject("""
        select verification_attempts from ouf_ingestion.periodic_reservation where preflight_name=?
        """,Integer.class,name));
  }

  /** Policies and identities of a service are reloaded while it works: its 403 is a wait, also when it was saved as the end. */
  @Test void aPassingServiceRefusalNeverClosesAReadOfTheFirstVocabularies(){
    var gateway=mock(CodelistGateway.class);
    ObjectNode mapping=CodelistExchangeTest.fixture("CHECK_I").at("/request/body/mapping").deepCopy();
    String tenant=str(mapping.required("scope"),"tenant"),source="forbidden-"+UUID.randomUUID();
    mapping.withObject("/scope").put("sourceId",source);
    var semantic=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    var forbidden=CodelistExchange.failure(403,List.of("600"),"ING_CODELIST_REFUSED");
    when(gateway.post(any(),any())).thenThrow(forbidden);
    assertSame(forbidden,assertThrows(RuntimeException.class,()->semantic.stage(mapping)));
    var name=org.mockito.ArgumentCaptor.forClass(String.class);
    var asked=org.mockito.ArgumentCaptor.forClass(JsonNode.class);
    verify(gateway).post(name.capture(),asked.capture());
    String key=h(arr().add(tenant).add(source).add(name.getValue()).add(asked.getValue()));
    assertTrue(db.queryForObject("""
        select refused is null and attempts=1 and due>clock_timestamp()+interval '9 minutes'
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
    // Nobody is asked before the wait ends.
    assertThrows(LotRuntime.Transient.class,()->semantic.stage(mapping));
    verify(gateway,times(1)).post(any(),any());
    // As the previous version left it.
    db.update("update ouf_ingestion.codelist_read set refused=403,due=now() where read_key=?",key);
    assertThrows(LotRuntime.Transient.class,()->semantic.stage(mapping));
    verify(gateway,times(2)).post(any(),any());
    assertTrue(db.queryForObject("select refused is null and attempts=2 from ouf_ingestion.codelist_read where read_key=?",Boolean.class,key));
    // What is refused for its content stays refused.
    reset(gateway);
    when(gateway.post(any(),any())).thenThrow(CodelistExchange.failure(410,List.of(),"ING_CODELIST_REFUSED"));
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",key);
    for(int i=0;i<3;i++)
      assertEquals(410,assertThrows(CodelistExchange.Refusal.class,()->semantic.stage(mapping)).status);
    verify(gateway,times(1)).post(any(),any());
  }

  @Test void aRecoveryWaitsForAServiceRefusalAndEndsWithARevocation(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","src").put("operationId",tenant)
        .put("evidenceRef","ref").put("expiresAt",Instant.now().plusSeconds(3600).toString());
    assertTrue(store.enqueue("FIRST_LOT",tenant,"epoch",mandate));
    var claim=store.claim("FIRST_LOT").orElseThrow();
    store.pause(claim,CodelistExchange.failure(403,List.of(),"ING_CODELIST_REFUSED"));
    assertTrue(store.result(mandate).isEmpty());
    db.update("update ouf_ingestion.codelist_work set due=now() where work_key=?",claim.key());
    var again=store.claim("FIRST_LOT").orElseThrow();
    assertEquals(claim.key(),again.key());
    // The owner answered: the mandate is no longer current.
    store.pause(again,new CodelistExchange.Refusal(403));
    assertEquals(403,assertThrows(CodelistExchange.Refusal.class,()->store.result(mandate)).status);
  }

  /** The first of the queue cannot be understood: the next one is read all the same. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"partial","truncated","invalidUtf8"})
  void anUnreadableReadGoesBehindTheOthers(String damage)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    String tenant="synthetic-"+UUID.randomUUID();
    var mapping=v2Mapping(f,tenant);
    var gateway=mock(CodelistGateway.class);
    var client=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    when(gateway.post(anyString(),any())).thenThrow(new LotRuntime.Transient(null));
    assertThrows(LotRuntime.Transient.class,()->client.stageV2(mapping));
    String profile=CodelistV2.PROFILE;
    db.update("update ouf_ingestion.codelist_read set due=now()-interval '1 minute' where retry_tenant=?",tenant);
    // V41 classifies a legacy row without making a call under the disabled profile.
    assertTrue(db.update("update ouf_ingestion.codelist_read set retry_profile=null where retry_tenant=? and retry_profile=?",
        tenant,profile)>0);
    client.resumeV2(false,true,pin->fail("v2 disabled"));
    assertTrue(db.queryForObject("""
        select bool_and(retry_profile=? and due<now()) from ouf_ingestion.codelist_read where retry_tenant=?
        """,Boolean.class,profile,tenant));
    String bad="unreadable-"+tenant;
    db.update("insert into ouf_ingestion.codelist_read(read_key,fence,due,retry_tenant,retry_v2) values(?,1,now()-interval '1 hour',?,?)",
        bad,tenant,switch(damage){
          case "truncated" -> new byte[]{'{'};
          case "invalidUtf8" -> new byte[]{(byte)0xff};
          default -> canonical(obj().set("request",obj().set("extensions",arr().add(profile))));
        });
    clearInvocations(gateway);
    client.resumeV2(true,false,pin->{});
    verify(gateway,never()).post(anyString(),any());
    assertTrue(db.queryForObject("""
        select incident_open and due>now()+interval '10 minutes' from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,bad));
    client.resumeV2(true,false,pin->{});
    verify(gateway,atLeastOnce()).post(anyString(),any());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={400,409,410,422})
  void v2RefusalClosesOnlyTheReadAndNewCheckCanFetchTheSameDigest(int status)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    String tenant="synthetic-"+UUID.randomUUID();
    var mapping=v2Mapping(f,tenant);
    var gateway=mock(CodelistGateway.class);
    var client=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    when(gateway.post(anyString(),any())).thenThrow(new CodelistExchange.Refusal(status));
    assertEquals(status,assertThrows(CodelistExchange.Refusal.class,()->client.stageV2(mapping)).status);
    var key=receiptKey(f);
    assertTrue(db.queryForObject("""
        select refused=? and not incident_open and retry_tenant is null
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,status,key));
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",key);
    client.resumeV2(true,false,pin->fail("closed"));
    verify(gateway,times(1)).post(anyString(),any());
    mapping.put("bundleHash",h(mapping));
    doAnswer(i->v2Reply(f,i.getArgument(1))).when(gateway).post(anyString(),any());
    new CodelistSemanticClient(db,tx,gateway,tenant,536870912).stageV2(mapping);
    assertTrue(db.queryForObject("""
        select refused is null and attempts=0 and cumulative=2 and fence=2 and retry_v2 is null
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
  }

  @Test void v2ExpiredReadClosesAndFreshCheckRestarts(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    String tenant="synthetic-"+UUID.randomUUID();
    var mapping=v2Mapping(f,tenant);
    var gateway=mock(CodelistGateway.class);
    when(gateway.post(anyString(),any())).thenThrow(new LotRuntime.Transient(null));
    var client=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    assertThrows(LotRuntime.Transient.class,()->client.stageV2(mapping));
    var key=receiptKey(f);
    var owner=CodelistV2ExchangeTest.installation(dir,tenant);
    owner.codelists=new CodelistIndexCache(db,true);
    owner.codelists.v2=true;
    var worker=new CodelistV2ReadWorker(client,owner);
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",key);
    worker.tick();
    assertTrue(db.queryForObject("select refused is null and attempts=2 from ouf_ingestion.codelist_read where read_key=?",Boolean.class,key));
    java.nio.file.Files.write(dir.resolve(PeriodicPreflight.name(mapping.get("scope"))),
        canonical(mapping.deepCopy().put("expiresAt","2020-01-01T00:00:00Z")));
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",key);
    worker.tick();
    worker.tick();
    verify(gateway,times(1)).post(anyString(),any());
    var closed=db.queryForObject("""
        select retry_v2 from ouf_ingestion.codelist_read where read_key=? and refused=410
          and not incident_open and retry_tenant is null and cumulative=3
        """,byte[].class,key);
    assertEquals("EXPIRED",str(parse(closed),"reason"));
    mapping.put("bundleHash",h(mapping));
    doAnswer(i->v2Reply(f,i.getArgument(1))).when(gateway).post(anyString(),any());
    client.stageV2(mapping);
    assertTrue(db.queryForObject("""
        select refused is null and attempts=0 and cumulative=4 and fence=4 and retry_v2 is null
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void v2IntegrityIncidentAndRevocationAcrossRestart(boolean third,@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    if(third)CodelistV3Test.upgrade(f);
    String tenant="synthetic-"+UUID.randomUUID();
    var mapping=v2Mapping(f,tenant);
    var gateway=mock(CodelistGateway.class);
    when(gateway.post(anyString(),any())).thenAnswer(i->{
      var reply=v2Reply(f,i.getArgument(1)).deepCopy();
      reply.withObject("/content").put("assessmentRef",UUID.randomUUID().toString());
      return reply;
    });
    var client=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    assertEquals(Duration.ofSeconds(900),assertThrows(LotRuntime.Transient.class,()->client.stageV2(mapping)).after);
    var key=receiptKey(f);
    assertTrue(db.queryForObject("""
        select incident_open and attempts=1 and due>clock_timestamp()+interval '14 minutes'
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
    var owner=CodelistV2ExchangeTest.installation(dir,tenant);
    owner.journal.control(mapping.get("scope"),s->s.put("revoked",true));
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",key);
    owner.codelists=new CodelistIndexCache(db,true);
    owner.codelists.v2=third;
    owner.codelists.v3=!third;
    var worker=new CodelistV2ReadWorker(new CodelistSemanticClient(db,tx,gateway,tenant,536870912),owner);
    worker.tick();
    assertEquals(1,db.queryForObject("select attempts from ouf_ingestion.codelist_read where read_key=?",Integer.class,key));
    owner.codelists.v2=!third;
    owner.codelists.v3=third;
    worker.tick();
    worker.tick();
    verify(gateway,times(1)).post(anyString(),any());
    var closed=db.queryForObject("""
        select retry_v2 from ouf_ingestion.codelist_read where read_key=? and refused=410
          and not incident_open and retry_tenant is null and cumulative=2
        """,byte[].class,key);
    assertEquals("REVOKED",str(parse(closed),"reason"));
    assertEquals(0,db.queryForObject("select count(*) from ouf_ingestion.codelist_artifact where tenant=?",Integer.class,tenant));
  }
  private static com.fasterxml.jackson.databind.node.ObjectNode v2Mapping(com.fasterxml.jackson.databind.node.ObjectNode f,String tenant){
    var context=f.withObject("/evidence/context").put("tenant",tenant);
    f.withObject("/receipt").put("tenant",tenant);
    CodelistV2ScaleTest.seal(f);
    var mapping=obj().put("generation",str(context,"generation")).put("bundleHash",h(f));
    mapping.putObject("scope").put("tenant",tenant).put("sourceId",str(context,"sourceId")).put("bundleRef","urn:synthetic:bundle");
    mapping.putArray("include").addObject().set("codelist",f.get("published"));
    return mapping;
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void storedFullEvidenceAndMissingApiProof(boolean third)throws Exception{
    var f=CodelistV2RuntimeTest.apiFixture(third);
    CodelistV2RuntimeTest.addDescriptions(f);
    String tenant="synthetic-"+UUID.randomUUID();
    var mapping=v2Mapping(f,tenant);
    var gateway=mock(CodelistGateway.class);
    when(gateway.post(anyString(),any())).thenAnswer(call->v2Reply(f,call.getArgument(1)));
    new CodelistSemanticClient(db,tx,gateway,tenant,536870912).stageV2(mapping);
    CodelistV2RuntimeTest.checkMissing(f,new CodelistIndexCache(db,true));
  }

  private static String receiptKey(JsonNode f){
    var context=f.at("/evidence/context");
    var request=obj().put("kind","receipt").put("digest",h(f.get("receipt")));
    request.putArray("extensions").add(CodelistV2.third(f.get("published"))?CodelistV3.PROFILE:CodelistV2.PROFILE);
    for(String k:List.of("tenant","sourceId","generation"))request.set(k,context.get(k));
    return h(arr().add(context.get("tenant")).add(context.get("sourceId")).add("ARTIFACT_I_receipt").add(request));
  }
  private static JsonNode v2Reply(JsonNode f,JsonNode request){
    if(request.has("ordinal"))return request.path("ordinal").asInt()==-1?f.get("manifest"):f.at("/pages/0");
    String kind=str(request,"kind");
    return obj().put("kind",kind).put("digest",h(f.get(kind))).set("content",f.get(kind));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void v2DamagedPageResumesAfterRestartAndSpentWindow(boolean third)throws Exception{
    var fixture=CodelistV2ScaleTest.synthetic(257);
    if(third)CodelistV3Test.upgrade(fixture);
    var context=fixture.withObject("/evidence/context");
    String tenant="synthetic-"+UUID.randomUUID(),source=str(context,"sourceId");
    context.put("tenant",tenant);
    fixture.withObject("/receipt").put("tenant",tenant);
    CodelistV2ScaleTest.seal(fixture);
    var mapping=obj().put("generation",str(context,"generation")).put("bundleHash",h(fixture));
    mapping.putObject("scope").put("tenant",tenant).put("sourceId",source);
    mapping.putArray("include").addObject().set("codelist",fixture.get("published"));
    var gateway=mock(CodelistGateway.class);
    when(gateway.post(anyString(),any())).thenAnswer(call->{
      JsonNode request=call.getArgument(1);
      String name=call.getArgument(0);
      CodelistV2Exchange.request(name,request,List.of());
      if(name.startsWith("ARTIFACT_")){
        var result=obj().put("kind",str(request,"kind")).put("digest",str(request,"digest"));
        result.set("content",fixture.get(str(request,"kind")));
        return result;
      }
      if(name.equals("MANIFEST_I"))return fixture.get("manifest");
      if(request.path("ordinal").asInt()==0)return fixture.at("/pages/0");
      return obj();
    });
    var first=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    assertThrows(LotRuntime.Transient.class,()->first.stageV2(mapping));
    var req=org.mockito.ArgumentCaptor.forClass(JsonNode.class);
    verify(gateway,times(2)).post(eq("PAGE_I"),req.capture());
    // Pages are asked together: only the ordinal names the damaged one.
    var last=req.getAllValues().stream().filter(q->q.get("ordinal").intValue()==1).findFirst().orElseThrow();
    assertEquals(third,CodelistV2Exchange.third(last));
    String key=h(arr().add(tenant).add(source).add("PAGE_I").add(last));
    assertEquals(1,db.update("""
        update ouf_ingestion.codelist_read set attempts=127,cumulative=127,started_at=now()-interval '25 hours',
          due=now()-interval '1 minute' where read_key=?
        """,key));
    var restarted=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    doThrow(new LotRuntime.Transient(Duration.ofHours(2))).doReturn(fixture.at("/pages/1"))
        .when(gateway).post("PAGE_I",last);
    assertThrows(LotRuntime.Transient.class,()->restarted.stageV2(mapping));
    assertTrue(db.queryForObject("""
        select incident_open and attempts=128 and due>clock_timestamp()+interval '119 minutes'
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
    assertThrows(LotRuntime.Transient.class,()->first.stageV2(mapping));
    db.update("update ouf_ingestion.codelist_read set due=now()-interval '1 minute' where read_key=?",key);
    restarted.resumeV2(!third,third,pin->{throw new SecurityException();});
    verify(gateway,times(3)).post(eq("PAGE_I"),any());
    assertTrue(db.queryForObject("""
        select incident_open and cumulative=129 and due between now()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
    db.update("update ouf_ingestion.codelist_read set due=now()-interval '1 minute' where read_key=?",key);
    var calls=new java.util.concurrent.atomic.AtomicInteger();
    restarted.resumeV2(!third,third,pin->{
      assertTrue(pin.get("bundleHash").equals(mapping.get("bundleHash")));
      calls.incrementAndGet();
    });
    assertEquals(2,calls.get());
    first.stageV2(mapping);
    verify(gateway,times(1)).post(eq("MANIFEST_I"),any());
    verify(gateway,times(4)).post(eq("PAGE_I"),any());
    assertTrue(db.queryForObject("""
        select not incident_open and attempts=0 and cumulative=130
        from ouf_ingestion.codelist_read where read_key=?
        """,Boolean.class,key));
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_read_history where read_key=? and cumulative=130
        """,Integer.class,key));
    var cache=new CodelistIndexCache(db,true);
    cache.v2=!third;
    cache.v3=third;
    var rule=fixture.at("/published/rule");
    var pin=CodelistV2RuntimeTest.pin(rule);
    var resolver=cache.compileV2(tenant,source,fixture.get("published"),pin,null,null);
    assertTrue(resolver.resolve(fixture.at("/evidence/observations/0/input")).has("iri"));
  }

  @Test void semanticReadSurvivesProcessLossAndInstallsLocally(){
    var gateway=mock(CodelistGateway.class);
    var mapping=CodelistExchangeTest.fixture("CHECK_I").at("/request/body/mapping");
    String tenant=str(mapping.required("scope"),"tenant");
    var client=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    for(String name:List.of("ARTIFACT_I_receipt","ARTIFACT_I_evidence","MANIFEST_I","PAGE_I")){
      var v=CodelistExchangeTest.fixture(name);
      var call=when(gateway.post(eq(name),eq(v.at("/request/body"))));
      if("PAGE_I".equals(name))call=call.thenThrow(new LotRuntime.Transient(Duration.ofHours(2)))
          .thenThrow(new LotRuntime.Transient(null));
      call.thenReturn(v.at("/response/body"));
    }
    assertThrows(LotRuntime.Transient.class,()->client.stage(mapping));
    var restarted=new CodelistSemanticClient(db,tx,gateway,tenant,536870912);
    assertThrows(LotRuntime.Transient.class,()->restarted.stage(mapping));
    verify(gateway,times(1)).post(eq("PAGE_I"),any());
    var key=h(arr().add(tenant).add("prisma-csv").add("PAGE_I").add(CodelistExchangeTest.fixture("PAGE_I").at("/request/body")));
    assertEquals(1,db.update("""
        update ouf_ingestion.codelist_read set due=now()-interval '1 minute',started_at=clock_timestamp()-interval '25 hours'
          where read_key=? and due>clock_timestamp()+interval '1 hour'
        """,key));
    assertThrows(LotRuntime.Transient.class,()->restarted.stage(mapping));
    assertThrows(LotRuntime.Transient.class,()->client.stage(mapping));
    verify(gateway,times(2)).post(eq("PAGE_I"),any());
    assertEquals(1,db.update("""
        update ouf_ingestion.codelist_read set due=now()-interval '1 minute'
        where read_key=? and incident_open and due between now()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        """,key));
    restarted.stage(mapping);
    clearInvocations(gateway);
    restarted.stage(mapping);
    verifyNoInteractions(gateway);
    var cache=new CodelistIndexCache(db,true);
    var candidate=CodelistExchangeTest.fixture("CHECK_I").at("/request/body");
    var archive=MappingAuthority.candidateArchive(candidate,CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body"));
    var plan=new MappingPlan(mapping,archive,null,false,cache);
    MappingInstallation.checkNative(candidate.required("publication"),plan);
    cache.remember(mapping);
    cache.target(CodelistExchangeTest.fixture("RECHECK").at("/request/body"));
    var resolver=cache.compile(tenant,"prisma-csv",mapping.at("/include/1/codelist"),mapping.at("/valueMaps/0"));
    assertNotNull(resolver);
  }

  @Test void successfulPagesDoNotSpendIncidentBudget(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","src").put("operationId",tenant)
        .put("evidenceRef","ref").put("expiresAt",Instant.now().plusSeconds(3600).toString());
    assertTrue(store.enqueue("FIRST_LOT",tenant,"epoch",mandate));
    for(int i=1;i<=128;i++)
      store.page(store.claim("FIRST_LOT").orElseThrow(),obj(),obj().put("pages",i),false);
    var next=new CodelistRecoveryRepository(db,tx,2).claim("FIRST_LOT").orElseThrow();
    store.pause(next,new LotRuntime.Transient(null));
    assertTrue(db.queryForObject("""
        select attempts=1 and cumulative=129 and not spent and not incident_open
          and due < clock_timestamp()+interval '10 seconds'
        from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '1 minute' where tenant=?",tenant);
    store.finish(store.claim("FIRST_LOT").orElseThrow(),obj());
  }

  @Test void V23_V24_V25_V29_V30_sharedFenceAndRestart()throws Exception{
    var store=new CodelistRecoveryRepository(db,tx,2);
    ObjectNode request=CodelistExchangeTest.fixture("RECHECK").at("/request/body").deepCopy();
    String tenant=UUID.randomUUID().toString();
    request.put("tenant",tenant);
    String key=CodelistRecoveryWorker.key(request);
    String kind="RECOVERY";
    assertTrue(store.enqueue(kind,key,"dependency",request));
    assertTrue(store.enqueue(kind,key,"dependency",request));
    var first=store.claim(kind).orElseThrow();
    assertEquals(tenant,first.tenant());
    assertTrue(store.claim(kind).isEmpty());
    var prepared=CodelistRecoveryWorker.completion(request,"SUPERSEDED",null);
    store.prepare(first,prepared);
    db.update("""
        update ouf_ingestion.codelist_work set lease_until=clock_timestamp()-interval '1 second',
          started_at=clock_timestamp()-interval '25 hours' where tenant=?
        """,tenant);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    var successor=restarted.claim(kind).orElseThrow();
    assertTrue(successor.spent());
    assertEquals(prepared,successor.prepared());
    assertThrows(IllegalStateException.class,()->store.finish(first,prepared));
    restarted.pause(successor,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(restarted.claim(kind).isEmpty());
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_pressure where tenant=? and incident_open
        """,Integer.class,tenant));
    db.update("update ouf_ingestion.codelist_work set due=now()-interval '1 minute',retry_after=null where tenant=?",tenant);
    assertTrue(restarted.resume(restarted.claim(kind).orElseThrow(),"probe-1"));
    var current=restarted.claim(kind).orElseThrow();
    assertFalse(current.spent());
    assertEquals(1,current.attempts());
    restarted.finish(current,prepared);
    assertTrue(store.claim(kind).isEmpty());
    assertEquals(4L,db.queryForObject("select cumulative from ouf_ingestion.codelist_work where tenant=?",Long.class,tenant));
  }
}
