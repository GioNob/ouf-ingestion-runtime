package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * An approved file whose technical proofs expire before it is admitted, or while its lot is running.
 * Admission, journal and SQL are the real ones. The clocks of Java and of the database move together:
 * the database reads clock_timestamp() from a schema that adds the time already passed.
 * Onboarding is a stand-in that renews as RowCsvExecution.reissue does: PREFLIGHT, CHECK, one more positive
 * event for each stream, and then either a first grant with both events or the same grant confirmed again.
 */
@SpringBootTest
class CsvLongLotTest {
  private static final long LATER=90_000;
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){
    Postgres17RuntimeTest.db(r);
    r.add("spring.datasource.hikari.connection-init-sql",()->"set search_path to ouf_test_clock,pg_catalog,public");
  }
  @Autowired JdbcClient db;
  @TempDir Path dir;
  private CsvDispatchTest csv;
  private long passed;

  @BeforeEach void setup()throws Exception{
    db.sql("create schema if not exists ouf_test_clock").update();
    db.sql("create table if not exists ouf_test_clock.passed(seconds bigint)").update();
    db.sql("""
        create or replace function ouf_test_clock.clock_timestamp() returns timestamptz language sql volatile as
        $$select pg_catalog.clock_timestamp()+coalesce((select max(seconds) from ouf_test_clock.passed),0)*interval '1 second'$$
        """).update();
    at(0);
    db.sql("delete from ouf_ingestion.periodic_reservation").update();
    csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.repository=new PeriodicReservationRepository(db){
      // The confirmation of the owner lasts 30 seconds of the real clock.
      @Override public boolean receive(PeriodicPreflight proof,String partition,long until){
        return super.receive(proof,partition,until+passed*1000);
      }
      @Override void checked(CsvPublication checked,long until){super.checked(checked,until+passed*1000);}
    };
    csv.setupCandidate(null,null);
    csv.lifecycle=csv.new Lifecycle();
    csv.lifecycle.longOutage=true;
  }

  private void at(long seconds){
    passed=seconds;
    db.sql("delete from ouf_test_clock.passed").update();
    db.sql("insert into ouf_test_clock.passed values(:s)").param("s",seconds).update();
  }
  private void poll(long seconds){
    at(seconds);
    csv.worker(seconds).poll();
  }
  private MappingInstallation installation(long seconds){
    at(seconds);
    var clock=Clock.fixed(csv.now.plusSeconds(seconds),ZoneOffset.UTC);
    var one=csv.replica();
    ReflectionTestUtils.setField(one.authority,"clock",clock);
    ReflectionTestUtils.setField(one.authority.withdrawals,"clock",clock);
    ReflectionTestUtils.setField(ReflectionTestUtils.getField(one.authority,"decisions"),"clock",clock);
    return one;
  }

  /** PREFLIGHT and CHECK of a later proof of the same approval. */
  private PeriodicPreflight preflight(long seconds,boolean check){
    var one=installation(seconds);
    String expiry=csv.now.plusSeconds(seconds+8000).toString();
    var proof=PeriodicPreflight.of(without(csv.template,"events").put("expiresAt",expiry).put("attestationExpiresAt",expiry));
    assertTrue(one.receiveCsv(proof));
    if(!check)return proof;
    var local=one.compatibility(csv.checkedCandidate,proof.body());
    assertEquals(expiry,str(local,"expiresAt"));
    ((ObjectNode)csv.owners.evidence.at("/attestations/1")).put("expiresAt",expiry);
    csv.owners.evidence.withArray("attestations").set(0,local);
    return proof;
  }

  private void renew(long seconds){
    var proof=preflight(seconds,true);
    String expiry=str(proof.body(),"expiresAt");
    for(String owner:List.of("ONBOARDING","AUTHORIZATION"))event(seconds,owner,true,expiry);
    if(csv.committed==null)csv.template.put("expiresAt",expiry).put("attestationExpiresAt",expiry);
    else csv.lifecycle.renewal="OK";
  }

  /** Through the same checks of the controller, and into the durable inbox. */
  private void event(long seconds,String owner,boolean allowed,String expiry){
    var one=installation(seconds);
    var stream=csv.template.withObject("/events").withArray(owner);
    ObjectNode next=stream.get(stream.size()-1).deepCopy();
    next.put("eventId",UUID.randomUUID().toString()).put("sequence",stream.size()+1).put("version",stream.size()+1)
        .put("effectiveAt",csv.now.plusSeconds(seconds).toString()).put("revoked",!allowed);
    if(allowed)stream.add(next);
    String bundle=str(csv.scope,"bundleRef");
    boolean publish=owner.equals("ONBOARDING");
    var wire=without(next,"revoked").put("producer",owner).put("operation",publish?"PUBLISH":"MAPPING_READ")
        .put("scope",publish?"PUBLISH:"+bundle:arr().add("MAPPING_READ").add(bundle).add("INGESTION_RUNTIME").toString())
        .put("decisionRef","test:"+str(next,"eventId")).put("allowed",allowed).put("freshUntil",expiry)
        .put("withdrawalHead",0).put("bundleRef",bundle);
    wire.set("configRevision",csv.owners.evidence.required("configRevision"));
    wire.set("authorityVersion",next.required("version"));
    wire.set("version",csv.owners.evidence.required("onboardingVersionId"));
    csv.repository.control(wire,allowed);
    one.authority.withdrawals.exchange(owner,true,false,wire,str(wire,"eventId"));
  }

  private void waiting(){
    assertFalse(csv.admission().has("stop"),csv.admission()::toString);
    assertFalse(csv.admission().has("done"));
  }
  private void loaded(long from){
    for(int i=0;i<4 && !csv.admission().has("done");i++)poll(from+i*1000L);
    assertTrue(csv.admission().has("done"),csv.admission()::toString);
    at(from);
    csv.finishOnce(from);
    assertEquals(1,csv.lifecycle.reads);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void fileNotAdmittedWithinADayStartsAfterTheRenewal(boolean tried){
    csv.headStatus=503;
    if(tried)for(long second=0;second<LATER;second+=3600)poll(second);
    csv.headStatus=200;
    if(tried)waiting();
    renew(LATER);
    loaded(LATER);
    assertEquals(1,csv.posts);
  }

  @Test void renewalByANewProducerLeavesTheFirstProofIntact(){
    var first=csv.installation.csv(csv.scope).proof();
    csv.template.put("onboardingClient",UUID.randomUUID().toString());
    renew(LATER);
    var restarted=installation(LATER);
    var original=restarted.csv(csv.scope);
    assertEquals(first,original.proof());
    assertNotEquals(first.hash(),restarted.live(original).hash());
    loaded(LATER);
    assertEquals(1,csv.posts);
  }

  @Test void aLotGrantedToANewProducerResumesAfterADay(){
    csv.template.put("onboardingClient",UUID.randomUUID().toString());
    renew(10_000);
    for(int i=0;i<16 && csv.lifecycle.outcome==null;i++)poll(10_000);
    assertNotNull(csv.lifecycle.outcome);
    renew(LATER);
    csv.finishOnce(LATER);
    assertEquals(1,csv.posts);
  }

  @Test void aFileThatWaitsForDaysIsRenewedEveryTime(){
    csv.headStatus=503;
    for(int day=1;day<=3;day++){
      renew(LATER*day);
      poll(LATER*day);
      waiting();
    }
    csv.headStatus=200;
    loaded(LATER*3+1000);
  }

  @Test void aRenewalStillToBeCheckedAdmitsNothing(){
    preflight(LATER,false);
    poll(LATER);
    assertEquals(0,csv.heads);
    renew(LATER+100);
    loaded(LATER+1000);
  }

  @Test void aLotGrantedButNotAdmittedResumesAfterADay(){
    csv.beforeActive=()->{throw new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);};
    for(long second=0;second<LATER;second+=3600)poll(second);
    waiting();
    assertEquals(1,csv.posts);
    csv.beforeActive=()->{};
    renew(LATER);
    loaded(LATER);
    assertEquals(1,csv.posts);
  }

  @Test void aGrantWhoseReplyWasLostIsRecoveredAfterADay(){
    csv.lost=new java.io.EOFException();
    poll(0);
    assertEquals(1,csv.posts);
    assertEquals("REQUESTED",csv.command().path("stage").textValue());
    renew(LATER);
    loaded(LATER);
    assertEquals(2,csv.posts);
  }

  private void untilOutcome(){
    for(int i=0;i<16 && csv.lifecycle.outcome==null;i++)poll(0);
    assertNotNull(csv.lifecycle.outcome);
  }
  @Test void aLotInProgressResumesAfterADay(){
    untilOutcome();
    poll(LATER-1000);
    assertFalse(csv.lifecycle.state().has("hold"));
    renew(LATER);
    csv.finishOnce(LATER);
    assertEquals(1,csv.lifecycle.reads);
  }

  @ParameterizedTest @ValueSource(strings={"ONBOARDING","AUTHORIZATION"})
  void aRefusalAfterADayStopsTheFileForGood(String owner){
    csv.headStatus=503;
    poll(0);
    csv.headStatus=200;
    renew(LATER);
    event(LATER+10,owner,false,csv.now.plusSeconds(LATER+10).toString());
    poll(LATER+1000);
    assertEquals("REVOKED",csv.admission().path("reason").asText());
    renewIgnoringRefusal();
    poll(LATER+4000);
    assertEquals("REVOKED",csv.admission().path("reason").asText());
    assertEquals(0,csv.posts);
    assertTrue(csv.lifecycle.effects.isEmpty());
  }
  private void renewIgnoringRefusal(){
    // A refusal is never undone, not even by a later proof.
    assertThrows(RuntimeException.class,()->preflight(LATER+3000,true));
  }

  @Test void aRefusalAfterADayStopsTheRunningLotForGood(){
    untilOutcome();
    renew(LATER);
    event(LATER+10,"AUTHORIZATION",false,csv.now.plusSeconds(LATER+10).toString());
    int effects=csv.lifecycle.effects.size();
    for(int i=1;i<5;i++)poll(LATER+i*1000L);
    assertEquals("REVOKED",csv.lifecycle.state().at("/hold/reason").asText());
    assertEquals(effects,csv.lifecycle.effects.size());
  }
}
