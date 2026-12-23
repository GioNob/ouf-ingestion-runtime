package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MappingDecisionsTest {
  @TempDir Path root;
  private final Instant start=Instant.parse("2026-01-01T00:00:00Z");
  private final ObjectNode scope=obj().put("tenant","t");
  private final ObjectNode grant=obj().put("expiresAt",start.plusSeconds(10).toString());
  private LotJournal journal;

  @BeforeEach void setup(){
    journal=new LotJournal(root,65536);
    grant.set("scope",scope);
    grant.putObject("base");
    grant.putObject("fileProof");
    grant.putObject("lot").put("lotId","lot");
    for(String owner:new String[]{"ONBOARDING","AUTHORIZATION"})
      grant.withObject("/events").putArray(owner).addObject().put("sequence",1).put("version",1)
          .put("effectiveAt",start.toString()).set("scope",scope);
  }

  @Test void v2GrantDecisionsKeepTheNineFieldsAndOnlyConsentOnRenewal(){
    grant.putArray("extensions").add("ouf.codelist.v2");
    var clock=Clock.fixed(start,ZoneOffset.UTC);
    MappingDecisions.Reader reader=(owner,s)->{
      var decision=obj().put("producer",owner).put("recipient","INGESTION_RUNTIME")
          .put("sequence",1).put("version",1).put("effectiveAt",start.toString())
          .put("expiresAt",start.plusSeconds(10).toString()).put("allowed",true).put("grantHash",h(grant));
      decision.set("scope",scope);
      return decision;
    };
    new MappingDecisions(reader,clock,journal).check(grant);
    var extra=new MappingDecisions((owner,s)->{
      var answer=(ObjectNode)reader.read(owner,s);
      answer.set("extensions",grant.get("extensions"));
      return answer;
    },clock,journal);
    assertThrows(RuntimePorts.GatewayFailure.class,()->extra.check(grant));
    journal.control(scope,s->s.put("grantHash",h(grant)).withObject("/lotGrants")
        .putObject(h(grant.get("lot"))).put("grant",h(grant)));
    var renewal=new MappingDecisions((owner,s)->((ObjectNode)reader.read(owner,s))
        .put("effectiveAt",start.plusSeconds(10).toString()).put("expiresAt",start.plusSeconds(60).toString())
        .put("consentExpiresAt",start.plusSeconds(45).toString()),Clock.fixed(start.plusSeconds(11),ZoneOffset.UTC),journal);
    assertEquals(start.plusSeconds(45),renewal.check(grant,true));
  }

  @Test void v2DecisionOutageAndMalformedReplyDoNotRevoke(){
    grant.putArray("extensions").add("ouf.codelist.v2");
    var clock=Clock.fixed(start,ZoneOffset.UTC);
    for(int status:new int[]{403,404,200}){
      var decisions=new MappingDecisions((owner,s)->{
        if(status==200)return MappingExchange.answer(owner,grant).put("sequence",0);
        throw CodelistExchange.failure(status,java.util.List.of("7200"),"ING_ACTIVATION_GATEWAY_"+status);
      },clock,journal);
      var failure=assertThrows(RuntimeException.class,()->ExchangeScope.run(true,()->decisions.check(grant,false)));
      var verdict=LotFailure.of(failure);
      assertFalse(verdict.definitive());
      if(status!=200)assertEquals(Duration.ofHours(2),verdict.after());
      assertFalse(journal.<Boolean>control(scope,s->s.has("revoked")));
    }
  }

  @ParameterizedTest @ValueSource(strings={"ONBOARDING","AUTHORIZATION"})
  void parallelVetoWinsOverPeerTimeout(String refusing){
    var both=new CountDownLatch(2);
    var decisions=new MappingDecisions((owner,s)->{
      both.countDown();
      try{assertTrue(both.await(5,TimeUnit.SECONDS));}
      catch(InterruptedException e){throw new AssertionError(e);}
      if(!owner.equals(refusing))throw new LotRuntime.Transient(null);
      return MappingExchange.answer(owner,grant).put("allowed",false);
    },Clock.fixed(start,ZoneOffset.UTC),journal);
    assertThrows(MappingDecisions.CsvDenial.class,()->decisions.check(grant));
  }

  @ParameterizedTest @ValueSource(strings={"ONBOARDING","AUTHORIZATION"})
  void longestWaitOfEitherOwnerIsKept(String limited){
    var decisions=new MappingDecisions((owner,s)->{
      throw owner.equals(limited)?RuntimePorts.GatewayFailure.http("ING_DECISION_",429,java.time.Duration.ofSeconds(180),null)
          :RuntimePorts.GatewayFailure.http("ING_DECISION_",403,null,null);
    },Clock.fixed(start,ZoneOffset.UTC),journal);
    var verdict=LotFailure.of(assertThrows(RuntimeException.class,()->decisions.check(grant)));
    assertEquals(java.time.Duration.ofSeconds(180),verdict.after());
    assertEquals("ONBOARDING".equals(limited)?LotFailure.Reason.SERVICE:LotFailure.Reason.ACCESS,verdict.reason());
  }

  @ParameterizedTest @ValueSource(strings={"ONBOARDING","AUTHORIZATION"})
  void tighterConsentSurvivesFailureOfEitherPeer(String tighter){
    String key=h(grant.required("lot"));
    journal.control(scope,s->s.put("grantHash",h(grant)).withObject("/lotGrants").putObject(key).put("grant",h(grant)));
    String bound=start.plusSeconds(20).toString();
    var decisions=new MappingDecisions((owner,s)->{
      if(!owner.equals(tighter))throw new LotRuntime.Transient(null);
      return MappingExchange.answer(owner,grant).put("effectiveAt",start.plusSeconds(10).toString())
          .put("expiresAt",start.plusSeconds(60).toString()).put("consentExpiresAt",bound);
    },Clock.fixed(start.plusSeconds(11),ZoneOffset.UTC),journal);
    assertThrows(LotRuntime.Transient.class,()->decisions.check(grant,true));
    var restart=new LotJournal(root,65536);
    assertEquals(bound,restart.control(scope,s->s.at("/lotGrants/"+key+"/consentExpiresAt").asText()));
  }

  @ParameterizedTest @ValueSource(strings={"ONBOARDING","AUTHORIZATION"})
  void expiredReplyStillPinsConsentAcrossRestart(String tighter){
    String key=h(grant.required("lot"));
    journal.control(scope,s->s.put("grantHash",h(grant)).withObject("/lotGrants").putObject(key).put("grant",h(grant)));
    String bound=start.plusSeconds(12).toString();
    var clock=Clock.fixed(start.plusSeconds(15),ZoneOffset.UTC);
    var decisions=new MappingDecisions((owner,s)->{
      if(!owner.equals(tighter))throw new LotRuntime.Transient(null);
      return MappingExchange.answer(owner,grant).put("effectiveAt",start.plusSeconds(10).toString())
          .put("expiresAt",bound).put("consentExpiresAt",bound);
    },clock,journal);
    assertThrows(RuntimeException.class,()->decisions.check(grant,true));
    var restart=new LotJournal(root,65536);
    assertEquals(bound,restart.control(scope,s->s.at("/lotGrants/"+key+"/consentExpiresAt").asText()));
    var retry=new MappingDecisions((owner,s)->MappingExchange.answer(owner,grant)
        .put("effectiveAt",start.plusSeconds(15).toString()).put("expiresAt",start.plusSeconds(60).toString())
        .putNull("consentExpiresAt"),clock,restart);
    assertThrows(MappingDecisions.ConsentExpired.class,()->retry.check(grant,true));
  }

  @Test void firstServiceFailureBeatsMalformedSecondReply(){
    var forbidden=new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE);
    var decisions=new MappingDecisions((owner,s)->{
      if(owner.equals("ONBOARDING"))throw forbidden;
      return MappingExchange.answer(owner,grant).put("sequence",0);
    },Clock.fixed(start,ZoneOffset.UTC),journal);
    assertSame(forbidden,assertThrows(RuntimeException.class,()->decisions.check(grant)));
  }

  @Test void secondServiceFailureBeatsDeferredRenewalError(){
    var forbidden=new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE);
    var decisions=new MappingDecisions((owner,s)->{
      if(owner.equals("AUTHORIZATION"))throw forbidden;
      return MappingExchange.answer(owner,grant).put("grantHash","different");
    },Clock.fixed(start.plusSeconds(11),ZoneOffset.UTC),journal);
    assertSame(forbidden,assertThrows(RuntimeException.class,()->decisions.check(grant,true)));
  }

  @Test void oneRoundCannotExportTheSamePositiveTwice(){
    var calls=new AtomicInteger();
    var decisions=new MappingDecisions((owner,s)->{
      calls.incrementAndGet();
      return MappingExchange.answer(owner,grant);
    },Clock.fixed(start,ZoneOffset.UTC),journal);
    try(var producer=decisions.begin(null)){
      decisions.check(grant);
      producer.advance("b");
      producer.advance("c");
    }
    for(String head:new String[]{"b","c"}){
      try(var worker=decisions.begin(head)){
        decisions.check(grant);
        worker.consumed();
      }
    }
    assertEquals(4,calls.get());
  }

  @Test void expiresBetweenInternalStepsAndCannotSurviveAnotherClaim(){
    var calls=new AtomicInteger();
    var time=new AtomicReference<>(start);
    var clock=new Clock(){
      public Instant instant(){return time.get();}
      public ZoneId getZone(){return ZoneOffset.UTC;}
      public Clock withZone(ZoneId zone){return Clock.fixed(instant(),zone);}
    };
    var decisions=new MappingDecisions((owner,s)->{
      calls.incrementAndGet();
      return MappingExchange.answer(owner,grant);
    },clock,journal);
    try(var first=decisions.begin("a")){
      decisions.check(grant);
      first.advance("b");
    }
    try(var next=decisions.begin("b")){
      decisions.check(grant);
      assertEquals(2,calls.get());
      next.advance("c");
    }
    try(var takeover=decisions.begin("other")){
      decisions.check(grant);
      assertEquals(4,calls.get());
      time.set(start.plusSeconds(10));
      assertThrows(IllegalArgumentException.class,()->decisions.check(grant));
      assertEquals(6,calls.get());
    }
  }

  // Within its validity too: a refusal by an owner reaches the next block in a few seconds.
  @Test void aPositiveIsReadAgainAfterAFewSeconds(){
    grant.put("expiresAt",start.plusSeconds(3600).toString());
    var calls=new AtomicInteger();
    var refused=new AtomicBoolean();
    var clock=org.mockito.Mockito.mock(Clock.class);
    var time=new AtomicReference<>(start);
    org.mockito.Mockito.when(clock.instant()).thenAnswer(call->time.get());
    var decisions=new MappingDecisions((owner,s)->{
      calls.incrementAndGet();
      return MappingExchange.answer(owner,grant).put("expiresAt",start.plusSeconds(3600).toString()).put("allowed",!refused.get());
    },clock,journal);
    try(var worker=decisions.begin("a")){
      decisions.check(grant);
      time.set(start.plusMillis(4999));
      decisions.check(grant);
      assertEquals(2,calls.get());
      refused.set(true);
      time.set(start.plusSeconds(5));
      assertThrows(MappingDecisions.CsvDenial.class,()->decisions.check(grant));
      assertEquals(4,calls.get());
    }
  }
}
