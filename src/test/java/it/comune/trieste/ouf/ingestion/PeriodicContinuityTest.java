package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssentTest.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodicContinuityTest {
  private final JsonNode first=data("assent").required("first");
  private final PeriodicPreflight original=PeriodicPreflight.of(data("preflight").required("P"));
  private final JsonNode request=first.required("request"), lot=request.required("lot");
  @TempDir Path dir;

  private MappingAuthority owner(Instant at,MappingDecisions.Reader reader){
    return new MappingAuthority(dir,new LotJournal(dir,2000000),Clock.fixed(at,ZoneOffset.UTC),
        str(original.scope(),"tenant"),"reader-i","reader-u",reader);
  }

  private ObjectNode pair(){
    var pair=obj();
    pair.set("grant",first.required("grant"));
    pair.putObject("command").set("lot",lot);
    return pair;
  }

  private ObjectNode renewed(String producer,Instant now){
    ObjectNode answer=first.required(producer.equals("ONBOARDING")?"O":"A").deepCopy();
    return answer.put("effectiveAt",now.toString()).put("expiresAt",now.plusSeconds(600).toString())
        .putNull("consentExpiresAt");
  }

  @Test void onlyConflictClosesTheGrantRequest() throws Exception {
    var peers=new PeriodicPeers(dir);
    var credentials=new LotCredentials(dir,peers.ingestionFingerprint);
    for(int status:List.of(403,503,409)){
      peers.grantStatus=status;
      var gateway=peers.gateway();
      var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->gateway.grant(request,credentials));
      assertEquals(status,failure.httpStatus());
      var verdict=LotFailure.of(failure);
      assertEquals(status==409,verdict.definitive());
      if(status==503)assertTrue(verdict.after().compareTo(Duration.ofSeconds(1))>=0);
    }
  }

  @Test void withdrawalBetweenPinAndConfirmationSurvivesRestart(){
    var now=original.expiresAt().plusSeconds(90000);
    var live=original.until(now.plusSeconds(3600).toString());
    var calls=new AtomicInteger();
    var a=owner(now,(producer,scope)->{
      calls.incrementAndGet();
      if(producer.equals("AUTHORIZATION"))throw new LotRuntime.Transient(Duration.ofSeconds(60));
      return renewed(producer,now);
    });
    controls(a,first.required("grant"),original.expiresAt());
    assertThrows(LotRuntime.Transient.class,()->a.project(live,request,pair(),"test.fetch"));
    assertEquals(2,calls.get());
    var b=owner(now,(producer,scope)->{throw new AssertionError("withdrawn");});
    var pinned=b.pinned(request).orElseThrow();
    assertEquals(pair(),pinned);
    assertTrue(Files.notExists(dir.resolve(h(lot).substring(7)+".activation")));
    assertTrue(Files.notExists(dir.resolve(h(live.scope()).substring(7)+".json")));
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("sequence",1)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",now.toString());
    for(String key:List.of("tenant","sourceId","bundleRef"))event.set(key,live.scope().required(key));
    b.withdrawals.receive(event,str(event,"eventId"));
    assertEquals(LotFailure.Reason.REVOKED,b.closure(lot,now));
    assertThrows(IllegalArgumentException.class,()->b.confirm(b.overdue(lot).orElseThrow()));
    assertThrows(IllegalArgumentException.class,()->b.project(live,request,pinned,"test.fetch"));
    assertTrue(Files.notExists(dir.resolve(h(lot).substring(7)+".activation")));
  }

  @Test void aWorkerThatLostItsClaimDuringTheDecisionsCannotPublish(){
    var now=original.expiresAt().plusSeconds(3600);
    var live=original.until(now.plusSeconds(3600).toString());
    var calls=new AtomicInteger();
    var a=owner(now,(producer,scope)->{
      calls.incrementAndGet();
      return renewed(producer,now);
    });
    controls(a,first.required("grant"),original.expiresAt());
    assertThrows(LotRuntime.Transient.class,()->a.project(live,request,pair(),"test.fetch",write->{
      if(calls.get()>0)throw new LotRuntime.Transient(null);
      write.run();
    }));
    assertEquals(2,calls.get());
    assertTrue(Files.notExists(dir.resolve(h(lot).substring(7)+".activation")));
    assertTrue(Files.notExists(dir.resolve(h(live.scope()).substring(7)+".json")));
    var b=owner(now,(producer,scope)->renewed(producer,now));
    assertInstanceOf(MappingAuthority.Reissued.class,b.project(live,request,b.pinned(request).orElseThrow(),"test.fetch"));
  }

  @Test void originalGrantRemainsBoundAcrossLaterEventsAndLostDecisions() throws Exception {
    var day=vectors().required("second");
    var now=Instant.parse(str(day.required("request"),"dueAt"));
    var live=PeriodicPreflight.of(day.required("P"));
    var a=owner(now,(producer,scope)->{throw new LotRuntime.Transient(null);});
    controls(a,first.required("grant"),original.expiresAt());
    controls(a,day.at("/pair/grant"),Instant.parse(str(day.required("O"),"expiresAt")));
    assertThrows(LotRuntime.Transient.class,()->a.project(live,request,pair(),"test.fetch"));
    var recovered=owner(now,(producer,scope)->renewed(producer,now));
    ObjectNode changed=pair().deepCopy();
    changed.withObject("/grant/listChanges").put("/field","ref:changed");
    assertThrows(IllegalArgumentException.class,()->recovered.project(live,request,changed,"test.fetch"));
    var wrong=without(request,"commandHash").put("commandHash",h(obj()));
    assertThrows(IllegalArgumentException.class,()->recovered.pinned(wrong));
    var other=pair();
    other.withObject("/command").set("lot",day.at("/request/lot"));
    assertThrows(IllegalArgumentException.class,()->recovered.project(live,request,other,"test.fetch"));
    var issued=recovered.project(live,request,recovered.pinned(request).orElseThrow(),"test.fetch");
    assertInstanceOf(MappingAuthority.Reissued.class,issued);
    assertEquals(h(first.required("grant")),h(issued));
    assertEquals(issued,recovered.run(lot,LotRuntime.READ));
  }

  private static JsonNode vectors() throws Exception {
    try(var input=PeriodicContinuityTest.class.getResourceAsStream("/row-periodic-continuity.json")){
      return parse(Objects.requireNonNull(input).readAllBytes());
    }
  }

  // The initial C8 envelope and local CHECK record are synthetic. Read subsequent V62 messages verbatim.
  @Test void readsBothDaysFromOnboarding() throws Exception {
    var vectors=vectors();
    var prior=first.required("grant");
    var store=new LotJournal(dir,2000000);
    var initial=owner(original.expiresAt(),(o,s)->null);
    controls(initial,prior,original.expiresAt(),str(vectors.at("/second/renewals/0/body"),"version"));
    for(String name:List.of("second","third")){
      var day=vectors.required(name);
      for(String key:List.of("P","ack","request","pair","checks","O","A","renewals"))
        assertEquals(str(vectors.required("pins"),name+"."+key),h(day.required(key)));
      var proof=PeriodicPreflight.parseWire(canonical(day.required("P")));
      assertEquals(proof.hash(),str(day.required("ack"),"preflightHash"));
      var req=day.required("request");
      var now=Instant.parse(str(req,"dueAt"));
      MappingDecisions.Reader reader=(producer,s)->day.required(producer.equals("ONBOARDING")?"O":"A");
      var a=owner(now,reader);
      a.preventive(proof);
      var grant=PeriodicAssent.validate(proof,req,day.required("pair"),"test.fetch",now);
      assertEquals(str(vectors.required("pins"),name+".grant"),h(grant));
      for(String producer:List.of("ONBOARDING","AUTHORIZATION")){
        var history=grant.required("events").required(producer);
        var previous=prior.required("events").required(producer);
        assertEquals(previous.size()+1,history.size());
        for(int i=0;i<previous.size();i++)assertEquals(previous.get(i),history.get(i));
      }
      assertThrows(LotRuntime.Transient.class,()->a.withdrawals.check(proof.scope(),0,grant));
      assertEquals(2,day.required("renewals").size());
      for(var renewal:day.required("renewals")){
        var body=renewal.required("body");
        var key=str(body,"eventId");
        var producer=str(body,"producer");
        assertEquals(renewal.required("receipt"),a.withdrawals.exchange(producer,true,false,body,key));
        assertEquals(renewal.required("recovered"),a.withdrawals.exchange(producer,true,true,renewal.required("lookup"),key));
      }
      a.withdrawals.check(proof.scope(),0,grant);
      new MappingDecisions(reader,Clock.fixed(now,ZoneOffset.UTC),store).check(grant);
      var local=day.at("/checks/0");
      var doc=obj();
      doc.set("scope",proof.scope());
      doc.set("attestations",day.required("checks"));
      for(String field:List.of("configurationHash","configRevision","bundleHash"))doc.set(field,local.required(field));
      store.control(proof.scope(),state->{state.set("attestation",local);return null;});
      assertEquals(proof.expiresAt(),a.verifyPeriodicAttestations(doc,proof));
      ObjectNode rewritten=grant.deepCopy();
      rewritten.withObject("/events/ONBOARDING/0").put("version",1);
      assertThrows(IllegalArgumentException.class,()->a.withdrawals.check(proof.scope(),0,rewritten));
      prior=grant;
    }
  }

  /**
   * Four days written by the services of Onboarding, message by message: a lot of 56 hours whose renewals wait for
   * its end, the certificate of the Gateway changed meanwhile, two more lots and a refusal. A new process every time.
   */
  @Test void readsFourDaysWithALotLongerThanItsGrant() throws Exception {
    JsonNode journey;
    try(var input=PeriodicContinuityTest.class.getResourceAsStream("/row-periodic-journey.json")){
      journey=parse(Objects.requireNonNull(input).readAllBytes());
    }
    var answers=new HashMap<String,JsonNode>();
    PeriodicPreflight proof=null;
    JsonNode req=null,grant=null;
    int lots=0,confirmed=0,decisions=0;
    Instant started=null;
    for(int n=0;n<journey.size();n++){
      var entry=journey.get(n);
      var now=Instant.parse(str(entry,"at"));
      var body=entry.required("body");
      var a=new MappingAuthority(dir,new LotJournal(dir,2000000),Clock.fixed(now,ZoneOffset.UTC),
          str(journey.at("/0/body/scope"),"tenant"),"reader-i","reader-u",(producer,s)->answers.get(producer));
      switch(str(entry,"kind")){
        case "P" -> {
          proof=PeriodicPreflight.parseWire(canonical(body));
          a.preventive(proof);
        }
        case "INGESTION_RUNTIME" -> {
          var reply=a.withdrawals.exchange(str(body,"producer"),true,false,body,str(body,"eventId"));
          assertEquals(h(body),str(reply,"bodyHash"));
          decisions++;
        }
        case "OUTCOME" -> {
          assertEquals(req.required("lot"),body.required("lot"));
          if(lots==1){
            assertTrue(Duration.between(started,now).toHours()>=56);
            assertTrue(now.isAfter(Instant.parse(str(grant,"expiresAt"))));
            assertNotEquals(str(grant,"gatewayCertificateSha256"),proof.certificate());
            assertTrue(confirmed>0);
          }
          finish(body);
        }
        case "REQUEST" -> req=body;
        case "PAIR" -> {
          started=now;
          for(int k:List.of(n+1,n+2))answers.put(str(journey.get(k),"kind"),journey.get(k).required("body"));
          grant=a.project(proof,req,body,"test.fetch");
          assertEquals(h(body.required("grant")),h(grant));
          assertEquals(grant,a.run(req.required("lot"),LotRuntime.READ));
          lots++;
        }
        case "ONBOARDING","AUTHORIZATION" -> {
          answers.put(str(entry,"kind"),body);
          var overdue=a.overdue(req.required("lot"));
          if("AUTHORIZATION".equals(str(entry,"kind")) && overdue.isPresent()){
            a.confirm(overdue.get());
            assertEquals(h(grant),h(a.run(req.required("lot"),LotRuntime.READ)));
            confirmed++;
          }
        }
        case "REFUSED" -> {
          answers.put("ONBOARDING",body.deepCopy());
          answers.put("AUTHORIZATION",body);
          var lot=req.required("lot");
          var last=grant;
          assertThrows(IllegalArgumentException.class,()->a.confirm(last));
          assertEquals(LotFailure.Reason.REVOKED,a.closure(lot,now));
        }
        default -> assertEquals("UDP",str(entry,"kind"));
      }
    }
    assertEquals(3,lots);
    assertTrue(confirmed>=4);
    assertTrue(decisions>=6);
  }

  // An empty lot, as the runtime leaves it when its checkpoint is confirmed.
  private void finish(JsonNode outcome){
    var lot=outcome.required("lot");
    new LotJournal(dir,2000000).update(LotJournal.partition(lot),state->{
      state.set("lot",lot.deepCopy());
      state.put("finished",true).put("closed",true).put("periodic",true).put("prefix",0).put("after",0).put("basePage",0);
      for(String empty:List.of("rows","handoffs"))state.putArray(empty);
      state.putArray("pages").addObject().put("prepared",true);
      state.putObject("checkpoint").put("page",1);
      state.set("outcome",outcome.deepCopy());
      for(String job:List.of("udp","onboarding"))state.withObject("/jobs/"+job).put("receipt","receipt:"+job);
      state.withObject("/jobs/checkpoint").put("receipt",LotRuntime.checkpointProof(state));
      return null;
    });
  }
}
