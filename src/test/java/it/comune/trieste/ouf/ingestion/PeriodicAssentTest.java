package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PeriodicAssentTest {
  @Test void udpMayOnlyShortenAttestation(){
    ObjectNode grant=first.required("grant").deepCopy();
    String shorter=NOW.plusSeconds(1).toString();
    grant.put("expiresAt",shorter).put("attestationExpiresAt",shorter);
    // Either CHECK may end before the reservation.
    var received=pair(request);
    received.set("grant",grant);
    check(grant.equals(PeriodicAssent.validate(p,request,received,"test.fetch",NOW)));
    for(boolean exchange:List.of(false,true))ExchangeScope.run(exchange,()->{
      grant.put("attestationExpiresAt",shorter);
      PeriodicAssent.bind(p,request,grant,NOW);
      grant.put("attestationExpiresAt",p.expiresAt().plusSeconds(1).toString());
      rejects(()->PeriodicAssent.bind(p,request,grant,NOW));
      grant.put("attestationExpiresAt",NOW.toString());
      rejects(()->PeriodicAssent.bind(p,request,grant,NOW));
      return null;
    });
  }
  private static final Instant NOW=Instant.parse("2026-01-15T09:03:00Z");
  private static final Clock CLOCK=Clock.fixed(NOW,ZoneOffset.UTC);
  static JsonNode data(String name){
    try(var in=PeriodicAssentTest.class.getResourceAsStream("/periodic-"+name+"-c8.json")){
      return parse(Objects.requireNonNull(in).readAllBytes());
    }catch(Exception e){throw new AssertionError(e);}
  }
  private final JsonNode fixture=data("assent"),pins=fixture.required("pins");
  private final PeriodicPreflight p=PeriodicPreflight.of(data("preflight").required("P"));
  private final JsonNode first=fixture.required("first"),request=first.required("request"),lot=request.required("lot");
  private ObjectNode pair(JsonNode req){
    ObjectNode grant=first.required("grant").deepCopy();
    req.properties().forEach(e->grant.set(e.getKey(),e.getValue().deepCopy()));
    var result=obj();
    result.set("grant",grant);
    result.putObject("command").set("lot",req.required("lot"));
    return result;
  }

  @Test void threeSlotsAndBothDecisionsMatchPins(){
    int index=0;
    for(String name:List.of("first","second","third")){
      var req=data("slot").required("slots").required(index++).required("request");
      var grant=PeriodicAssent.validate(p,req,pair(req),"test.fetch",NOW);
      check(h(grant).equals(str(pins,name+".grant")));
      for(String owner:List.of("O","A")){
        ObjectNode reply=first.required(owner).deepCopy();
        check(h(reply.put("grantHash",h(grant))).equals(str(pins,name+"."+owner)));
      }
      String outcome=h(JSON.getNodeFactory().textNode("outcome-"+index));
      var head=PeriodicAssent.result(req.required("lot"),outcome);
      check(h(head).equals(str(pins,name+".result")));
    }
    check(h(fixture.required("deny")).equals(str(pins,"deny")));
  }

  @Test void switchOffAndMissingFetchBindingCannotConsume(@TempDir Path dir){
    var installation=new MappingInstallation(null,null,dir.toString(),2000000,dir.toString(),dir.toString(),
        digest(new byte[]{1}),"",str(p.scope(),"tenant"),"reader-i","reader-u",
        "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    check(!installation.periodicEnabled() && installation.periodicSources().isEmpty());
    var profile=new PeriodicProfile(str(p.scope(),"tenant"),obj().set(str(p.scope(),"sourceId"),
        obj().put("typeCode",str(p.scope(),"typeCode")).put("collection","synthetic")
            .put("bindingRef","gateway://sources/synthetic")).toString());
    installation.configurePeriodic(profile,null,null,null,"",true,true,true);
    check(!installation.periodicEnabled() && installation.periodicSources().isEmpty());
    rejects(()->installation.authorize(lot,READ));
  }

  @Test void closedPairRejectsPartialMutatedUninstalledAndIncompleteProfile(){
    for(String key:List.of("udpInstalled","receiptId","base","attestationRefs","events","sourceCapability")){
      var partial=pair(request);
      partial.withObject("/grant").remove(key);
      rejects(()->PeriodicAssent.validate(p,request,partial,"test.fetch",NOW));
    }
    var changed=pair(request);
    var g=changed.withObject("/grant");
    g.put("udpInstalled",false);
    rejects(()->PeriodicAssent.validate(p,request,changed,"test.fetch",NOW));
    g.put("udpInstalled",true).put("dueAt",NOW.toString());
    rejects(()->PeriodicAssent.validate(p,request,changed,"test.fetch",NOW));
    g.set("dueAt",request.required("dueAt"));
    g.withArray("capabilities").remove(2);
    rejects(()->PeriodicAssent.validate(p,request,changed,"test.fetch",NOW));
    rejects(()->PeriodicAssent.validate(p,request,pair(request),"",NOW));
    rejects(()->PeriodicAssent.validate(p,request,pair(request),"test.fetch",p.expiresAt()));
    check(!PeriodicProfile.empty().assigned(p.scope()));
  }

  private MappingAuthority owner(Path dir,MappingDecisions.Reader reader){
    return new MappingAuthority(dir,new LotJournal(dir,2000000),CLOCK,str(p.scope(),"tenant"),"reader-i","reader-u",reader);
  }
  private JsonNode yes(String producer,JsonNode scope){
    check(scope.equals(p.scope()));
    return first.required("ONBOARDING".equals(producer)?"O":"A").deepCopy();
  }
  private void controls(MappingAuthority owner){
    controls(owner,first.required("grant"),p.expiresAt());
  }
  static void controls(MappingAuthority owner,JsonNode grant,Instant fresh){
    controls(owner,grant,fresh,"20000000-0000-4000-8000-000000000001");
  }
  static void controls(MappingAuthority owner,JsonNode grant,Instant fresh,String version){
    for(String producer:List.of("ONBOARDING","AUTHORIZATION")){
      var stream=grant.at("/events/"+producer);
      var projected=stream.required(stream.size()-1);
      String ref=str(grant.required("scope"),"bundleRef");
      boolean publish="ONBOARDING".equals(producer);
      var wire=without(projected,"revoked").put("producer",producer).put("bundleRef",ref)
          .put("operation",publish?"PUBLISH":"MAPPING_READ")
          .put("scope",publish?"PUBLISH:"+ref:arr().add("MAPPING_READ").add(ref).add("INGESTION_RUNTIME").toString())
          .put("authorityVersion",projected.path("version").asInt()).put("allowed",true)
          .put("version",version).put("configRevision",1)
          .put("decisionRef","test:approval").put("withdrawalHead",0).put("freshUntil",fresh.toString());
      owner.withdrawals.exchange(producer,true,false,wire,str(wire,"eventId"));
    }
  }

  @Test void shorterGrantBoundByBothStreamsAndOriginalPreflight(@TempDir Path dir){
    var pair=pair(request);
    var until=NOW.plusSeconds(600);
    var grant=pair.withObject("/grant").put("expiresAt",until.toString());
    var authority=owner(dir,(producer,scope)->((ObjectNode)yes(producer,scope))
        .put("expiresAt",until.toString()).put("grantHash",h(grant)));
    controls(authority,grant,until);
    check(grant.equals(authority.project(p,request,pair,"test.fetch")));
    check(grant.equals(authority.run(lot,READ)));
    rejects(()->PeriodicAssent.validate(p,request,pair,"test.fetch",until));
    grant.put("expiresAt",p.expiresAt().plusSeconds(1).toString());
    rejects(()->PeriodicAssent.validate(p,request,pair,"test.fetch",NOW));
    grant.put("expiresAt",until.plusSeconds(1).toString());
    rejects(()->authority.withdrawals.check(p.scope(),0,grant));
  }

  private static void waits(Runnable action){
    try{action.run();throw new AssertionError("Expected a wait");}
    catch(RuntimeException failure){check(!LotFailure.of(failure).definitive());}
  }
  /** After the proof has expired the lot writes nothing, stays open and still hears the veto of its owners. */
  @Test void expiredProofWaitsAndOnlyAVetoClosesThePeriodicLot(@TempDir Path dir){
    var now=new java.util.concurrent.atomic.AtomicReference<>(NOW);
    var clock=new Clock(){
      public ZoneId getZone(){return ZoneOffset.UTC;}
      public Clock withZone(ZoneId zone){return this;}
      public Instant instant(){return now.get();}
    };
    var denied=new java.util.concurrent.atomic.AtomicBoolean();
    var journal=new LotJournal(dir,2000000);
    var authority=new MappingAuthority(dir,journal,clock,str(p.scope(),"tenant"),"reader-i","reader-u",(producer,scope)->
        denied.get() && "AUTHORIZATION".equals(producer)
            ?((ObjectNode)fixture.required("deny").deepCopy()).put("grantHash",str(pins,"first.grant")):yes(producer,scope));
    controls(authority);
    var grant=authority.project(p,request,pair(request),"test.fetch");
    journal.control(p.scope(),state->{
      var installed=state.putObject("installed");
      for(String field:List.of("publicationId","attestationRefs","candidateHash","expiresAt"))
        installed.set(field,grant.required(field));
      return null;
    });
    authority.installed(lot,grant);
    int[] writes={0};
    authority.commit(grant,()->writes[0]++);
    now.set(NOW.plusSeconds(25*3600));
    waits(()->authority.run(lot,READ));
    waits(()->authority.installed(lot,grant));
    waits(()->authority.commit(grant,()->writes[0]++));
    waits(()->PeriodicAssent.bind(p,request,grant,now.get()));
    waits(()->PeriodicAssent.validate(p,request,pair(request),"test.fetch",now.get()));
    check(writes[0]==1 && !authority.revoked(p.scope()) && authority.closure(lot,now.get())==null);
    denied.set(true);
    try{authority.run(lot,READ);throw new AssertionError("Expected a veto");}
    catch(RuntimeException veto){check(LotFailure.of(veto).definitive());}
    check(authority.closure(lot,now.get())==LotFailure.Reason.REVOKED);
    denied.set(false);
    now.set(NOW);
    rejects(()->authority.run(lot,READ));
    rejects(()->authority.commit(grant,()->writes[0]++));
    check(writes[0]==1);
  }

  @Test void crashBeforeDbRecoversSameProjectionAndRefusesChangedHash(@TempDir Path dir)throws Exception{
    var a=owner(dir,this::yes);
    controls(a);
    var grant=a.project(p,request,pair(request),"test.fetch");
    var file=dir.resolve(h(p.scope()).substring(7)+".json");
    var activation=dir.resolve(h(lot).substring(7)+".activation");
    check(Arrays.equals(canonical(grant),Files.readAllBytes(file)));
    Files.move(activation,dir.resolve("interrupted"));
    var restarted=owner(dir,this::yes);
    check(grant.equals(restarted.project(p,request,restarted.pinned(request).orElseThrow(),"test.fetch")));
    check(h(restarted.command(activation)).equals(str(request,"commandHash")));
    check(grant.equals(owner(dir,this::yes).project(p,request,pair(request),"test.fetch")));
    rejects(()->restarted.installed(lot,grant));
    var other=pair(request);
    other.withObject("/grant/listChanges").put("/field","ref:changed");
    var changed=owner(dir,(producer,scope)->((ObjectNode)yes(producer,scope)).put("grantHash",h(other.required("grant"))));
    rejects(()->changed.project(p,request,other,"test.fetch"));
    check(grant.equals(restarted.run(lot,READ)));
    var next=data("slot").at("/slots/1/request");
    rejects(()->restarted.project(p,next,pair(next),"test.fetch"));
    check(Arrays.equals(canonical(grant),Files.readAllBytes(file)));
  }

  @Test void successorNeedsFinishedJournalAndCannotRegress(@TempDir Path dir){
    var a=owner(dir,this::yes);
    controls(a);
    a.project(p,request,pair(request),"test.fetch");
    var store=new LotJournal(dir,2000000);
    var outcome=obj().put("status","COMPLETE").put("handoffCount",0).put("handoffsHash",h(arr()));
    outcome.set("lot",lot);
    outcome.put("outcomeHash",h(outcome));
    var second=data("slot").at("/slots/1/request");
    var prior=new PeriodicSlot.Checkpoint(PeriodicAssent.id(request,"scopeId"),1,1,
        PeriodicAssent.id(lot,"lotId"),PeriodicAssent.id(lot,"ingestionRunId"),str(outcome,"outcomeHash"));
    var next=PeriodicSlot.request(p,PeriodicAssent.id(request,"publicationId"),PeriodicAssent.id(request,"receiptId"),
        Instant.parse(str(second,"dueAt")),2,prior,prior.base(p.scope()),PeriodicAssent.id(second.required("lot"),"lotId"),
        PeriodicAssent.id(second.required("lot"),"ingestionRunId"));
    var nextPair=pair(next);
    var b=owner(dir,(producer,scope)->((ObjectNode)yes(producer,scope)).put("grantHash",h(nextPair.required("grant"))));
    String key=LotJournal.partition(lot);
    store.update(key,s->{
      s.set("lot",lot);
      s.set("outcome",outcome);
      s.put("closed",true).put("periodic",true).put("prefix",0).put("after",0).put("basePage",0);
      s.putArray("rows");
      s.putArray("handoffs");
      s.putArray("pages").addObject().put("prepared",true);
      s.putObject("checkpoint").put("page",1);
      for(String target:List.of("onboarding","udp"))s.withObject("/jobs/"+target).put("receipt",target);
      s.withObject("/jobs/checkpoint").put("receipt",LotRuntime.checkpointProof(s));
      return null;
    });
    rejects(()->b.project(p,next,nextPair,"test.fetch"));
    store.update(key,s->s.put("finished",true));
    check(b.project(p,next,nextPair,"test.fetch").equals(nextPair.required("grant")));
    rejects(()->a.project(p,request,pair(request),"test.fetch"));
    rejects(()->a.pinned(request));
    check(h(b.run(next.required("lot"),READ)).equals(h(nextPair.required("grant"))));
  }

  @Test void gatewayTimeoutPreservesBothKeysAndHasNoImplicitRetry(@TempDir Path dir)throws Exception{
    for(String scope:List.of("ouf.onboarding.lot-grant.request","ouf.source.api.run-receipt.report"))
      Files.writeString(dir.resolve(scope),"synthetic");
    var calls=new ArrayList<java.net.http.HttpRequest>();
    var gateway=new PublicationGatewayClient(JSON,"https://gateway.invalid",dir.toString(),str(p.scope(),"tenant"),
        (http,handler)->{
          calls.add(http);
          return java.util.concurrent.CompletableFuture.failedFuture(new java.net.http.HttpTimeoutException("synthetic"));
        });
    var credentials=new LotCredentials(dir,digest(new byte[]{1}));
    for(int n=0;n<2;n++){
      rejects(()->gateway.grant(request,credentials));
      rejects(()->gateway.receipt(str(p.scope(),"sourceId"),fixture.required("receipt"),credentials));
    }
    check(calls.size()==4);
    for(int i=0;i<4;i++){
      var http=calls.get(i);
      check(http.method().equals("POST") && http.uri().getRawQuery()==null);
      check(http.uri().getPath().endsWith(i%2==0?"/lot-grants":"/run-receipts/"+str(p.scope(),"sourceId")));
      check(http.headers().firstValue("Idempotency-Key").orElseThrow().equals(h(i%2==0?request:fixture.required("receipt"))));
    }
  }

  @Test void splitOwnersMissingInboxAndInFlightVetoDenyEvenAfterRestart(@TempDir Path dir){
    var good=owner(dir,this::yes);
    rejects(()->good.project(p,request,pair(request),"test.fetch"));
    controls(good);
    var split=owner(dir,(producer,scope)->{
      var answer=(ObjectNode)yes(producer,scope);
      if("AUTHORIZATION".equals(producer))answer.put("grantHash",str(pins,"second.grant"));
      return answer;
    });
    rejects(()->split.project(p,request,pair(request),"test.fetch"));
    var denied=owner(dir,(producer,scope)->"ONBOARDING".equals(producer)?yes(producer,scope):
        ((ObjectNode)fixture.required("deny").deepCopy()).put("grantHash",str(pins,"first.grant")));
    var late=owner(dir,(producer,scope)->{
      if("AUTHORIZATION".equals(producer))rejects(()->denied.project(p,request,pair(request),"test.fetch"));
      return yes(producer,scope);
    });
    rejects(()->late.project(p,request,pair(request),"test.fetch"));
    rejects(()->owner(dir,this::yes).project(p,request,pair(request),"test.fetch"));
    check(Files.notExists(dir.resolve(h(lot).substring(7)+".activation")));
  }

  @Test void promotedResultMustMatchRunSequenceAndOutcome(){
    var head=first.required("result");
    var outcome=obj().put("status","COMPLETE").put("outcomeHash",str(head,"outcomeHash"));
    outcome.set("lot",lot);
    var grant=first.required("grant");
    PeriodicAssent.promoted(grant,outcome,head);
    rejects(()->PeriodicAssent.promoted(grant,outcome,request.required("base")));
    for(String key:List.of("lotId","ingestionRunId","partitionKey","sequenceNo","outcomeHash","visibleHash"))
      rejects(()->PeriodicAssent.promoted(grant,outcome,((ObjectNode)head.deepCopy()).put(key,"other")));
    rejects(()->PeriodicAssent.promoted(grant,outcome,outcome.put("status","BLOCKED")));
  }

  @Test void firstReceiptHasStableIdentityAfterLostAck(){
    var expected=fixture.required("receipt");
    var effects=new HashMap<String,JsonNode>();
    for(int i=0;i<2;i++){
      var receipt=PeriodicAssent.receipt(request,str(expected,"confirmedCheckpointRef"));
      check(receipt.equals(expected) && h(receipt).equals(str(pins,"receipt")));
      if(effects.putIfAbsent(h(receipt),receipt)==null)continue;
      var ack=obj().put("positionConfirmed",true).put("runId",str(receipt,"runId"))
          .put("publicationId",str(receipt,"publicationId"));
      PeriodicAssent.acknowledged(receipt,ack);
      rejects(()->PeriodicAssent.acknowledged(receipt,ack.put("runId",str(request,"publicationId"))));
    }
    check(effects.size()==1);
    rejects(()->PeriodicAssent.receipt(data("slot").at("/slots/1/request"),str(expected,"confirmedCheckpointRef")));
  }

  @Test void workerRecoversFilesActivationAndCheckpointAcrossRestart(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.crashAfterFiles=true;
    try{f.poll(true);throw new AssertionError();}
    catch(PeriodicWorkerFixture.Crash expected){
      check(Files.exists(dir.resolve(h(lot).substring(7)+".activation")) && f.journal().isEmpty());
    }
    f.elapse("periodic-start");
    f.loseStart=true;
    f.poll(true);
    check("RUNNING".equals(str(f.db(),"state")) && !f.store.control(f.control("periodic-start"),s->s.has("stop")));
    f.elapse("periodic-start");
    f.loseCheckpoint=true;
    f.throughCheckpoint();
    check(!f.journal().has("finished") && !f.journal().at("/jobs/checkpoint").has("stop"));
    f.retryJob("checkpoint");
    f.unreadable=true;
    f.poll(true);
    check(f.journal().at("/jobs/checkpoint/reconciling").asBoolean()
        && f.journal().at("/jobs/checkpoint/attempts").asInt()==2 && f.receipts==0);
    f.unreadable=false;
    f.retryJob("checkpoint");
    f.poll(true);
    check(f.journal().path("finished").booleanValue() && !f.db().has("reconciled"));
    f.poll(true);
    check(f.db().has("reconciled") && f.receipts==1 && f.db().path("starts").asInt()==1
        && f.db().path("commits").asInt()==1 && f.run.equals(PeriodicAssent.id(f.journal().required("lot"),"ingestionRunId")));
  }

  @Test void workerTimeCannotExpireAnotherReplicasDatabaseLease(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.poll(true);
    check(f.journal().at("/jobs/verify").has("receipt"));
    var cursors=f.new Cursors();
    cursors.previousLeaseLive=true;
    var successor=f.worker(true,f.new Runs(),cursors);
    for(int pass=0;pass<90;pass++){
      successor.poll();
      f.elapsed+=60;
    }
    var read=f.journal().at("/jobs/read");
    check("PENDING".equals(str(read,"reason")) && read.has("due") && !read.has("stop") && !read.has("token"));
    check(f.reads==0 && !f.journal().has("finished") && !f.db().has("checkpoint"));
    cursors.previousLeaseLive=false;
    f.retryJob("read");
    successor.poll();
    // The first step persists the page. Classification is a separate step.
    check(f.reads==1 && f.journal().has("incoming"));
    f.throughCheckpoint();
    check(f.db().path("commits").asInt()==1);
  }

  private static PeriodicWorkerFixture lateCheckpoint(Path dir,boolean lost,long seconds)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.checkpointLatency=seconds;
    f.loseCheckpoint=lost;
    f.throughCheckpoint();
    check("SUCCEEDED".equals(str(f.db(),"state")) && !f.journal().has("finished"));
    return f;
  }

  @Test void lostCheckpointAfterTokenExpiryReconcilesUnderFreshClaim(@TempDir Path dir)throws Exception{
    var f=lateCheckpoint(dir,true,91);
    var job=f.journal().at("/jobs/checkpoint");
    check(!job.has("stop") && !job.has("token") && !job.has("receipt") && job.path("reconciling").asBoolean());
    check(job.path("attempts").asInt()==1 && job.path("due").asLong()-job.path("start").asLong()>=96);
    f.databaseDown=true;
    int calls=f.selections+f.slotReads;
    f.poll(false);
    check(calls==f.selections+f.slotReads && job.equals(f.journal().at("/jobs/checkpoint")));
    f.retryJob("checkpoint");
    f.poll(false);
    check(f.journal().at("/jobs/checkpoint/attempts").asInt()==2 && calls+1==f.selections+f.slotReads);
    f.databaseDown=false;
    f.retryJob("checkpoint");
    f.poll(false);
    check(f.journal().at("/jobs/checkpoint/attempts").asInt()==3 && f.journal().path("finished").asBoolean()
        && str(f.db(),"proof").equals(f.journal().at("/jobs/checkpoint/receipt").asText())
        && f.db().path("commits").asInt()==1 && f.reads==1 && f.receipts==0);
  }

  @Test void lateSuccessCannotPublishAndAFullDayNeverStops(@TempDir Path dir)throws Exception{
    var f=lateCheckpoint(Files.createDirectory(dir.resolve("late")),false,91);
    var job=f.journal().at("/jobs/checkpoint");
    check(!job.has("receipt") && !job.has("stop") && job.path("reconciling").asBoolean());
    f.retryJob("checkpoint");
    f.poll(true);
    check(f.journal().path("finished").asBoolean() && f.db().path("commits").asInt()==1);
    var spent=lateCheckpoint(Files.createDirectory(dir.resolve("spent")),true,RetryPolicy.SECONDS);
    check(!spent.journal().at("/jobs/checkpoint").has("stop"));
    spent.databaseDown=false;
    spent.retryJob("checkpoint");
    spent.poll(true);
    check(spent.journal().path("finished").asBoolean() && spent.db().path("commits").asInt()==1);
  }

  @Test void activationOutageChargesEachRereadOnlyWhenDueAcrossRestarts(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.loseStart=true;
    f.poll(true);
    var key=f.control("periodic-start");
    check(f.store.control(key,s->s.path("reconciling").asBoolean()) && f.journal().isEmpty());
    f.databaseDown=true;
    for(int i=1;i<=13;i++){
      var before=f.store.control(key,ObjectNode::deepCopy);
      int calls=f.selections+f.slotReads;
      f.poll(true);
      check(calls==f.selections+f.slotReads && before.equals(f.store.control(key,ObjectNode::deepCopy)));
      f.elapse("periodic-start");
      f.poll(true);
      var paused=f.store.control(key,ObjectNode::deepCopy);
      check(calls+1==f.selections+f.slotReads && paused.path("attempts").asInt()==i+1
          && paused.path("reconciling").asBoolean() && !paused.has("stop") && !paused.has("done"));
    }
    var outage=f.store.control(key,ObjectNode::deepCopy);
    check(outage.path("due").asLong()-outage.path("start").asLong()>=7200);
    // PostgreSQL returns before ActivationLoop can refresh the last successful discovery.
    f.databaseDown=false;
    f.staleDiscovery=true;
    f.elapse("periodic-start");
    int calls=f.slotReads;
    f.poll(true);
    var waiting=f.store.control(key,ObjectNode::deepCopy);
    check(waiting.path("attempts").asInt()==15 && waiting.path("start").equals(outage.path("start"))
        && waiting.path("due").asLong()>=outage.path("due").asLong()+720
        && waiting.path("reconciling").asBoolean() && !waiting.has("stop") && !waiting.has("done"));
    check(f.slotReads==calls+1 && f.selections==1 && f.journal().isEmpty() && f.reads==0
        && f.grants==1 && f.db().path("starts").asInt()==1);
    f.staleDiscovery=false;
    f.poll(true);
    check(f.slotReads==calls+1 && waiting.equals(f.store.control(key,ObjectNode::deepCopy)));
    f.elapse("periodic-start");
    f.poll(true);
    check(f.store.control(key,s->h(f.request).equals(s.path("done").asText()) && s.path("attempts").asInt()==16)
        && f.journal().path("lot").equals(f.lot) && f.selections==1
        && f.db().path("starts").asInt()==1 && f.grants==1 && f.journal().at("/jobs/verify").has("receipt"));
  }

  @Test void spentActivationIsReconciledWithoutASecondRun(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.loseStart=true;
    f.poll(true);
    var key=f.control("periodic-start");
    f.store.control(key,s->s.put("attempts",RetryPolicy.ATTEMPTS).put("due",0));
    f.poll(true);
    f.poll(true);
    check(f.store.control(key,s->h(f.request).equals(s.path("done").asText()) && !s.has("stop"))
        && f.journal().path("lot").equals(f.lot) && f.db().path("starts").asInt()==1 && f.grants==1);
  }

  @Test void activationRecoveryHonorsVetoDuringPause(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.loseStart=true;
    f.poll(true);
    f.veto=true;
    f.elapse("periodic-start");
    f.poll(true);
    check(f.store.control(f.control("periodic-start"),s->"INTERVENTION_REQUIRED".equals(s.path("stop").asText()))
        && f.journal().isEmpty() && f.reads==0 && f.db().path("starts").asInt()==1);
  }

  @Test void lateActivationNeedsFreshClaimBeforePublishingLot(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.startLatency=91;
    f.poll(true);
    var key=f.control("periodic-start");
    check(f.journal().isEmpty() && f.db().path("starts").asInt()==1
        && f.store.control(key,s->!s.has("stop") && !s.has("done") && s.path("reconciling").asBoolean()));
    f.elapse("periodic-start");
    f.poll(true);
    check(f.journal().at("/jobs/verify").has("receipt") && f.grants==1 && f.db().path("starts").asInt()==1);
  }

  @Test void rolledBackCheckpointNeedsEnabledWriteAfterReconciliation(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.rollbackCheckpoint=true;
    for(int i=0;i<10 && !f.journal().at("/jobs/checkpoint/reconciling").asBoolean();i++)f.poll(true);
    check(f.journal().at("/jobs/checkpoint/reconciling").asBoolean() && !f.db().has("checkpoint"));
    f.retryJob("checkpoint");
    f.poll(false);
    var job=f.journal().at("/jobs/checkpoint");
    check(!job.has("receipt") && !job.has("reconciling") && job.path("attempts").asInt()==2);
    f.poll(false);
    check(job.equals(f.journal().at("/jobs/checkpoint")) && !f.db().has("checkpoint"));
    f.poll(true);
    check(f.journal().path("finished").asBoolean() && f.db().path("commits").asInt()==1
        && f.journal().at("/jobs/checkpoint/attempts").asInt()==3 && f.reads==1);
  }

  @Test void lostClosingCommitUsesDurableAckWithoutAnotherReceipt(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.throughCheckpoint();
    f.loseClose=true;
    f.poll(false);
    var key=f.control("periodic-close");
    check(f.db().has("reconciled") && f.store.control(key,s->s.path("reconciling").asBoolean()));
    f.elapse("periodic-close");
    f.poll(false);
    check(f.receipts==1 && f.store.control(key,s->h(f.request).equals(s.path("done").asText())));
    int calls=f.selections;
    f.poll(false);
    check(f.selections==calls+1 && f.grants==1 && f.reads==1);
  }

  @Test void spentCheckpointIsReconciledWithoutASecondCommit(@TempDir Path dir)throws Exception{
    check(!DatabaseFailure.transientDatabase(new IllegalStateException(new java.sql.SQLException("synthetic","23505"))));
    check(!DatabaseFailure.transientDatabase(new IllegalStateException()));
    var f=new PeriodicWorkerFixture(dir);
    f.loseCheckpoint=true;
    f.throughCheckpoint();
    var before=f.journal().at("/jobs/checkpoint");
    check(before.path("reconciling").asBoolean() && before.path("attempts").asInt()==1);
    f.store.update(f.key,s->s.withObject("/jobs/checkpoint").put("attempts",RetryPolicy.ATTEMPTS).put("due",0));
    f.poll(false);
    f.poll(true);
    check(!f.journal().at("/jobs/checkpoint").has("stop")
        && f.journal().path("finished").asBoolean() && f.db().path("commits").asInt()==1);
  }

  @Test void checkpointReplyLostRequiresExactRecovery(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.loseCheckpoint=true;
    f.throughCheckpoint();
    check(!f.journal().at("/jobs/checkpoint").has("stop"));
    f.store.control(f.dbKey,s->s.put("proof",h(arr())));
    f.retryJob("checkpoint");
    f.poll(true);
    check(f.journal().at("/jobs/checkpoint").has("stop") && !f.journal().has("finished") && f.receipts==0);
  }

  @Test void discoveryPauseAndRecoveryDuringRun(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.poll(true);
    f.offline=true;
    f.poll(true);
    var paused=f.journal().at("/jobs/read");
    check(!paused.has("stop") && paused.path("due").asLong()-paused.path("start").asLong()>=7200);
    f.offline=false;
    f.poll(true);
    check(f.reads==0 && paused.equals(f.journal().at("/jobs/read")));
    f.retryJob("read");
    f.poll(true);
    check(f.reads==1 && f.journal().at("/jobs/read/attempts").asInt()==2);
  }

  @Test void discoveryCannotOverrideDenialOrMissingEvidence(){
    for(Boolean fresh:Arrays.asList(true,false,null)){
      try{PeriodicRunRepository.requireReady(false,fresh,null);throw new AssertionError();}
      catch(IllegalArgumentException expected){}
    }
    try{PeriodicRunRepository.requireReady(true,null,null);throw new AssertionError();}
    catch(IllegalArgumentException expected){}
  }

  @Test void commonDriftWaitsOnlyForTheCorrelatedRun(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.drift=true;
    for(int i=0;i<6;i++)f.poll(true);
    var current=f.journal();
    check(!current.has("outcome") && LotRows.count(current).interrupted()==1);
    check("ALL_ROWS_INCOMPATIBLE_DRIFT".equals(current.at("/jobs/read/detail").textValue()));
    var row=new HashMap<String,Object>();
    row.put("run_state","RUNNING");
    row.put("job_ref",UUID.randomUUID());
    OperationalAwarenessService.applyJournal(row,lot,current);
    check(!row.containsKey("periodic_block_code"));
    row.put("job_ref",f.run);
    OperationalAwarenessService.applyJournal(row,lot,current);
    for(boolean delta:List.of(false,true)){
      var decision=OperationalAwarenessService.periodicDecision(row,delta);
      check("POLL".equals(decision.get("nextAction")) && decision.containsKey("retryAt")
          && "ING_PERIODIC_READ_ALL_ROWS_INCOMPATIBLE_DRIFT".equals(decision.get("error_code"))
          && !decision.containsKey("confirmedCheckpointRef") && Boolean.FALSE.equals(decision.get("definitive")));
    }
  }

  @Test void shutdownReconcilesCommittedCheckpointButHonorsVeto(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.loseCheckpoint=true;
    f.throughCheckpoint();
    check(f.journal().at("/jobs/checkpoint/reconciling").asBoolean());
    f.retryJob("checkpoint");
    f.poll(false);
    check(f.journal().path("finished").asBoolean() && f.receipts==0);
    f.veto=true;
    f.poll(false);
    check(!f.db().has("reconciled") && f.receipts==0 && f.reads==1 && f.grants==1);
    check(f.store.control(f.control("periodic-close"),s->s.has("stop")));
  }

  @Test void shutdownAfterReceiptBeforeAck(@TempDir Path dir)throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.poll(false);
    check(f.grants==0 && f.journal().isEmpty());
    f.throughCheckpoint();
    f.loseAck=true;
    f.poll(true);
    check(f.db().has("accepted") && !f.db().has("reconciled"));
    f.elapse("periodic-close");
    f.poll(false);
    check(f.db().has("reconciled") && f.receipts==2 && f.reads==1 && f.grants==1);
  }

  @Test void statusBeforeRunAndNoInheritedPosition(){
    var row=new HashMap<String,Object>();
    row.put("publication_id",str(request,"publicationId"));
    row.put("publication_ref",str(p.scope(),"bundleRef"));
    row.put("source_ref",str(p.scope(),"sourceId"));
    var waiting=OperationalAwarenessService.periodicDecision(row,false);
    check(!waiting.containsKey("runId") && "SOURCE_API_TIME_ZERO_RUNNING".equals(waiting.get("reasonCode")));
    row.put("job_ref",str(lot,"ingestionRunId"));
    row.put("scope_id",str(request,"scopeId"));
    row.put("page","2");
    row.put("run_state","SUCCEEDED");
    row.put("confirmed",true);
    check(Boolean.TRUE.equals(OperationalAwarenessService.periodicDecision(row,false).get("positionConfirmed")));
    row.put("confirmed",false);
    row.put("sequence_no",2L);
    var pending=OperationalAwarenessService.periodicDecision(row,true);
    check(!pending.containsKey("confirmedCheckpointRef") && Boolean.FALSE.equals(pending.get("definitive")));
    row.put("confirmed",true);
    check("SOURCE_API_DELTA_COMPLETE".equals(OperationalAwarenessService.periodicDecision(row,true).get("workflowState")));
    row.put("block_code","POSITION_LOST");
    check(!OperationalAwarenessService.periodicDecision(row,true).containsKey("confirmedCheckpointRef"));
  }

  @Test void emptyManifestLostAckForEachOwnerAndRepeatedCheckpoint(@TempDir Path directory){
    var store=new LotJournal(directory,2000000);
    var nativeLot=((ObjectNode)fixture("esempi/esito").required("lot")).put("partitionKey",PeriodicSlot.PARTITION);
    var key=LotJournal.partition(nativeLot);
    var effects=new HashMap<String,JsonNode>();
    var commits=new HashSet<String>();
    var origin=new PeriodicSlot.Checkpoint(PeriodicAssent.id(nativeLot,"ingestionRunId"),0,0,null,null,null);
    var activation=obj().put("scopeId",origin.scopeId().toString()).put("snapshotGeneration",1);
    activation.set("lot",nativeLot);
    activation.set("base",origin.base(nativeLot.required("scope")));
    var peer=new Owner(){
      public void verifyJournal(JsonNode state,PeriodicGeneration assigned){assigned.bind(state,activation);}
      public void authorize(JsonNode l,String capability){check(l.equals(nativeLot));}
      public MappingPlan verify(JsonNode l){return plan("attesa");}
      public Page read(JsonNode l,MappingPlan plan,String cursor,Dispatch dispatch){
        var pos=MappingExchange.position(plan,l);
        pos.withObject("/snapshot").put("snapshotId","empty");
        return new Page(List.of(),null,true,pos);
      }
      public LotHandoff.Native metadata(JsonNode l,int i,ObjectNode row,JsonNode c,Dispatch dispatch){throw new AssertionError();}
      public LotQuality.Evidence evidence(JsonNode l){return new LotQuality.Evidence("a","b","c","d","e");}
      public JsonNode send(String route,JsonNode doc,String id,String file,Dispatch dispatch){
        check(Set.of(UDP,ONBOARDING).contains(route) && id.equals(str(doc,"outcomeHash")));
        var previous=effects.putIfAbsent(route,doc);
        if(previous==null)throw new Transient(Duration.ofHours(2));
        check(doc.equals(previous));
        return obj().put("receiptRef","receipt:"+route).put("duplicate",true).put("outcomeHash",id);
      }
      public JsonNode outcomes(JsonNode l,String after){throw new AssertionError();}
      public JsonNode conclusions(JsonNode l,String id){throw new AssertionError();}
      public void checkpoint(JsonNode state,String proof){
        check(state.required("handoffs").isEmpty() && state.at("/jobs/udp").has("receipt")
            && state.at("/jobs/onboarding").has("receipt") && proof.equals(LotRuntime.checkpointProof(state)));
        if(commits.add(proof))throw new Transient(null);
      }
    };
    var disabled=new LotRuntime(store,peer,CLOCK,false,true);
    rejects(()->disabled.activate(nativeLot));
    var rt=new LotRuntime(store,peer,LotRecovery.clock(0),true,true);
    rt.activatePeriodic(activation,()->{});
    LotRecovery.drain(rt,key);
    check(effects.size()==2 && commits.isEmpty() && !store.read(key).has("finished"));
    LotRecovery.drain(new LotRuntime(store,peer,LotRecovery.clock(3),true,true),key);
    check(commits.size()==1 && !store.read(key).has("finished"));
    LotRecovery.drain(new LotRuntime(new LotJournal(directory,2000000),peer,LotRecovery.clock(4),true,true),key);
    var state=store.read(key);
    check(state.path("finished").booleanValue() && commits.size()==1 && effects.size()==2);
    for(String op:List.of("udp","onboarding","checkpoint"))check(state.at("/jobs/"+op+"/attempts").asInt()==2);
    rejects(()->LotRuntime.checkpointProof(without(state,"jobs")));
  }

  @Test void missingContributionAndDiscardBlockCommit(@TempDir Path dir){
    var state=LotRecovery.ready(fixture("esempi/esito").required("lot"),dir);
    state.put("periodic",true).put("basePage",0);
    LotRuntime.checkpointProof(state);
    state.put("basePage",3);
    rejects(()->LotRuntime.checkpointProof(state));
    for(var row:state.required("rows"))for(var item:row.required("items")){
      var part=state.withObject("/jobs/item-"+item.asInt());
      part.put("occurrenceRef",str(part,"occurrenceRef").replaceFirst("/[0-9]+/","/"+(4+row.path("page").intValue())+"/"));
    }
    LotRuntime.checkpointProof(state);
    var job=state.withObject("/jobs/item-0");
    job.put("discard",true);
    rejects(()->LotRuntime.checkpointProof(state));
    job.remove(List.of("discard","definitive"));
    rejects(()->LotRuntime.checkpointProof(state));
  }
}
