package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CsvLotVersionTest {
  @TempDir Path directory;

  private static ObjectNode vector(String name)throws Exception{
    var sample=(ObjectNode)parse(Files.readAllBytes(Path.of("src/test/resources/csv-version",name+".json")));
    sample.set("asset",sample.at("/candidate/asset"));
    sample.set("practice",sample.at("/candidate/mapping/onboardingVersionId"));
    sample.set("header",sample.at("/candidate/evidence/model/source/projection/header"));
    return sample;
  }
  private LotJournal journal(){return new LotJournal(directory,1<<20);}

  @Test void checkIsClosedAndVersionIsOptIn()throws Exception{
    var sample=vector("01-new");
    var candidate=sample.withObject("/candidate");
    var grant=MappingExchange.grant(candidate,"2026-01-01T01:00:00Z");
    assertThrows(IllegalArgumentException.class,()->MappingAuthority.candidateArchive(candidate,grant));
    CsvVersion.shape("asset",candidate.required("asset"));
    candidate.withObject("/asset/version").put("extra",true);
    assertThrows(RuntimeException.class,()->CsvVersion.shape("asset",candidate.required("asset")));
    assertNotEquals(str(grant,"candidateHash"),h(candidate));
  }

  @Test void fiveFrozenComparisonsAndCommands()throws Exception{
    var previous=obj();
    for(String name:List.of("01-new","02-corrected","03-kept","04-linked","05-renamed")){
      var sample=vector(name);
      var csv=publication(sample);
      var request=sample.required("request");
      var lot=request.required("lot");
      var asset=sample.required("asset");
      var candidate=sample.withObject("/candidate");
      assertEquals(str(sample,"candidateHash"),h(candidate));
      var grant=MappingExchange.grant(candidate,"2026-01-01T01:00:00Z");
      CsvVersion.verify(candidate,grant);
      assertEquals(request,csv.request(PeriodicAssent.id(request,"publicationId"),request.required("base"),
          PeriodicAssent.id(lot,"lotId"),PeriodicAssent.id(lot,"ingestionRunId")));
      CsvSuccession.check(journal(),csv,request,previous);
      var lists=CsvLists.collect(journal(),h(asset),asset,query->sample.required("listGroup"),()->{});
      CsvLists.counts(candidate,lists);
      assertEquals(str(asset,"rowGroupsHash"),h(lists.required("rowGroups")));
      assertEquals(str(asset,"rowHashesHash"),h(lists.required("rowHashes")));
      assertEquals(lists,CsvLists.collect(journal(),h(asset),asset,query->fail(),()->{}));
      previous=completed(sample);
    }
  }

  private static CsvPublication publication(ObjectNode sample){
    var lot=sample.at("/request/lot");
    var body=obj().put("candidateHash",h(sample.required("asset")));
    body.set("bundleHash",lot.required("bundleHash"));
    var proof=new PeriodicPreflight(body,lot.required("scope"),"test",h(body),Instant.MAX);
    var binding=obj();
    binding.set("revision",lot.required("revision"));
    binding.putObject("fileProof").set("onboardingVersionId",sample.required("practice"));
    binding.put("csvAssetHash",h(sample.required("asset")));
    binding.set("csvVersion",sample.at("/asset/version"));
    binding.set("csvHeader",sample.required("header"));
    return new CsvPublication(proof,str(lot,"partitionKey"),binding);
  }
  private static ObjectNode completed(ObjectNode sample){
    var state=obj().put("finished",true).put("csvGrantHash",h(sample));
    state.set("lot",sample.at("/request/lot"));
    state.set("csvVersion",sample.at("/asset/version"));
    state.set("csvHeader",sample.required("header"));
    state.set("csvBase",sample.at("/request/base"));
    state.putObject("bundle").set("onboardingVersionId",sample.required("practice"));
    state.putObject("outcome").put("status","COMPLETE").put("outcomeHash",str(sample,"outcomeHash"))
        .set("lot",state.required("lot"));
    var jobs=state.putObject("jobs");
    jobs.putObject("measure").set("receipt",sample.required("outcomeHash"));
    for(String target:List.of("udp","onboarding"))jobs.putObject(target).put("receipt",target);
    return state;
  }

  @Test void onlyAnAttributedStaleComparisonProvesTheConflict()throws Exception{
    var sample=vector("01-new");
    var query=sample.required("listGroup");
    var reply=obj().put("state","STALE").put("code","CSV_BASE_CHANGED");
    reply.set("comparisonRef",query.required("comparisonRef"));
    assertInstanceOf(CsvVersion.BaseChanged.class,CsvLists.refusal(409,canonical(query),canonical(reply)));
    reply.put("comparisonRef",UUID.randomUUID().toString());
    assertInstanceOf(LotRuntime.Transient.class,CsvLists.refusal(409,canonical(query),canonical(reply)));
    assertInstanceOf(LotRuntime.Transient.class,CsvLists.refusal(409,canonical(query),new byte[0]));
  }

  @Test void staleBeforeGrantIsReportedWithoutAnyDelivery()throws Exception{
    var csv=runtime(false,null);
    var sample=vector("01-new");
    var head=(ObjectNode)PeriodicAssent.result(sample.at("/request/lot"),str(sample,"outcomeHash"));
    head.set("scope",csv.scope);
    head.put("partitionKey",csv.partition);
    csv.base=head;
    csv.worker(0).poll();
    assertEquals("CSV_BASE_CHANGED",str(csv.admission(),"errorCode"));
    assertTrue(LotNotice.header(csv.installation.journal,csv.scope).orElseThrow().contains("CSV_BASE_CHANGED"));
    assertEquals(0,csv.posts);
    assertTrue(csv.lifecycle.effects.isEmpty());
  }

  @Test void neverRebaseOrInferPromotionFromFinished()throws Exception{
    var prior=completed(vector("01-new"));
    var next=vector("02-corrected");
    var request=next.required("request");
    var csv=publication(next);
    prior.withObject("/jobs/udp").remove("receipt");
    assertThrows(RuntimeException.class,()->CsvSuccession.check(journal(),csv,request,prior));
    prior.withObject("/jobs/udp").put("receipt","udp");
    var base=next.withObject("/request/base");
    base.put("outcomeHash",h(obj())).put("visibleHash",h(arr().add("visible").add(h(obj()))));
    assertThrows(CsvVersion.BaseChanged.class,()->csv.request(UUID.randomUUID(),base,UUID.randomUUID(),UUID.randomUUID()));
    assertThrows(CsvVersion.BaseChanged.class,()->CsvSuccession.check(journal(),csv,request,prior));
  }

  @Test void approvalBindsDestinationPlanComparisonAndCounts()throws Exception{
    for(String path:List.of("/asset/version","/asset/version/identityPlan/groups/0/key/0",
        "/asset/version/confirmedCounts","/mapping/scope")){
      var sample=vector("02-corrected");
      var candidate=sample.withObject("/candidate");
      var grant=MappingExchange.grant(candidate,"2026-01-01T01:00:00Z");
      var target=candidate.withObject(path);
      switch(path){
        case "/asset/version" -> target.put("comparisonHash",h(arr()));
        case "/mapping/scope" -> target.put("bundleRef","other");
        case "/asset/version/confirmedCounts" -> target.put("new",0);
        default -> target.put("field","title");
      }
      assertThrows(IllegalArgumentException.class,()->CsvVersion.verify(candidate,grant));
    }
    var prior=completed(vector("04-linked"));
    var renamed=vector("05-renamed");
    renamed.withObject("/asset/version/identityPlan").putArray("correspondences");
    assertThrows(IllegalArgumentException.class,()->CsvVersion.continuity(prior,publication(renamed).binding()));
  }

  @Test void typedKeysAndMinimalitySpanGroups()throws Exception{
    var plan=LotVectors.plan("decimali");
    var groups=((ObjectNode)plan.bundle).withArray("groups");
    ((ObjectNode)groups.get(0)).putArray("key").add("sigla").add("peso");
    ObjectNode other=groups.get(0).deepCopy();
    other.putArray("when").addObject().put("field","sigla").putArray("in").add("B");
    groups.add(other.put("id","other"));
    var version=vector("01-new").withObject("/asset/version");
    var records=version.withArray("/identityPlan/groups");
    var key=((ObjectNode)records.get(0)).putArray("key");
    key.addObject().put("field","sigla").put("reader","IDENTITY");
    key.addObject().put("field","peso").put("reader",str(plan.fields.get("peso"),"reader"));
    ObjectNode record=records.get(0).deepCopy();
    records.add(record.put("group","other"));
    var rows=arr();
    for(String[] pair:new String[][]{{"A","1"},{"A","2"},{"B","1"}}){
      var data=obj().put("sigla",pair[0]).put("peso",pair[1]).put("titolo","X");
      rows.add(new LotCells(plan,Map.of()).read(canonical(data)).put("group",pair[0].equals("A")?"all":"other"));
    }
    assertEquals("COMPLETE",quality(plan,rows,version).path("status").asText());
    rows.remove(2);
    assertEquals("BLOCKED",quality(plan,rows,version).path("status").asText());
    version.put("mode","REPLACE");
    assertEquals("COMPLETE",quality(plan,rows,version).path("status").asText());
    var data=obj().put("sigla","A").put("peso","01").put("titolo","X");
    rows.add(new LotCells(plan,Map.of()).read(canonical(data)).put("group","other"));
    assertEquals(1,quality(plan,rows,version).path("duplicateRows").asInt());
  }

  private static JsonNode quality(MappingPlan plan,JsonNode rows,JsonNode version){
    return LotQuality.measure(plan.bundle,CsvVectors.lot(plan),rows,arr(),
        new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj(),version);
  }

  @Test void recoverOnlyMissingListAfterRestartAndSpentWindow()throws Exception{
    var sample=vector("01-new");
    var asset=sample.withObject("/asset").put("groupCount",2);
    var first=sample.withObject("/listGroup").put("lastRow",1);
    var second=first.deepCopy().put("groupNo",2).put("firstRow",2).put("lastRow",3);
    var items=first.withArray("items");
    second.putArray("items").add(items.remove(2)).add(items.remove(2));
    first.put("itemsHash",h(items));
    second.put("itemsHash",h(second.required("items")));
    String key=h(asset);
    assertThrows(LotRuntime.Transient.class,()->CsvLists.collect(journal(),key,asset,q->{
      if(q.path("groupNo").asInt()==1)return first;
      throw new LotRuntime.Transient(java.time.Duration.ofHours(2));
    },()->{}));
    var page=arr().add("csv-version-lists").add(key).add(2);
    journal().control(page,s->{
      long now=Instant.now().getEpochSecond();
      assertTrue(s.path("due").asLong()>=now+7190);
      s.put("start",now-90000).put("due",now-1).put("notBefore",now-1);
      return null;
    });
    assertThrows(LotRuntime.Transient.class,()->CsvLists.collect(journal(),key,asset,q->{
      assertEquals(2,q.path("groupNo").asInt());
      throw new LotRuntime.Transient(null);
    },()->{}));
    journal().control(page,s->{
      assertEquals("EXHAUSTED",str(s,"alert"));
      assertEquals(2,s.path("attempts").asInt());
      s.remove(List.of("due","probeAfter","notBefore"));
      return null;
    });
    var restored=CsvLists.collect(journal(),key,asset,q->{
      assertEquals(2,q.path("groupNo").asInt());
      return second;
    },()->{});
    assertEquals(4,restored.path("rowGroups").size());
    second.withObject("/items/0").put("ordinal",1);
    second.put("itemsHash",h(second.required("items")));
    assertThrows(RuntimeException.class,()->CsvLists.collect(journal(),h(second),asset,
        q->q.path("groupNo").asInt()==1?first:second,()->{}));
  }

  @Test void sourceCannotRestartAsNewOnAnotherPartitionOrAfterPartialRestore()throws Exception{
    var sample=vector("01-new");
    var lot=sample.withObject("/request/lot");
    journal().csvSource(lot,true,true);
    journal().csvSource(lot,true,false);
    var elsewhere=lot.deepCopy().put("partitionKey","other");
    assertThrows(CsvVersion.BaseChanged.class,()->journal().csvSource(elsewhere,true,false));
    var other=lot.deepCopy().put("lotId",UUID.randomUUID().toString());
    assertThrows(LotRuntime.Transient.class,()->journal().csvSource(other,true,false));
  }

  @Test void blockedAttemptNeedsBothReceiptsAndFreshMatchingBaseBeforeSlotReuse()throws Exception{
    var prior=completed(vector("01-new"));
    var corrected=vector("02-corrected");
    var stopped=completed(corrected.deepCopy());
    stopped.remove("finished");
    stopped.withObject("/outcome").put("status","BLOCKED");
    stopped.withObject("/jobs/udp").remove("receipt");
    assertFalse(CsvSuccession.stop(stopped));
    stopped.withObject("/jobs/udp").put("receipt","udp");
    assertTrue(CsvSuccession.stop(stopped));
    var next=publication(corrected);
    var request=next.request(UUID.randomUUID(),corrected.at("/request/base"),UUID.randomUUID(),UUID.randomUUID());
    String id=LotJournal.partition(request.required("lot"));
    journal().update(id,s->{s.setAll(prior);return null;});
    journal().update(id,s->{
      journal().archive(s,stopped.required("lot"));
      s.removeAll();
      s.setAll(stopped);
      return null;
    });
    var old=stopped.required("lot");
    var torn=directory.resolve(id+"-"+h(old.required("lotId")).substring(7)+".history.pending");
    Files.writeString(torn,"{");
    var store=journal();
    var count=new java.util.concurrent.atomic.AtomicInteger();
    var runtime=new LotRuntime(store,null,java.time.Clock.systemUTC(),true,false);
    assertThrows(IllegalStateException.class,()->runtime.activateCsv(next,request,()->{
      throw new IllegalStateException("interrupted after archive");
    }));
    assertEquals(old,journal().read(id).required("lot"));
    assertTrue(Files.notExists(torn));
    for(int i=0;i<2;i++)new LotRuntime(journal(),null,java.time.Clock.systemUTC(),true,false)
        .activateCsv(next,request,count::incrementAndGet);
    assertEquals(1,count.get());
    assertEquals(2,journal().read(id).at("/lot/sequenceNo").asInt());
    assertTrue(CsvSuccession.stopped(journal().evidence(old)));
    assertEquals(prior.required("lot"),journal().promoted(request.required("base")).required("lot"));
    assertThrows(RuntimeException.class,()->runtime.activateCsv(next,corrected.required("request"),count::incrementAndGet));
    assertEquals(1,count.get());
  }

  private CsvDispatchTest runtime(boolean bulk,JsonNode prior)throws Exception{
    var fixture=CsvLocalKeyTest.vector("V1");
    var candidate=CsvLocalKeyTest.candidate(fixture.required("revision2"));
    if(prior!=null){
      String old=str(candidate.required("mapping"),"onboardingVersionId");
      candidate=(ObjectNode)parse(candidate.toString().replace(old,UUID.randomUUID().toString())
          .replace("urn:fixture:prisma:Modulo","urn:fixture:prisma:Punto").getBytes(java.nio.charset.StandardCharsets.UTF_8));
      CsvColumnAccessTest.bind(candidate);
    }
    var csv=new CsvDispatchTest();
    csv.dir=directory;
    csv.localKeyEnabled=true;
    if(bulk)csv.bulk=LotBulkRuntimeTest.settings(1);
    var asset=candidate.withObject("/asset");
    var hashes=asset.remove("rowHashes");
    var labels=(ArrayNode)asset.remove("rowGroups");
    if(prior==null)labels.set(0,TextNode.valueOf("!NODE_IDENTITY_AMBIGUOUS"));
    var sample=vector(prior==null?"01-new":"02-corrected");
    var version=sample.withObject("/asset/version");
    var plan=version.withObject("/identityPlan");
    plan.putArray("nodes");
    plan.withObject("/groups/0/key/0").put("field","id_sede");
    version.put("identityPlanHash",h(plan));
    version.withObject("/confirmedCounts").put("new",1).put("recognized",prior==null?0:1).put("heldRows",prior==null?1:0);
    if(prior!=null){
      version.set("basePracticeRef",prior.at("/bundle/onboardingVersionId"));
      version.set("basePublicationRef",prior.at("/lot/scope/bundleRef"));
      version.set("baseOutcomeHash",prior.at("/outcome/outcomeHash"));
    }
    var page=sample.withObject("/listGroup").put("lastRow",1);
    var items=page.putArray("items");
    for(int i=0;i<2;i++)items.addObject().put("ordinal",i).put("rowHash",hashes.get(i).asText()).put("group",labels.get(i).asText());
    page.put("itemsHash",h(items));
    csv.listPage=page;
    asset.put("rows",2).put("groupCount",1).put("groupsHash",h(arr().add(obj().put("groupNo",1).put("itemsHash",h(items)))))
        .put("rowHashesHash",h(hashes)).put("rowGroupsHash",h(labels)).set("version",version);
    csv.setupCandidate(candidate,str(fixture,"csv").getBytes(java.nio.charset.StandardCharsets.UTF_8));
    if(prior!=null){
      var head=(ObjectNode)PeriodicAssent.result(prior.required("lot"),str(prior.required("outcome"),"outcomeHash"));
      head.set("scope",csv.scope);
      csv.base=head;
    }
    if(bulk)new LotBulkRuntimeTest.Services(csv);
    else csv.lifecycle=csv.new Lifecycle();
    return csv;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void restartAtEveryPollLostGrantAndChangedPackage(boolean bulk)throws Exception{
    JsonNode prior=null;
    for(int seq=1;seq<=2;seq++){
      var csv=runtime(bulk,prior);
      csv.lost=new java.io.EOFException();
      for(int step=0;step<48;step++)csv.worker(step*30L).poll();
      assertEquals(2,csv.posts);
      var state=csv.lifecycle.state();
      assertTrue(state.path("finished").asBoolean(),state.path("jobs")::toString);
      assertEquals(seq,state.at("/lot/sequenceNo").asInt());
      assertEquals(seq,state.at("/outcome/represented").asInt());
      assertEquals(seq,state.at("/outcome/handoffCount").asInt());
      assertEquals(1,csv.lifecycle.promotions);
      if(prior!=null){
        assertNotEquals(prior.at("/lot/scope/bundleRef"),state.at("/lot/scope/bundleRef"));
        assertEquals(prior.at("/lot/scope/typeCode"),state.at("/lot/scope/typeCode"));
        assertEquals(prior.required("lot"),csv.installation.journal.evidence(prior.required("lot")).required("lot"));
      }
      prior=state;
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"ONBOARDING","AUTHORIZATION","REVOKED"})
  void pauseThenRevocationOrOwnerRefusal(String refusal)throws Exception{
    var csv=runtime(false,null);
    for(int step=0;step<24;step++){
      csv.worker(0).poll();
      if(csv.committed!=null && csv.lifecycle.state().has("outcome"))break;
    }
    assertTrue(csv.lifecycle.state().has("outcome"));
    csv.lifecycle.unavailable=true;
    csv.worker(0).poll();
    int accepted=csv.lifecycle.effects.size();
    csv.lifecycle.unavailable=false;
    if("REVOKED".equals(refusal))csv.worker(1).revoke(csv.lifecycle.state().required("lot"));
    else csv.lifecycle.veto=refusal;
    for(int step=1;step<=6;step++)csv.worker(step*240L).poll();
    assertEquals(accepted,csv.lifecycle.effects.size());
    assertTrue(csv.lifecycle.state().has("revoked") || csv.lifecycle.state().has("hold"));
    assertFalse(csv.lifecycle.state().has("finished"));
  }

  @Test void lateListReplyCannotCommitAfterTakeover()throws Exception{
    var sample=vector("01-new");
    var asset=sample.required("asset");
    String hash=h(asset);
    var key=arr().add("csv-version-lists").add(hash).add(1);
    assertThrows(LotRuntime.Transient.class,()->CsvLists.collect(journal(),hash,asset,q->{
      journal().control(key,s->{
        s.put("due",0);
        LotRetry.claim(s,"next",Instant.now().getEpochSecond(),15,false);
        return null;
      });
      return sample.required("listGroup");
    },()->{}));
    journal().control(key,s->{
      assertEquals("next",str(s,"token"));
      assertFalse(s.has("page"));
      return null;
    });
  }

  @Test void exhaustionByAttemptsKeepsOneSlowProbe()throws Exception{
    var key=arr().add("csv-version-lists").add(h(obj())).add(1);
    journal().control(key,s->{
      s.put("csvVersion",true).put("attempts",128).put("start",1);
      assertTrue(LotRetry.claim(s,"old",10,15,false));
      return null;
    });
    journal().control(key,s->{
      assertEquals(LotRetry.State.WAITING,LotRetry.state(s,909));
      assertEquals(LotRetry.State.READY,LotRetry.state(s,910));
      assertFalse(LotRetry.claim(s,"new",910,15,false));
      assertEquals(130,s.path("attempts").asInt());
      assertEquals("new",str(s,"token"));
      assertEquals(1,s.path("start").asLong());
      return null;
    });
  }

  @Test void onlyOneRenewalCanReplaceTheExhaustedSession()throws Exception{
    var sample=vector("01-new");
    var lot=sample.at("/request/lot");
    var store=journal();
    var runtime=new LotRuntime(store,org.mockito.Mockito.mock(LotRuntime.Owner.class),
        java.time.Clock.systemUTC(),true,false);
    runtime.activateCsv(publication(sample),sample.required("request"),()->{});
    String id=LotJournal.partition(lot);
    store.update(id,s->{
      s.withObject("/jobs/verify").put("csvVersion",true).put("attempts",128)
          .put("alert","EXHAUSTED").put("token","superseded");
      return null;
    });
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var start=new java.util.concurrent.CyclicBarrier(2);
      java.util.concurrent.Callable<Boolean> renew=()->{
        var grant=new LotRuntime.Renewal("test","retry",UUID.randomUUID().toString(),3,60,0);
        start.await(5,java.util.concurrent.TimeUnit.SECONDS);
        try{
          runtime.renew(lot,"verify",grant,(l,o,g)->assertEquals(grant,g));
          return true;
        }catch(IllegalArgumentException old){return false;}
      };
      var a=pool.submit(renew);
      var b=pool.submit(renew);
      assertNotEquals(a.get(),b.get());
    }
    var state=journal().read(id);
    assertEquals(1,state.path("sessions").size());
    assertEquals("EXHAUSTED",state.at("/sessions/0/previous/alert").asText());
    assertEquals(128,state.at("/jobs/verify/cumulative").asLong());
    assertFalse(state.at("/jobs/verify").has("token"));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"!NODE_KEY_MISSING","!NODE_IDENTITY_AMBIGUOUS"})
  void heldNodeYieldsOnlyRowEvidence(String reason){
    var plan=LotVectors.plan("liste");
    var data=obj().put("sigla","A").put("lista","A").put("voce","X");
    var asset=obj();
    asset.putArray("rowHashes").add(h(data));
    asset.putArray("rowGroups").add(reason);
    if(reason.equals(CsvVersion.AMBIGUOUS))
      assertThrows(IllegalArgumentException.class,()->new LotCells(plan,Map.of()).csv(canonical(data),null,asset,0,false));
    asset.putObject("version");
    var row=new LotCells(plan,Map.of()).csv(canonical(data),null,asset,0,false);
    assertEquals(reason,str(row,"excluded"));
    assertEquals(h(data),str(row,"rawHash"));
    assertFalse(row.has("contributions"));
  }
}
