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

  static ObjectNode vector(String name)throws Exception{
    var sample=(ObjectNode)parse(Files.readAllBytes(Path.of("src/test/resources/csv-version",name+".json")));
    sample.set("asset",sample.at("/candidate/asset"));
    sample.set("outcomeHash",sample.at("/outcome/outcomeHash"));
    sample.set("practice",sample.at("/candidate/mapping/onboardingVersionId"));
    sample.set("header",sample.at("/candidate/evidence/model/source/projection/header"));
    return sample;
  }
  private LotJournal journal(){return new LotJournal(directory,1<<20);}

  @Test void disabledCsvVersionPrecedesLegacyListValidation()throws Exception{
    var installation=org.mockito.Mockito.mock(MappingInstallation.class);
    installation.bulk=LotBulkSettings.OFF;
    var candidate=vector("01-new").required("candidate");
    org.mockito.Mockito.when(installation.exchange(candidate.required("evidence"))).thenReturn(true);
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST","/mapping-compatibility");
    request.setContent(canonical(candidate));
    var api=new MappingApi(installation,null);
    var response=api.compatibility(request);
    assertEquals(422,response.getStatusCode().value());
    assertEquals(obj().put("code","CSV_VERSION_DISABLED"),response.getBody());
  }

  @Test void headSizeLimitWaitsForConfiguration()throws Exception{
    var csv=runtime(false,null);
    csv.headStatus=413;
    csv.waitHeaders=Map.of("Retry-After",List.of("600"));
    csv.worker(0).poll();
    var paused=csv.admission();
    assertEquals("CONFIGURATION",paused.path("reason").asText());
    assertTrue(paused.path("due").asLong()>=csv.now.getEpochSecond()+600);
    csv.headStatus=200;
    csv.worker(900).poll();
    assertTrue(csv.heads>1);
  }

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

  private static void dimensions(int typed,int width,int rows)throws Exception{
    var candidate=vector("01-new").withObject("/candidate");
    var projection=candidate.withObject("/evidence/model/source/projection");
    var header=projection.withArray("header");
    var columns=projection.withObject("/columns");
    var leaves=candidate.withArray("/evidence/model/plan/leaves");
    while(header.size()<width){
      String name="c"+header.size();
      header.add(name);
      columns.set(name,columns.required("title").deepCopy());
      if(header.size()<=typed){
        ObjectNode leaf=leaves.get(1).deepCopy();
        leaf.put("field",name).withObject("/target").put("propertyIri","urn:test:"+name);
        leaves.add(leaf);
      }
    }
    candidate.withObject("/asset").put("rows",rows).put("groupCount",(rows+999)/1000);
    candidate.withObject("/asset/version/confirmedCounts").put("new",rows-1);
    candidate.withObject("/evidence/model/source/observed").put("rowCount",rows);
    CsvColumnAccessTest.bind(candidate);
    assertEquals(typed,candidate.at("/mapping/include").size());
    CsvVersion.verify(candidate,MappingExchange.grant(candidate,"2026-01-01T01:00:00Z"));
  }

  @Test void combinedInstallationLimits()throws Exception{
    dimensions(512,512,3906);
    dimensions(200,200,10000);
    dimensions(512,1024,1953);
    var tooLarge=assertThrows(CsvVersion.Refused.class,()->dimensions(512,512,3907));
    assertEquals(413,MappingApi.versioned(tooLarge).getStatusCode().value());
    assertEquals("UDP_LOT_TOO_LARGE",tooLarge.code);
    assertThrows(CsvVersion.Refused.class,()->dimensions(200,201,10000));
    assertThrows(CsvVersion.Refused.class,()->dimensions(512,512,10000));
    assertThrows(CsvVersion.Refused.class,()->dimensions(513,513,10));
    assertThrows(CsvVersion.Refused.class,()->dimensions(3,3,10001));
    assertThrows(CsvVersion.Refused.class,()->dimensions(3,1025,10));
  }

  @Test void invalidVersionEvidenceIsRejected()throws Exception{
    for(String change:List.of("missing","null","unknown","fraction","zero","uuid","hash","tenant","edition")){
      var c=vector("01-new").withObject("/candidate");
      var grant=MappingExchange.grant(c,"2026-01-01T01:00:00Z");
      var asset=c.withObject("/asset");
      var version=asset.withObject("/version");
      switch(change){
        case "missing" -> version.remove("comparisonRef");
        case "null" -> version.putNull("comparisonHash");
        case "unknown" -> version.put("extra",false);
        case "fraction" -> asset.put("rows",1.5);
        case "zero" -> asset.put("rows",0);
        case "uuid" -> version.put("comparisonRef","invalid");
        case "hash" -> version.put("comparisonHash","invalid");
        case "tenant" -> grant.withObject("/scope").put("tenant","other");
        case "edition" -> version.put("comparisonHash",h(arr()));
      }
      if(change.equals("tenant") || change.equals("edition"))
        assertThrows(IllegalArgumentException.class,()->CsvVersion.verify(c,grant),change);
      else assertThrows(FrozenContractValidator.ContractViolation.class,()->CsvVersion.shape("asset",asset),change);
    }
    assertThrows(IllegalArgumentException.class,()->parse("{\"rows\":1,\"rows\":2}".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
  }

  @Test void zeroRecognitionsRequireSeparateConfirmation()throws Exception{
    var c=vector("02-corrected").withObject("/candidate");
    var version=c.withObject("/asset/version");
    version.withObject("/confirmedCounts").put("new",4).put("recognized",0).put("ceased",3);
    var grant=MappingExchange.grant(c,"2026-01-01T01:00:00Z");
    var refusal=assertThrows(IllegalArgumentException.class,()->CsvVersion.verify(c,grant));
    var response=MappingApi.versioned(refusal);
    assertEquals(422,response.getStatusCode().value());
    assertEquals("CSV_REPLACEMENT_CONFIRMATION",response.getBody().get("code"));
    version.put("confirmReplacement",true);
    CsvVersion.verify(c,MappingExchange.grant(c,"2026-01-01T01:00:00Z"));
    CsvVersion.balance(version,completed(vector("01-new")));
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
    var counts=sample.at("/asset/version/confirmedCounts");
    state.putObject("outcome").put("status","COMPLETE").put("outcomeHash",str(sample,"outcomeHash"))
        .put("represented",counts.path("new").asInt()+counts.path("recognized").asInt())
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

  @Test void aFreshHashDoesNotAuthorizeADifferentIdentityPlan()throws Exception{
    for(String change:List.of("type","parent","extra","reader","retired")){
      var candidate=vector("01-new").withObject("/candidate");
      var version=candidate.withObject("/asset/version");
      var plan=version.withObject("/identityPlan");
      var part=plan.withObject("/groups/0/key/0");
      switch(change){
        case "type" -> part.put("type","NUMBER");
        case "parent" -> plan.withObject("/nodes/0").put("parentRoleRef",str(part,"componentRef"));
        case "extra" -> part.put("value","K1");
        case "reader" -> part.put("reader","IDENTITY").remove("type");
        case "retired" -> plan.withArray("/retired/groups").add(plan.withObject("/groups/0").deepCopy().put("group","gone"));
      }
      version.put("identityPlanHash",h(plan));
      var grant=MappingExchange.grant(candidate,"2026-01-01T01:00:00Z");
      Class<? extends RuntimeException> expected=Set.of("extra","reader").contains(change)?
          FrozenContractValidator.ContractViolation.class:IllegalArgumentException.class;
      assertThrows(expected,()->CsvVersion.verify(candidate,grant),change);
    }
  }

  @Test void retiredEntriesFollowRenamesAndKeepTheirIdentitiesOnReturn()throws Exception{
    var before=completed(vector("04-linked"));
    var absent=completed(vector("04-linked"));
    var plan=absent.withObject("/csvVersion/identityPlan");
    plan.withArray("/retired/groups").add(plan.at("/groups/0").deepCopy());
    plan.withObject("/groups/0").put("group","other");
    plan.withObject("/groups/0/key/0").put("componentRef","10000000-0000-4000-8000-000000000099");
    plan.withArray("/retired/nodes").add(plan.withArray("nodes").remove(0));
    CsvVersion.continuity(before,absent);
    var renamed=absent.deepCopy();
    var next=renamed.withObject("/csvVersion/identityPlan");
    var sample=completed(vector("05-renamed"));
    renamed.set("csvHeader",sample.required("csvHeader"));
    next.set("correspondences",sample.at("/csvVersion/identityPlan/correspondences"));
    next.withObject("/groups/0/key/0").put("field","identifier");
    assertThrows(IllegalArgumentException.class,()->CsvVersion.continuity(absent,renamed));
    next.withObject("/retired/groups/0/key/0").put("field","identifier");
    CsvVersion.continuity(absent,renamed);
    var back=sample.withObject("/csvVersion/identityPlan");
    back.putArray("correspondences");
    back.withArray("groups").add(next.at("/groups/0"));
    back.withObject("/nodes/0").put("node","renamedDetail").put("step",2);
    CsvVersion.continuity(renamed,sample);
    back.withObject("/groups/0/key/0").put("type","NUMBER");
    assertThrows(IllegalArgumentException.class,()->CsvVersion.continuity(renamed,sample));
    back.withObject("/groups/0/key/0").put("type","TEXT");
    back.withObject("/nodes/0").put("roleRef","10000000-0000-4000-8000-000000000098");
    assertThrows(IllegalArgumentException.class,()->CsvVersion.continuity(renamed,sample));
  }

  @Test void sameNumberMergesWithOrWithoutVersion()throws Exception{
    var rows=new String[][]{{"A","7",null},{"B",null,"007"}};
    var approved=arr().add("!KEY_REPEATED").add("!KEY_REPEATED");
    var result=judged("reader-tags",rows,approved,vector("01-new").at("/asset/version"));
    assertArrayEquals(new String[]{"!KEY_REPEATED","!KEY_REPEATED"},result.labels());
    assertArrayEquals(result.labels(),judged("reader-tags",rows,approved,null).labels());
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
    key.addObject().put("field","sigla").put("type","TEXT");
    key.addObject().put("field","peso").put("type","NUMBER");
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

  private static CsvKeys.Result judged(String plan,String[][] rows,ArrayNode approved,JsonNode version)throws Exception{
    var model=obj().set("plan",parse(Files.readAllBytes(Path.of("contracts/ouf.csv-key.v1/vectors.json"))).at("/plans/"+plan));
    var check=version==null?CsvKeys.forFile(model,approved):CsvKeys.forFile(model,approved,version);
    for(int i=0;i<rows.length;i++)
      check.add(i,obj().put("G",rows[i][0]).put("X",rows[i][1]).put("Y",rows[i][2]),null,approved.get(i).textValue());
    return check.finish();
  }
  private static ArrayNode labels(String... labels){return JSON.valueToTree(labels);}

  @Test void anAmbiguousRowIsAcceptedOnlyWhereTheKeyWouldLetItIn()throws Exception{
    var version=obj().put("mode","NEW");
    String held=CsvVersion.AMBIGUOUS;
    var rows=new String[][]{{"A","1","a"},{"A","2","b"},{"A","3","c"}};
    judged("roles-separate",rows,labels(held,"A","A"),version).verify(labels(held,"A","A"));
    assertThrows(CsvKeys.Difference.class,()->judged("roles-separate",rows,labels(held,"A","A"),null).verify(labels(held,"A","A")));
    // The key already holds these rows, for a reason of its own.
    var missing=new String[][]{{"A",null,"a"},{"A","2","b"},{"A","3","c"}};
    judged("roles-separate",missing,labels("!KEY_MISSING","A","A"),version).verify(labels("!KEY_MISSING","A","A"));
    assertThrows(CsvKeys.Difference.class,()->judged("roles-separate",missing,labels(held,"A","A"),version).verify(labels(held,"A","A")));
    // The copies follow the first row, and only of a confirmed key.
    var copies=new String[][]{{"A","1","a"},{"A","1","a"},{"A","3","c"}};
    judged("roles-separate",copies,labels(held,held,"A"),version).verify(labels(held,held,"A"));
    for(var wrong:List.of(labels(held,"!IDENTICAL_COPY","A"),labels("A",held,"A")))
      assertThrows(CsvKeys.Difference.class,()->judged("roles-separate",copies,wrong,version).verify(wrong));
  }

  @Test void aRowThatIsNoDataDoesNotExcuseAUselessColumnAndAnInheritedKeyStaysValid()throws Exception{
    var rows=new String[][]{{"A","1","a"},{"A","2","a"},{"B","3","b"}};
    var approved=labels("A","A","!NOT_A_RECORD");
    for(String mode:List.of("NEW","REPLACE")){
      var version=obj().put("mode",mode);
      assertEquals("NEW".equals(mode)?"KEY_NOT_MINIMAL":null,judged("blank",rows,approved,version).code());
    }
    var plan=LotVectors.plan("decimali");
    ((ObjectNode)plan.bundle.at("/groups/0")).putArray("key").add("sigla").add("peso");
    var version=vector("01-new").withObject("/asset/version");
    var traces=arr();
    for(String code:List.of("A","B"))
      traces.add(new LotCells(plan,Map.of()).read(canonical(obj().put("sigla",code).put("peso","1").put("titolo","X"))));
    traces.addObject().put("group","!NOT_A_RECORD").put("excluded","!NOT_A_RECORD");
    assertEquals("BLOCKED",quality(plan,traces,version).path("status").asText());
    assertEquals("COMPLETE",quality(plan,traces,version.deepCopy().put("mode","REPLACE")).path("status").asText());
    // A row held in the same scope may be the reason why both columns are needed.
    var scope=plan.bundle.at("/groups/0/scope");
    ((ObjectNode)traces.get(2)).put("group",CsvVersion.AMBIGUOUS).put("excluded",CsvVersion.AMBIGUOUS).set("recordScope",scope);
    assertEquals("COMPLETE",quality(plan,traces,version).path("status").asText());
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
    // An activation that never reached its commit holds the place of nobody.
    journal().csvSource(elsewhere,true,false);
    journal().csvSource(lot.deepCopy().put("lotId",UUID.randomUUID().toString()),true,false);
    journal().update(LotJournal.partition(lot),s->{s.set("lot",lot);return null;});
    assertThrows(CsvVersion.BaseChanged.class,()->journal().csvSource(elsewhere,true,false));
    journal().csvOrigin(lot);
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

  private java.util.function.Consumer<CsvDispatchTest> prepare=csv->{};
  private String practice="Punto";
  private int ceased;
  private boolean turnover;
  private CsvDispatchTest runtime(boolean bulk,JsonNode prior)throws Exception{
    var fixture=CsvLocalKeyTest.vector("V1");
    var candidate=CsvLocalKeyTest.candidate(fixture.required("revision2"));
    if(prior!=null){
      String old=str(candidate.required("mapping"),"onboardingVersionId");
      candidate=(ObjectNode)parse(candidate.toString().replace(old,UUID.randomUUID().toString())
          .replace("urn:fixture:prisma:Modulo","urn:fixture:prisma:"+practice).getBytes(java.nio.charset.StandardCharsets.UTF_8));
      CsvColumnAccessTest.bind(candidate);
    }
    var csv=new CsvDispatchTest();
    csv.dir=directory;
    csv.localKeyEnabled=true;
    if(bulk)csv.bulk=LotBulkRuntimeTest.settings(1);
    var asset=candidate.withObject("/asset");
    var hashes=asset.remove("rowHashes");
    var labels=(ArrayNode)asset.remove("rowGroups");
    if(turnover && prior!=null){
      fixture.put("csv",str(fixture,"csv").replace(" 007 "," 008 "));
      var bytes=str(fixture,"csv").getBytes(java.nio.charset.StandardCharsets.UTF_8);
      String hash=digest(bytes);
      ((ArrayNode)hashes).set(0,TextNode.valueOf(h(obj().put("id_sede"," 008 ").put("titolo","Uno"))));
      asset.put("fileHash",hash);
      var model=candidate.withObject("/evidence/model");
      model.withObject("/source/observed").put("fileHash",hash);
      model.withObject("/evidence/0").put("detail",hash);
      model.withObject("/result/binding").put("profileHash",h(model.required("source")));
      candidate.withObject("/publication/extractionProfile/runtime").put("contentHash",hash);
      CsvColumnAccessTest.bind(candidate);
    }
    if(prior==null && !turnover)labels.set(0,TextNode.valueOf("!NODE_IDENTITY_AMBIGUOUS"));
    var sample=vector(prior==null?"01-new":"02-corrected");
    var version=sample.withObject("/asset/version");
    var plan=version.withObject("/identityPlan");
    plan.putArray("nodes");
    plan.withObject("/groups/0/key/0").put("field","id_sede");
    version.put("identityPlanHash",h(plan));
    version.withObject("/confirmedCounts").put("new",1).put("recognized",prior==null?0:1).put("heldRows",prior==null?1:0).put("ceased",ceased);
    if(prior!=null){
      version.set("basePracticeRef",prior.at("/bundle/onboardingVersionId"));
      version.set("basePublicationRef",prior.at("/lot/scope/bundleRef"));
      version.set("baseOutcomeHash",prior.at("/outcome/outcomeHash"));
    }
    if(turnover)version.withObject("/confirmedCounts").put("new",prior==null?2:1)
        .put("heldRows",0).put("ceased",prior==null?0:1);
    csv.listPage=page(sample,asset,hashes,labels);
    prepare.accept(csv);

    if(csv.repository!=null && prior==null){
      // The unversioned PostgreSQL cases also use V1 in this database.
      candidate.withObject("/publication").put("bundleId",UUID.randomUUID().toString());
      CsvColumnAccessTest.seal(candidate);
    }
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
    ObjectNode visible=null;
    for(int seq=1;seq<=2;seq++){
      var csv=runtime(bulk,prior);
      csv.visible=visible;
      if(prior==null)visible=csv.owners.active.deepCopy();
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
        assertTrue(csv.calls.get("/api/onboarding/v1/runtime/publications/resolve")>1);
        assertEquals(prior.at("/lot/scope/sourceId"),state.at("/lot/scope/sourceId"));
        assertNotEquals(prior.at("/lot/scope/bundleRef"),state.at("/lot/scope/bundleRef"));
        assertEquals(prior.at("/lot/scope/typeCode"),state.at("/lot/scope/typeCode"));
        assertEquals(prior.required("lot"),csv.installation.journal.evidence(prior.required("lot")).required("lot"));
      }
      prior=state;
    }
  }

  static ObjectNode page(ObjectNode sample,ObjectNode asset,JsonNode hashes,JsonNode labels){
    var version=sample.at("/asset/version");
    var page=sample.withObject("/listGroup").put("lastRow",hashes.size()-1);
    var items=page.putArray("items");
    for(int i=0;i<hashes.size();i++)items.addObject().put("ordinal",i).put("rowHash",hashes.get(i).asText()).put("group",labels.get(i).asText());
    page.put("itemsHash",h(items));
    asset.put("rows",hashes.size()).put("groupCount",1).put("groupsHash",h(arr().add(obj().put("groupNo",1).put("itemsHash",h(items)))))
        .put("rowHashesHash",h(hashes)).put("rowGroupsHash",h(labels)).set("version",version);
    return page;
  }

  @Test void successionAfterInterruption()throws Exception{
    turnover=true;
    var first=runtime(false,null);
    for(int i=0;i<36;i++)first.worker(i*30L).poll();
    var prior=first.lifecycle.state();
    assertTrue(prior.path("finished").asBoolean());
    assertEquals(1,first.lifecycle.promotions);
    var next=runtime(false,prior);
    next.visible=first.owners.active.deepCopy();
    next.headStatus=503;
    next.worker(0).poll();
    assertEquals("PAUSED",str(next.admission(),"state"));
    assertTrue(next.lifecycle.effects.isEmpty());
    next.headStatus=200;
    next.lifecycle.loseReplies=true;
    for(int i=0;i<48;i++)next.worker(300+i*30L).poll();
    var state=next.lifecycle.state();
    assertTrue(state.path("finished").asBoolean(),state.path("jobs")::toString);
    assertEquals(1,next.lifecycle.promotions);
    assertEquals(2,next.lifecycle.handoffs);
    assertEquals(2,state.at("/lot/sequenceNo").asInt());
    assertEquals(1,next.listReads);
    assertEquals(1,next.posts);
    assertTrue(next.lifecycle.attempts.containsValue(2));
    var version=state.required("csvVersion");
    assertEquals(prior.at("/csvVersion/identityPlan"),version.required("identityPlan"));
    assertEquals(prior.at("/outcome/outcomeHash"),version.required("baseOutcomeHash"));
    assertEquals(prior.at("/bundle/onboardingVersionId"),version.required("basePracticeRef"));
    assertEquals(prior.at("/lot/scope/bundleRef"),version.required("basePublicationRef"));
    for(String key:List.of("new","recognized","ceased"))assertEquals(1,version.at("/confirmedCounts/"+key).asInt());
    assertEquals(first.listPage.at("/items/1/rowHash"),next.listPage.at("/items/1/rowHash"));
    assertNotEquals(first.listPage.at("/items/0/rowHash"),next.listPage.at("/items/0/rowHash"));
    for(var run:List.of(first,next)){
      var destination=parse(Files.readAllBytes(Path.of("src/test/resources/csv-version/b-destination-"+
          (run==first?"new":"replace")+".json")));
      var actual=(run==first?prior:state).required("csvVersion");
      assertEquals(destination.required("mode"),actual.required("mode"));
      for(var entry:destination.properties())assertEquals(entry.getValue().getNodeType(),actual.required(entry.getKey()).getNodeType());
    }
  }

  private CsvDispatchTest replacement(PeriodicReservationRepository repository)throws Exception{
    prepare=csv->csv.repository=repository;
    var first=runtime(false,null);
    for(int step=0;step<48;step++)first.worker(step*30L).poll();
    var prior=first.lifecycle.state();
    assertTrue(prior.path("finished").asBoolean());
    var next=runtime(false,prior);
    next.visible=first.owners.active.deepCopy();
    if(repository!=null){
      assertEquals(first.scope,repository.csv(first.scope,first.partition).proof().scope());
      assertEquals(List.of(next.scope),repository.waitingCsv(str(next.scope,"tenant"),"",1000));
    }
    return next;
  }

  void twoPractices(PeriodicReservationRepository repository)throws Exception{
    var next=replacement(repository);
    var old=next.visible.deepCopy();
    next.headStatus=413;
    next.worker(0).poll();
    assertEquals("CONFIGURATION",next.admission().path("reason").asText());
    assertEquals(List.of(next.scope),repository.waitingCsv(str(next.scope,"tenant"),"",1000));
    next.headStatus=200;
    for(int step=0;step<48;step++)next.worker(240+step*30L).poll();
    assertEquals(old,next.visible);
    assertEquals(1,next.lifecycle.promotions);
    assertTrue(next.lifecycle.state().path("finished").asBoolean());
    assertEquals(2,next.lifecycle.state().at("/lot/sequenceNo").asInt());
    assertFalse(repository.waitingCsv(str(next.scope,"tenant"),"",1000).contains(next.scope));
    assertEquals(next.scope,repository.csv(next.scope,next.partition).proof().scope());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={0,503,403})
  void exactReadResumesWithTheSameGrant(int status)throws Exception{
    var csv=replacement(null);
    csv.exactStatus=status;
    csv.worker(0).poll();
    assertEquals("PAUSED",str(csv.admission(),"state"));
    assertTrue(csv.lifecycle.effects.isEmpty());
    csv.exactStatus=200;
    for(int step=1;step<=48;step++)csv.worker(240+step*30L).poll();
    assertEquals(1,csv.posts);
    assertTrue(csv.lifecycle.state().path("finished").asBoolean());
  }

  @Test void firstVersionCannotContinueAfterItsSuccessorBecomesActive()throws Exception{
    var csv=runtime(false,null);
    csv.visible=csv.owners.active.deepCopy();
    var worker=new MappingWorker(csv.installation,csv.execution,null,false,
        java.time.Clock.fixed(csv.now,java.time.ZoneOffset.UTC));
    worker.poll();
    assertTrue(csv.lifecycle.state().at("/jobs/verify").has("receipt"));
    var next=csv.visible.put("publicationId",UUID.randomUUID().toString()).put("publicationSequence",8)
        .put("onboardingVersionId",UUID.randomUUID().toString());
    var bundle=next.withObject("/bundle");
    bundle.set("createdFromOnboardingVersion",next.required("onboardingVersionId"));
    bundle.put("checksum",h(without(bundle,"checksum")));
    next.set("checksum",bundle.required("checksum"));
    csv.exactStatus=403;
    worker.poll();
    assertEquals("CSV_BASE_CHANGED",LotNotice.of(csv.lifecycle.state()).path("reason").textValue());
    assertEquals(0,csv.downloads);
    assertTrue(csv.lifecycle.effects.isEmpty());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"disabled","withdrawn","superseded","denied","lost"})
  void warmChecksStillFenceTheReplacement(String change)throws Exception{
    var csv=replacement(null);
    var worker=new MappingWorker(csv.installation,csv.execution,null,false,
        java.time.Clock.fixed(csv.now,java.time.ZoneOffset.UTC),1,30000,LotBlock.SINGLE);
    for(int i=0;i<12 && csv.lifecycle.effects.isEmpty();i++)worker.poll();
    assertFalse(csv.lifecycle.effects.isEmpty());
    int effects=csv.lifecycle.effects.size();
    String exact="/api/onboarding/v1/runtime/publications/resolve";
    int reads=csv.calls.get(exact);
    var old=csv.visible;
    switch(change){
      case "disabled" -> old.put("sourceStatus","DISABLED");
      case "withdrawn" -> {
        var event=obj().put("eventId",UUID.randomUUID().toString()).put("sequence",1)
            .put("effectiveAt",csv.now.minusSeconds(1).toString());
        event.set("version",old.required("onboardingVersionId"));
        for(String field:List.of("tenant","sourceId"))event.set(field,csv.scope.required(field));
        event.set("bundleRef",csv.checkedCandidate.at("/asset/version/basePublicationRef"));
        csv.installation.authority.withdrawals.receive(event,str(event,"eventId"));
      }
      case "superseded" -> csv.visible=csv.owners.active.deepCopy().put("publicationId",UUID.randomUUID().toString());
      case "denied" -> csv.lifecycle.veto="ONBOARDING";
      case "lost" -> csv.exactStatus=0;
    }
    for(int i=0;i<12;i++)worker.poll();
    assertEquals(effects,csv.lifecycle.effects.size());
    assertEquals(0,csv.lifecycle.promotions);
    var notice=LotNotice.of(csv.lifecycle.state());
    if(change.equals("lost")){
      assertTrue(csv.calls.get(exact)>reads);
      assertEquals(1,csv.calls.get("/api/internal/v1/onboarding/mapping-evidence/resolve"));
      assertEquals("WAITING",str(notice,"state"));
      csv.exactStatus=200;
      for(int step=1;step<=48;step++)csv.worker(240+step*30L).poll();
      assertTrue(csv.lifecycle.state().path("finished").asBoolean());
      assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
      return;
    }
    assertEquals("CLOSED",str(notice,"state"));
    assertEquals(change.equals("superseded")?"CSV_BASE_CHANGED":"REVOKED",str(notice,"reason"));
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

  @Test void countsThatDoNotCoverTheBaseAreRefusedBeforeTheGrant()throws Exception{
    var next=vector("02-corrected");
    next.withObject("/asset/version/confirmedCounts").put("ceased",2);
    var refused=assertThrows(IllegalArgumentException.class,
        ()->CsvSuccession.check(journal(),publication(next),next.required("request"),completed(vector("01-new"))));
    assertEquals("CSV_COUNTS",refused.getMessage());
  }

  private ObjectNode finished()throws Exception{
    var csv=runtime(false,null);
    for(int step=0;step<48;step++)csv.worker(step*30L).poll();
    assertTrue(csv.lifecycle.state().path("finished").asBoolean());
    return csv.lifecycle.state();
  }

  @Test void wrongCountsAreRefusedAlreadyAtTheCheck()throws Exception{
    var prior=finished();
    ceased=2;
    practice="Conteggi";
    assertEquals("CSV_COUNTS",assertThrows(IllegalArgumentException.class,()->runtime(false,prior)).getMessage());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"EMPTY","NO_HASH","OTHER_SCOPE","TORN_ORIGIN"})
  void anIncompleteHeadIsAskedAgainWithTheSameCommand(String how)throws Exception{
    var csv=runtime(false,null);
    csv.lost=new java.io.EOFException();
    csv.worker(0).poll();
    var command=CsvPublication.commandKey(csv.scope);
    var saved=journal().control(command,ObjectNode::deepCopy).required("request");
    var right=csv.base;
    ObjectNode spoiled=right.deepCopy();
    switch(how){
      case "EMPTY" -> spoiled.removeAll();
      case "NO_HASH" -> spoiled.remove("outcomeHash");
      case "OTHER_SCOPE" -> spoiled.withObject("/scope").put("sourceId","other");
      default -> spoiled.put("lotId",UUID.randomUUID().toString());
    }
    csv.base=spoiled;
    for(int second:List.of(40,400))csv.worker(second).poll();
    assertFalse(csv.admission().has("stop"),csv.admission()::toString);
    csv.base=right;
    for(int step=0;step<48;step++)csv.worker(2000+step*30L).poll();
    assertTrue(csv.lifecycle.state().path("finished").asBoolean());
    assertEquals(saved.required("lot"),csv.lifecycle.state().required("lot"));
  }

  @Test void aConfirmationThatEndsDuringTheCheckIsAskedAgain()throws Exception{
    var csv=runtime(false,null);
    var grant=csv.installation.preventive(csv.scope);
    csv.confirmed=300;
    int reads=csv.listReads;
    var slow=new java.util.concurrent.atomic.AtomicBoolean(true);
    assertNotNull(csv.replica().compatibility(csv.checkedCandidate,grant,()->{
      // Longer than the confirmation, once: a large file, or a busy database.
      if(slow.getAndSet(false))java.util.concurrent.locks.LockSupport.parkNanos(400_000_000L);
    }));
    assertEquals(reads,csv.listReads);
  }

  @Test void aLateWorkerCannotRemoveTheFileOfTheNextLot()throws Exception{
    var first=finished();
    String id=LotJournal.partition(first.required("lot"));
    first.put("transport",LotBulkRuntime.TRANSPORT);
    var file=directory.resolve(id+".source");
    journal().update(id,s->{
      s.withObject("/lot").put("lotId",UUID.randomUUID().toString()).put("sequenceNo",2);
      s.remove("finished");
      return null;
    });
    Files.write(file,new byte[]{1});
    var bulk=new LotBulkRuntime(journal(),null,java.time.Clock.systemUTC(),LotBulkRuntimeTest.settings(1));
    bulk.closed(id,first);
    assertTrue(Files.exists(file));
    journal().update(id,s->{s.put("finished",true);return null;});
    var last=journal().read(id).put("transport",LotBulkRuntime.TRANSPORT);
    bulk.closed(id,last);
    assertFalse(Files.exists(file));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"410,EXPIRED,CSV_EXPIRED","403,BLOCKED,CSV_AUTHORITY"})
  void anAttemptStoppedForEverLeavesItsPlaceOnlyWhenItsComparisonIsOver(int status,String terminal,String code)throws Exception{
    var prior=finished();
    var stopped=runtime(false,prior);
    for(int step=0;step<24 && !(stopped.committed!=null && stopped.lifecycle.state().has("outcome"));step++)stopped.worker(0).poll();
    var old=stopped.lifecycle.state().required("lot");
    stopped.worker(1).revoke(old);
    practice="Corretto";
    var next=runtime(false,prior);
    var query=next.listPage;
    for(int second:List.of(0,60))next.worker(second).poll();
    assertEquals(0,next.posts); // READY, BOUND or APPLIED: it may still be promoted.
    next.listStatus=status;
    next.listReply=canonical(obj().put("comparisonRef",UUID.randomUUID().toString()).put("state",terminal).put("code",code));
    next.worker(300).poll();
    next.listReply=canonical(obj().put("status","REJECTED").put("code",code));
    next.worker(900).poll();
    assertEquals(0,next.posts);
    assertFalse(next.admission().has("stop"),next.admission()::toString);
    next.listReply=canonical(obj().put("comparisonRef",str(query,"comparisonRef")).put("state",terminal).put("code",code));
    for(int step=0;step<48;step++)next.worker(1900+step*30L).poll();
    assertNotNull(next.owners.grant);
    var state=next.lifecycle.state();
    assertTrue(state.path("finished").asBoolean(),state.path("jobs")::toString);
    assertEquals(2,state.at("/lot/sequenceNo").asInt());
    assertNotEquals(old.required("lotId"),state.at("/lot/lotId"));
    var archived=next.installation.journal.evidence(old);
    assertTrue(archived.path("revoked").asBoolean() && archived.has("csvTerminal"));
    assertEquals(prior.required("lot"),next.installation.journal.promoted(state.required("csvBase")).required("lot"));
  }

  @Test void aWithdrawalWhileTheListsArriveKeepsNothingMore()throws Exception{
    prepare=csv->csv.beforeList=()->journal().control(csv.scope,s->{s.put("revoked",true);return null;});
    assertThrows(RuntimeException.class,()->runtime(false,null));
    try(var files=Files.list(directory)){
      for(var file:files.filter(p->p.toString().endsWith(".control")).toList())
        assertFalse(parse(Files.readAllBytes(file)).has("page"),file::toString);
    }
  }

  private static org.springframework.http.ResponseEntity<Map<String,String>> answered(RuntimeException failure){
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST","/");
    request.setAttribute("csvVersion",true);
    return new MappingApi(null,null).refused(failure,request);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource(nullValues="-",value={
      // status, body, Retry-After, answered status, state, code, wait in seconds
      "400,ROW_ARGUMENTS,-,422,REJECTED,ROW_ARGUMENTS,0",
      "403,-,600,403,WAITING,CSV_SERVICE_WAIT,600",
      "403,CSV_AUTHORITY,-,403,WAITING,CSV_SERVICE_WAIT,1",
      "409,CSV_BASE_CHANGED,-,409,REJECTED,CSV_BASE_CHANGED,0",
      "409,CSV_DRIFT,-,409,REJECTED,CSV_DRIFT,0",
      "409,CSV_EXPIRED,-,503,WAITING,CSV_SERVICE_WAIT,1",
      "409,-,-,503,WAITING,CSV_SERVICE_WAIT,1",
      "410,CSV_EXPIRED,-,410,REJECTED,CSV_EXPIRED,0",
      "410,CSV_WITHDRAWN,-,410,REJECTED,CSV_WITHDRAWN,0",
      "413,-,-,413,REJECTED,UDP_LOT_TOO_LARGE,0",
      "422,-,-,422,REJECTED,ROW_ARGUMENTS,0",
      "413,UDP_LOT_TOO_LARGE,-,413,REJECTED,UDP_LOT_TOO_LARGE,0",
      "422,CSV_HASH,-,422,REJECTED,CSV_HASH,0",
      "429,-,172800,429,WAITING,RATE_LIMITED,172800",
      "429,CSV_EXPIRED,-,429,WAITING,RATE_LIMITED,1",
      "429,-,soon,429,WAITING,RATE_LIMITED,1",
      "500,CSV_HASH,-,503,WAITING,CSV_SERVICE_WAIT,1",
      "503,-,172800,503,WAITING,CSV_SERVICE_WAIT,172800",
      "503,-,soon,503,WAITING,CSV_SERVICE_WAIT,1"})
  void theAnswerAboutTheListsKeepsItsStatusItsCodeAndItsTime(int status,String body,String after,int answered,String state,
      String code,long wait)throws Exception{
    prepare=csv->{
      csv.listStatus=status;
      if(body!=null)csv.listReply=canonical(obj().put("status","REJECTED").put("code",body));
      if(after!=null)csv.listHeaders=Map.of("Retry-After",List.of(after));
    };
    var reply=answered(assertThrows(RuntimeException.class,()->runtime(false,null)));
    assertEquals(answered,reply.getStatusCode().value());
    var content=JSON.valueToTree(reply.getBody());
    assertEquals(obj().put("status",state).put("code",code),content);
    CsvVersion.shape("failure",content);
    String seconds=reply.getHeaders().getFirst("Retry-After");
    if(wait==0)assertNull(seconds);
    else assertTrue(Long.parseLong(seconds)>=wait && Long.parseLong(seconds)<=wait+60,seconds);
  }

  @Test void aLongOutageIsOneIncidentUntilTheRecovery()throws Exception{
    var csv=runtime(false,null);
    csv.headStatus=503;
    csv.waitHeaders=Map.of();
    var key=arr().add("lot-state").add(csv.scope);
    for(int hour=0;hour<=30;hour++)for(int part=0;part<3;part++)csv.worker(hour*3600L+part*1200L).poll();
    assertFalse(csv.admission().has("stop"));
    assertEquals("EXHAUSTED",str(csv.admission(),"alert"));
    var open=journal().control(key,ObjectNode::deepCopy);
    assertEquals("OPEN",open.at("/incident/state").asText());
    assertEquals(1,open.path("issueDelivery").size());
    csv.headStatus=200;
    // The day of the grant is over in this fixture: the admission ends, and the lot waits for its owners.
    for(int step=0;step<48;step++)csv.worker(120000+step*30L).poll();
    assertTrue(csv.admission().has("done"));
    var closed=journal().control(key,ObjectNode::deepCopy);
    assertEquals("RESOLVED",closed.at("/incident/state").asText());
    assertEquals(open.at("/incident/opened"),closed.at("/incident/opened"));
    assertEquals(List.of("OPEN","RESOLVED"),closed.path("issueDelivery").valueStream()
        .map(entry->entry.at("/event/state").asText()).toList());
  }

  @Test void theSwitchTurnedOffLeavesALotInProgressWhereItIs()throws Exception{
    var csv=runtime(false,null);
    for(int step=0;step<24 && !(csv.committed!=null && csv.lifecycle.state().has("outcome"));step++)csv.worker(0).poll();
    var before=csv.lifecycle.state();
    int effects=csv.lifecycle.effects.size();
    var page=csv.listPage;
    csv.listPage=null;
    for(int second:List.of(30,60,900))csv.worker(second).poll();
    assertEquals(before,csv.lifecycle.state());
    assertEquals(effects,csv.lifecycle.effects.size());
    csv.listPage=page;
    for(int step=0;step<48;step++)csv.worker(1000+step*30L).poll();
    assertTrue(csv.lifecycle.state().path("finished").asBoolean());
  }
}
