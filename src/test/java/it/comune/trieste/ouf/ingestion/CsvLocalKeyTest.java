package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CsvLocalKeyTest {
  private static final Map<String,String> FILES=Map.of("V1","128-01-local.json",
      "V2","128-02-composite.json","V3","128-03-property.json");
  private static byte[] resource(String name){
    String base="/ondata2/"+(name.endsWith(".schema.json")?"":"csv-130/");
    try(var in=CsvLocalKeyTest.class.getResourceAsStream(base+name)){return in.readAllBytes();}
    catch(java.io.IOException e){throw new AssertionError(e);}
  }
  static ObjectNode vector(String id){return (ObjectNode)parse(resource(FILES.get(id)));}
  static ObjectNode candidate(JsonNode r){
    var c=obj();
    c.set("publication",r.required("configuration"));
    for(String k:List.of("mapping","evidence","asset"))c.set(k,r.required(k));
    return c;
  }

  @Test void exactCopies(){
    byte[] bytes=resource("impronte.json");
    assertEquals("sha256:7aabb1cc7a05feab2e8b6ca2ac4688175248d6141369d44295d6697893cb5c02",digest(bytes));
    parse(bytes).properties().forEach(e->assertEquals(e.getValue().asText(),digest(resource(e.getKey())),e.getKey()));
  }

  private static MappingPlan compile(JsonNode r,boolean enabled){
    var c=candidate(r);
    var grant=MappingExchange.grant(c,"2030-01-01T00:00:00Z");
    var archive=MappingAuthority.candidateArchive(c,grant);
    var gateway=new MappingActivation.Gateway(c,str(archive.scope(),"tenant"));
    var execution=PublishedExecutionMapper.map(gateway.mappingPublication(gateway.active).execution());
    assertEquals(List.of(),execution.configuration().get("identityFields"));
    var p=new MappingPlan(c.required("mapping"),archive,execution,enabled);
    MappingInstallation.checkNative(c.required("publication"),p);
    return p;
  }

  @ParameterizedTest @ValueSource(strings={"V1","V2","V3"})
  void bothRevisions(String id){
    var v=vector(id);
    for(String revision:List.of("revision1","revision2")){
      var r=v.required(revision);
      var hashes=r.required("hashes");
      assertEquals(h(candidate(r)),str(hashes,"candidateHash"));
      assertEquals(h(r.required("reviewInput")),str(hashes,"configurationHash"));
      assertEquals(h(r.required("evidence")),str(hashes,"evidenceHash"));
      assertEquals(r.required("model"),r.at("/evidence/model"));
      if(id.equals("V3"))exercise(v,r,compile(r,false));
      else assertEquals("ING_CONTRACT_INVALID",assertThrows(FrozenContractValidator.ContractViolation.class,
          ()->compile(r,false)).getMessage());
      exercise(v,r,compile(r,true));
    }
  }

  static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode messages){
    return measure(bundle,lot,rows,messages,obj());
  }
  private static ObjectNode measure(JsonNode bundle,JsonNode lot,JsonNode rows,JsonNode messages,ObjectNode proof){
    var refs=new LotQuality.Evidence("synthetic:trace","synthetic:measure","synthetic:duplicate","synthetic:raw","synthetic:distinct");
    return LotQuality.measure(bundle,lot,rows,messages,refs,proof);
  }

  private static void patch(ObjectNode doc,JsonNode patch){
    for(var change:patch){
      String path=str(change,"path");
      int slash=path.lastIndexOf('/');
      String key=path.substring(slash+1).replace("~1","/").replace("~0","~");
      var parent=doc.requiredAt(path.substring(0,slash));
      String op=str(change,"op");
      if(parent instanceof ArrayNode a){
        if("remove".equals(op))assertNotNull(a.remove(Integer.parseInt(key)));
        else if("replace".equals(op))a.set(Integer.parseInt(key),change.required("value"));
        else if(key.equals("-"))a.add(change.required("value"));
        else a.insert(Integer.parseInt(key),change.required("value"));
      }else{
        var object=(ObjectNode)parent;
        if(!"add".equals(op))assertTrue(object.has(key),path);
        if("remove".equals(op))object.remove(key);
        else object.set(key,change.required("value"));
      }
    }
  }

  @TestFactory List<DynamicTest> mutations(){
    var tests=new ArrayList<DynamicTest>();
    for(var mutation:parse(resource("mutazioni.json"))){
      String stage=str(mutation,"stage");
      if(!Set.of("row-schema","bundle-schema","plan","values","binding","publication","install","delivery").contains(stage)
          || "raw-open".equals(str(mutation,"id")))continue; // RAW classification belongs to UDP.
      tests.add(DynamicTest.dynamicTest(str(mutation,"id"),()->{
        var v=vector(str(mutation,"vector"));
        patch(v,mutation.required("patch"));
        var r=v.required("revision1");
        var second=v.required("revision2");
        String expected=str(mutation,"expectedCode");
        if(stage.equals("values")){
          var p=compile(r,true);
          var rows=arr();
          for(var raw:v.required("rawRows"))rows.add(new LotCells(p,Map.of()).read(canonical(raw)));
          var proof=obj();
          var out=measure(p.bundle,r.at("/handoffs/0/lot"),rows,arr(),proof);
          assertEquals("BLOCKED",str(out,"status"));
          assertEquals("trim-duplicate".equals(str(mutation,"id"))?1:0,out.path("duplicateRows").asInt());
          assertEquals(expected.equals("KEY_NOT_MINIMAL") || out.path("duplicateRows").asInt()>0?
              "QUALITY_FAILED":"UNUSABLE_IDENTITY",out.at("/blocks/0/code").asText());
          for(var name:p.bundle.at("/groups/0/key"))
            assertEquals(expected,proof.path(name.asText()).at("/keyIssues/all").asText());
          assertTrue(out.findValues("keyIssues").isEmpty());
          return;
        }
        var error=assertThrows(IllegalArgumentException.class,()->{
          switch(stage){
            case "row-schema" -> CsvLocalKey.schema(r.required("model"),true);
            case "bundle-schema" -> CsvLocalKey.schema(r.required("mapping"),false);
            case "plan" -> CsvLocalKey.validatePlan(r.required("model"));
            case "binding" -> CsvLocalKey.verifyBinding(r.required("model"));
            case "install" -> compile(second,true);
            case "publication" -> {
              var original=vector(str(mutation,"vector")).required("revision2");
              MappingInstallation.checkNative(second.required("configuration"),compile(original,true));
            }
            case "delivery" -> CsvLocalKey.verifyMessage(second.required("mapping"),second.required("firstRaw"),
                second.required("asset"),second.at("/handoffs/0"),second.at("/handoffs/0/lot"),
                compile(second,true).access.labels());
            default -> fail(stage);
          }
        });
        if(stage.equals("publication") && str(mutation,"vector").equals("V3")
            && Set.of("policy-duplicate","swapped","geometry-label").contains(str(mutation,"id"))){
          // CSV 130 v2 explicitly preserves the historical Ingestion code for these three V3 cases.
          assertEquals("ROW_EXECUTION_PINS",expected);
          var historical=compile(vector("V3").required("revision2"),false);
          var rejected=assertThrows(IllegalArgumentException.class,
              ()->MappingInstallation.checkNative(second.required("configuration"),historical));
          assertEquals("ING_MAPPING_BUNDLE_INVALID",rejected.getMessage());
          assertEquals(rejected.getMessage(),error.getMessage());
        }else assertEquals(expected,error.getMessage());
      }));
    }
    assertEquals(100,tests.size());
    return tests;
  }

  @Test void enabledReaderKeepsHistoricalApiAndCsv(){
    for(String name:List.of("attesa","liste")){
      var c=MappingExchange.candidate(name);
      var b=c.required("mapping");
      var archive=LotVectors.archive(c.at("/evidence/model"),b);
      var historical=new MappingPlan(b,archive);
      var enabled=new MappingPlan(b,archive,null,true);
      assertFalse(enabled.localKey);
      assertEquals(historical.bundle,enabled.bundle);
      assertEquals(historical.fields,enabled.fields);
      MappingInstallation.checkNative(c.required("publication"),enabled);
    }
  }

  @Test void unprojectedTechnicalEvidenceAndAlternativesAreChecked(){
    for(String fault:List.of("file","alternative","reason","header","policy")){
      var c=candidate(vector("V1").required("revision1"));
      var model=c.withObject("/evidence/model");
      var field=model.withObject("/plan/leaves/0");
      switch(fault){
        case "file" -> model.withObject("/evidence/0").put("detail",h(arr()));
        case "alternative" -> field.withArray("alternatives").addObject().put("reason","unexpected");
        case "reason" -> field.put("reason","\u00a0");
        case "header" -> model.withArray("/source/projection/header").set(0,"titolo");
        case "policy" -> field.remove("policyRef");
      }
      CsvColumnAccessTest.bind(c);
      var archive=MappingAuthority.candidateArchive(c,MappingExchange.grant(c,"2030-01-01T00:00:00Z"));
      assertEquals("CSV_LOCAL_KEY_INVALID",assertThrows(CsvLocalKey.Refusal.class,
          ()->new MappingPlan(c.required("mapping"),archive,null,true)).getMessage(),fault);
    }
  }

  @Test void comparisonAndIdentityAreScoped(){
    var p=compile(vector("V1").path("revision1"),true);
    var scope=p.bundle.path("scope");
    var group=p.bundle.at("/groups/0");
    var tuple=arr().add("007");
    var first=CsvLocalKey.digest(scope,group,tuple);
    assertEquals("sha256:9ddc43f955818e827530eaad822f7a5cdd86071812215cc3acb6014bc473f037",first);
    assertEquals("sha256:6e6045626e37a09a89c706b020210239f1337d28b30d547a4aba238db07e41de",
        CsvLocalKey.digest(((ObjectNode)scope.deepCopy()).put("sourceId","csv-10000000-0000-4000-8000-000000000002"),group,tuple));
    assertNotEquals(first,CsvLocalKey.digest(((ObjectNode)scope.deepCopy()).put("tenant","other"),group,tuple));
    assertNotEquals(first,CsvLocalKey.digest(scope,((ObjectNode)group.deepCopy()).put("classIri","urn:other"),tuple));
    var fields=arr().add("id");
    for(String s:List.of("a  b","A","a","é","e\u0301","\ufeff007","\u001c007"))
      assertEquals(arr().add(s),LotCells.csvGroupKey(obj().put("id","\u0085\u3000"+s+"\u00a0"),fields));
  }

  @Test void onlyActiveGroupNeedsItsTechnicalComponent(){
    var v=vector("V2");
    var r=v.required("revision1");
    var c=candidate(r);
    var groups=c.withArray("/evidence/model/plan/groups");
    var first=(ObjectNode)groups.required(0);
    first.putArray("key").add("numero");
    var other=first.deepCopy().put("id","other");
    other.putArray("key").add("zona");
    groups.add(other);
    first.withArray("when").addObject().put("field","titolo").putArray("in").add("Uno");
    c.withObject("/mapping").set("groups",groups);
    CsvColumnAccessTest.bind(c);
    var p=new MappingPlan(c.required("mapping"),MappingAuthority.candidateArchive(c,
        MappingExchange.grant(c,"2030-01-01T00:00:00Z")),null,true);
    var raw1=obj().put("titolo","Uno").put("numero"," 007 ").putNull("zona");
    var raw2=obj().put("titolo","Due").putNull("numero").put("zona","007");
    var rows=arr();
    for(var raw:List.of(raw1,raw2))rows.add(new LotCells(p,Map.of()).read(canonical(raw)));
    assertEquals(rows.get(0).required("keyHash"),rows.get(1).required("keyHash"));
    var lot=CsvVectors.lot(p);
    var outcome=measure(p.bundle,lot,rows,arr());
    assertEquals(1,outcome.required("duplicateRows").intValue());
    assertTrue(rows.valueStream().noneMatch(row->row.has("block")));
    assertEquals("BLOCKED",str(outcome,"status"));
    assertEquals(1,outcome.at("/measures/0/missing").intValue());
    assertEquals(1,outcome.at("/measures/1/missing").intValue());
    assertEquals("BLOCKED",str(measure(p.bundle,lot,arr().add(rows.get(1)).add(rows.get(0)),arr()),"status"));
    var repeated=((ObjectNode)rows.get(0).deepCopy()).put("keyHash","stale");
    var saved=(ArrayNode)parse(canonical(rows));
    var resumed=measure(p.bundle,lot,saved.add(repeated),arr());
    assertEquals(2,resumed.required("duplicateRows").intValue());
  }

  @Test void mixedTupleKeepsOnlyTheVerifiedProperty(){
    var c=candidate(vector("V2").required("revision1"));
    var v3=vector("V3").required("revision1");
    var semantic=(ObjectNode)v3.at("/model/plan/leaves/0").deepCopy();
    c.withArray("/evidence/model/plan/leaves").set(0,semantic.put("field","zona"));
    var b=c.withObject("/publication");
    var mapping=(ObjectNode)v3.at("/configuration/semanticMapping/propertyMappings/0").deepCopy();
    b.withArray("/semanticMapping/propertyMappings").insert(0,mapping.put("sourceField","zona"));
    for(String path:List.of("/dataAccessPolicies","/extractionProfile/runtime/udp/materialization/properties"))
      b.withArray(path).insert(0,v3.at("/configuration"+path+"/0"));
    CsvColumnAccessTest.bind(c);
    c.withObject("/evidence").set("scope",c.at("/mapping/scope"));
    var p=new MappingPlan(c.required("mapping"),MappingAuthority.candidateArchive(c,
        MappingExchange.grant(c,"2030-01-01T00:00:00Z")),null,true);
    MappingInstallation.checkNative(b,p);
    var row=new LotCells(p,Map.of()).read(canonical(obj().put("zona"," A ").put("numero"," 01 ").put("titolo","Uno")));
    assertEquals(obj().put("zona"," A ").put("titolo","Uno"),row.at("/contributions/0/values"));
    assertEquals(vector("V2").at("/expected/local/0"),row.required("keyHash"));
    b.withObject("/extractionProfile/runtime/udp/resolution").put("canonicalKeyProperty","urn:fixture:prisma:sigla");
    assertEquals("CSV_LOCAL_KEY_RESOLUTION",assertThrows(IllegalArgumentException.class,
        ()->MappingInstallation.checkNative(b,p)).getMessage());
  }

  @ParameterizedTest @ValueSource(strings={"V1","V2","V3"})
  void approvedHandoffBytesAreUnchanged(String id){
    var v=vector(id);
    var r=v.required("revision2");
    assertArrayEquals(canonical(r.required("handoffs")),canonical(exercise(v,r,compile(r,true))));
  }

  private JsonNode exercise(JsonNode v,JsonNode r,MappingPlan p){
    var lot=r.at("/handoffs/0/lot");
    var grant=obj().put("sourceCapability",CsvPublication.CONTENT);
    grant.putObject("listChanges");
    grant.set("fileProof",CsvGrantVectors.file(r.required("model"),p.bundle));
    var gateway=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"){
      @Override byte[] lotCsv(ExecutionBundle b,LotCredentials credentials,String scope){
        var bytes=str(v,"csv").getBytes(StandardCharsets.UTF_8);
        verifyCsv(bytes,bytes.length,(String)b.configuration().get("expectedHash"));
        return bytes;
      }
    };
    var page=MappingInput.page(lot,p,p.execution,grant,null,gateway,null);
    ((ObjectNode)page.position()).put("acquiredAt","2026-01-02T00:01:00Z");
    var rows=arr();
    var messages=arr();
    for(var input:page.records()){
      int i=rows.size();
      var raw=v.required("rawRows").required(i);
      assertEquals(raw,parse(input.original()));
      var row=new LotCells(p,Map.of()).read(input.original()).put("ordinal",i);
      rows.add(row);
      assertEquals(r.at("/asset/rowHashes/"+i).asText(),str(row,"rawHash"));
      assertEquals(r.at("/asset/rowGroups/"+i),row.required("group"));
      var group=p.bundle.at("/groups/0");
      var tuple=LotCells.csvGroupKey(raw,group.required("key"));
      assertEquals(v.at("/expected/tuples/"+i),tuple);
      assertEquals(v.at("/expected/local/"+i).asText(),CsvLocalKey.digest(lot.required("scope"),group,tuple));
      if(p.localKey)assertEquals(v.at("/expected/local/"+i),row.required("keyHash"));
      row.set("position",page.position());
      var part=row.at("/contributions/0");
      var nativeData=LotSource.metadata(lot,row,part,(type,k,bytes,key)->{
        assertEquals(raw,parse(bytes));
        assertEquals("raw:"+k.substring(7),key);
        var ref=UUID.nameUUIDFromBytes(canonical(arr().add(k).add("raw")));
        return obj().put("objectRef","lake://"+ref).put("contentHash",digest(bytes))
            .put("state","VERIFIED").put("durable",true).put("typeCode",type);
      });
      var entry=LotHandoff.build(p,lot,row,part,nativeData);
      assertEquals("handoff:"+nativeData.sourceObjectId().substring(7),entry.idempotencyKey());
      assertEquals(r.required("handoffs").required(i),entry.message());
      for(var cell:row.required("cells")){
        assertEquals(nativeData.lineageId().toString(),str(cell,"lineageId"));
        String f=str(cell,"field");
        if("LOCAL_KEY".equals(p.fields.get(f).at("/target/role").asText()))assertFalse(part.required("values").has(f));
      }
      messages.add(entry.message());
    }
    assertEquals(r.required("handoffs"),messages);
    var first=messages.get(0);
    var firstTuple=v.at("/expected/tuples/0");
    assertEquals(str(r,"L"),CsvLocalKey.digest(lot.required("scope"),p.bundle.at("/groups/0"),firstTuple));
    assertEquals(str(r,"rowRef"),h(arr().add(lot).add(p.source.required("unitProfileRef"))
        .add(first.at("/payload/lotOccurrence/group")).add(0)));
    assertEquals(r.required("K"),first.at("/item/sourceObjectId"));
    var hashes=r.required("hashes");
    assertEquals(str(hashes,"rawHash"),h(r.required("firstRaw")));
    assertEquals(hashes.required("payloadHash"),first.at("/item/payloadHash"));
    assertEquals(hashes.required("contentHash"),first.at("/payload/contentHash"));
    assertEquals(hashes.required("canonicalContentHash"),first.at("/payload/changeRepresentation/canonicalContentHash"));
    for(String field:List.of("planHash","basisHash","profileHash"))
      assertEquals(hashes.required(field),r.at("/model/result/binding/"+field));
    assertEquals(hashes.required("rulesHash"),r.at("/model/result/approval/rulesHash"));
    assertEquals(hashes.required("checksum"),r.at("/configuration/checksum"));
    assertEquals(hashes.required("bundleHash"),p.bundle.required("bundleHash"));
    var manifest=new TreeMap<String,JsonNode>();
    for(var message:messages)manifest.put(str(message.required("item"),"handoffId"),message.required("item"));
    assertEquals(str(r.required("hashes"),"handoffsHash"),h(JSON.valueToTree(manifest.values())));
    assertEquals(p.bundle.at("/model/revision"),lot.required("revision"));
    var out=measure(p.bundle,lot,rows,messages);
    assertEquals("COMPLETE",str(out,"status"));
    assertEquals(r.at("/hashes/handoffsHash"),out.required("handoffsHash"));
    assertTrue(out.required("reviews").isEmpty());
    assertEquals(p.fields.size(),out.required("measures").size());
    for(var metric:out.required("measures")){
      assertEquals(rows.size(),metric.at("/coverage/matchedRows").asInt());
      assertEquals(0,metric.required("missing").asInt());
      String field=str(metric,"field");
      if(CsvLocalKey.technical(p.fields.get(field))){
        int component=p.bundle.at("/groups/0/key").valueStream().map(JsonNode::asText).toList().indexOf(field);
        var counts=new TreeMap<String,Integer>();
        for(var tuple:v.at("/expected/tuples"))counts.merge(h(tuple.required(component)),1,Integer::sum);
        var expected=arr();
        counts.forEach((hash,count)->expected.addObject().put("bucketHash",hash).put("count",count));
        assertEquals(expected,metric.required("distribution"),field);
      }
    }
    return messages;
  }
}
