package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class CodelistV2RuntimeTest {
  static ObjectNode apiFixture(boolean third)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    f.withObject("/published/rule/target").put("node","record");
    if(third)CodelistV3Test.upgrade(f);
    CodelistV2ScaleTest.seal(f);
    return f;
  }

  static void addDescriptions(ObjectNode f){
    var observations=f.withArray("/evidence/observations");
    var first=(ObjectNode)observations.get(0);
    first.withArray("input").addObject().put("field","description").put("original","one");
    var second=first.deepCopy().put("frequency",2);
    second.withObject("/input/1").put("original","two");
    observations.add(second);
    String count=CodelistV2.third(f.get("published"))?"positive":"matched";
    f.withObject("/receipt/distinct").put("total",2).put(count,2);
    f.withObject("/receipt/rows").put("total",3).put(count,3);
    CodelistV2ScaleTest.seal(f);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void receiptCountsWholeInputsButLiveCellsOnlyAcceptRuleFields(boolean third)throws Exception{
    var f=apiFixture(third);
    addDescriptions(f);
    var resolver=CodelistV2Test.verify(f);
    var input=f.at("/evidence/observations/0/input");
    assertThrows(IllegalArgumentException.class,()->resolver.resolve(input));
    assertTrue(resolver.resolve(arr().add(input.get(0))).has("iri"));
    var second=f.withObject("/evidence/observations/1");
    second.put("frequency",3);
    CodelistV2ScaleTest.seal(f);
    assertThrows(IllegalArgumentException.class,()->CodelistV2Test.verify(f));
    second.put("frequency",2).putArray("input").add(input.get(1)).add(input.get(0));
    CodelistV2ScaleTest.seal(f);
    assertThrows(IllegalArgumentException.class,()->CodelistV2Test.verify(f));
    second.withArray("input").addObject().put("field","description").put("original","another");
    CodelistV2ScaleTest.seal(f);
    assertThrows(IllegalArgumentException.class,()->CodelistV2Test.verify(f));
  }

  @Test void v3OmittedAndNullAuxiliaryFieldAreOneTuple()throws Exception{
    var f=apiFixture(true);
    addDescriptions(f);
    f.withArray("/evidence/observations/0/input").remove(1);
    f.withObject("/evidence/observations/1/input/1").putNull("original");
    CodelistV2ScaleTest.seal(f);
    assertThrows(IllegalArgumentException.class,()->CodelistV2Test.verify(f));
    f.withObject("/evidence/observations/1/input/1").put("original","");
    CodelistV2ScaleTest.seal(f);
    CodelistV2Test.verify(f);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void apiMissingProofFollowsProfile(boolean third)throws Exception{
    var f=apiFixture(third);
    checkMissing(f,new CodelistIndexCache(new CodelistV2ScaleTest.Artifacts(f),true));
  }

  static void checkMissing(ObjectNode f,CodelistIndexCache cache){
    boolean third=CodelistV2.third(f.get("published"));
    cache.v2=!third;
    cache.v3=third;
    cache.tenant=str(f.get("receipt"),"tenant");
    var rule=f.at("/published/rule");
    String field=str(rule,"field"),property=str(rule.get("target"),"propertyIri");
    var leaf=Map.of("sourceField",field,"targetPropertyIri",property,"transform","VALUE_MAP_V2",
        "valueMapRef",str(rule,"valueMapRef"),"codelist",f.get("published"),"descriptor",pin(rule));
    var config=Map.<String,Object>of("propertyMappings",List.of(leaf),"expectedFieldNames",List.of(field),
        "publishedBundle",Map.of("extensions",List.of(third?CodelistV3.PROFILE:CodelistV2.PROFILE)));
    var mapping=new ConfiguredValueMapping(config,ValuePins.EMPTY,List.of(),cache,str(f.get("receipt"),"sourceId"));
    assertTrue(mapping.resolve(Map.of(),null,new HashMap<>(),true).isEmpty());
    var absent=mapping.resolve(Map.of(),null,new HashMap<>(),false);
    assertEquals(third?1:0,absent.size());
    if(third){
      var proof=(JsonNode)absent.get(property);
      CodelistV2.schema("value",proof);
      assertEquals("FIELD_MISSING",str(proof,"reason"));
      assertTrue(proof.required("originals").isEmpty());
    }
    for(boolean partial:List.of(false,true))for(String original:Arrays.asList(null,"")){
      var raw=Collections.singletonMap(field,original);
      var mapped=mapping.apply(raw,1);
      var proofs=mapping.resolve(raw,null,mapped,partial);
      assertEquals(partial && !third,mapped.containsKey(property));
      assertTrue(mapped.get(property)==null);
      assertEquals(third?1:0,proofs.size());
      if(third){
        var proof=(JsonNode)proofs.get(property);
        CodelistV2.schema("value",proof);
        assertEquals("FIELD_MISSING",str(proof,"reason"));
        assertFalse(proof.has("iri"));
        assertTrue(proof.at("/originals/0/original").equals(JSON.valueToTree(original)));
      }
    }
  }

  static ObjectNode pin(JsonNode rule){
    String vocabulary=str(rule.required("target"),"schemeIri")+"@"+str(rule,"publicationSetId");
    var pin=obj().put("targetVocabulary",vocabulary).put("valueMapRef",str(rule,"valueMapRef"));
    pin.set("revisionId",rule.required("revisionId"));
    var def=pin.putObject("definition").put("kind","INDEX_REF").put("targetVocabulary",vocabulary);
    for(String k:List.of("indexRef","indexHash"))def.set(k,rule.get(k));
    return pin.put("definitionSha256",h(def).substring(7));
  }

  @Test void checkRejectsBeforeReadingArtifacts()throws Exception{
    var candidate=CodelistExchangeTest.fixture("CHECK_I").at("/request/body").<ObjectNode>deepCopy();
    var fixture=CodelistV2ScaleTest.synthetic(2);
    for(var path:List.of("/mapping/include/1/codelist","/evidence/model/plan/leaves/1/codelist"))
      candidate.withObject(path).setAll((ObjectNode)fixture.get("published"));
    for(var path:List.of("/publication","/evidence"))candidate.withObject(path).putArray("extensions").add(CodelistV2.PROFILE);
    var installation=mock(MappingInstallation.class);
    installation.bulk=LotBulkSettings.OFF;
    var api=new MappingApi(installation,null);
    var http=CodelistExchangeTest.http("CHECK_I");
    http.setContent(canonical(candidate));
    var rejected=assertThrows(CodelistExchange.Refusal.class,()->api.compatibility(http));
    assertEquals(CodelistV2.UNSUPPORTED,api.refused(rejected,http).getBody().get("code"));
    verify(installation,never()).compatibility(any(),any());
    assertTrue(CodelistV2Exchange.check(candidate,true));
    CodelistV2Exchange.request("CHECK_I",candidate,List.of());
    candidate.withObject("/evidence").putArray("extensions").add(CodelistResolver.PROFILE);
    assertThrows(CodelistExchange.Refusal.class,()->CodelistV2Exchange.check(candidate,true));
    CodelistExchange.validate("check",CodelistExchangeTest.fixture("CHECK_I").at("/request/body"));
  }

  @Test void verticalAndMissingPageUseTheSameVerifiedArtifacts()throws Exception{
    var fixture=CodelistV2ScaleTest.synthetic(3);
    var rule=fixture.withObject("/published/rule");
    rule.withObject("/target").put("node","record");
    CodelistV2ScaleTest.seal(fixture);
    var stored=new HashMap<String,byte[]>();
    for(var artifact:List.of(fixture.get("receipt"),fixture.get("evidence"),without(fixture.get("manifest"),"indexHash")))
      stored.put(h(artifact),canonical(artifact));
    var db=mock(org.springframework.jdbc.core.JdbcTemplate.class);
    doAnswer(call->{
      var bytes=stored.get((String)call.getArgument(4));
      return bytes==null?List.of():List.of(bytes);
    }).when(db).query(contains("select content from"),any(org.springframework.jdbc.core.RowMapper.class),
        anyString(),anyString(),anyString());
    var cache=new CodelistIndexCache(db,true);
    cache.tenant=str(fixture.get("receipt"),"tenant");
    String source=str(fixture.get("receipt"),"sourceId");
    String field=str(rule,"field").replaceFirst("^/","");
    String property=str(rule.get("target"),"propertyIri");
    var leaf=Map.of("sourceField",field,"targetPropertyIri",property,"transform","VALUE_MAP_V2",
        "valueMapRef",str(rule,"valueMapRef"),"codelist",fixture.get("published"),"descriptor",pin(rule));
    var config=Map.<String,Object>of("propertyMappings",List.of(leaf),
        "publishedBundle",Map.of("extensions",List.of(CodelistV2.PROFILE)),"expectedFieldNames",List.of(field));
    java.util.function.Supplier<ConfiguredValueMapping> compile=()->
        new ConfiguredValueMapping(config,ValuePins.EMPTY,List.of(),cache,source);
    assertThrows(CodelistExchange.Refusal.class,compile::get);
    verifyNoInteractions(db);
    cache.v2=true;
    assertThrows(LotRuntime.Transient.class,compile::get);
    var page=fixture.at("/pages/0");
    stored.put(h(page),canonical(page));
    var mapping=compile.get();
    for(boolean delta:List.of(true,false)){
      for(boolean known:List.of(true,false)){
        var raw=Map.of(field,known?page.at("/concepts/2/notations/0").asText():"unknown-synthetic");
        var mapped=mapping.apply(raw,1);
        var proofs=mapping.resolve(raw,null,mapped,delta);
        assertEquals(known?1:0,mapped.size());
        assertEquals(1,proofs.size());
        var proof=(JsonNode)proofs.get(property);
        CodelistV2.schema("value",proof);
        assertEquals(known,proof.has("iri"));
        var content=CodelistValue.content(JSON.valueToTree(mapped),JSON.valueToTree(proofs));
        var delivery=canonical(content);
        assertTrue(parse(CodelistValue.curated(mapped,proofs,delivery)).equals(JSON.valueToTree(mapped)));
        assertSame(delivery,CodelistValue.curated(mapped,null,delivery));
        assertTrue(proof.at("/originals/0/original").textValue().equals(raw.get(field)));
      }
    }
    assertTrue(mapping.resolve(Map.of(),null,new HashMap<>(),true).isEmpty());
    for(var empty:List.of(Collections.singletonMap(field,(String)null),Map.of(field,""),Map.<String,String>of()))
      assertTrue(mapping.resolve(empty,null,new HashMap<>(),false).isEmpty());
  }

  @Test void duplicateInputAndUnauthorizedStableIdentityFailClosed()throws Exception{
    var f=CodelistV2Test.read("index.json").setAll(CodelistV2Test.read("vectors/10-time.json"));
    var index=new CodelistV2Index(f.get("manifest"),(i,d)->f.get("pages").get(i),Long.MAX_VALUE);
    assertThrows(IllegalArgumentException.class,()->new CodelistV2(f.get("published"),f.get("receipt"),f.get("evidence"),index,false));
    var resolver=CodelistV2Test.verify(f);
    var pair=f.at("/cases/0/input/0");
    var duplicate=arr().add(pair).add(without(pair,"original").putNull("original"));
    assertThrows(IllegalArgumentException.class,()->resolver.resolve(duplicate));
    assertThrows(IllegalArgumentException.class,()->resolver.resolve(arr().add(without(pair,"original").put("original",1))));
  }

  @Test void indexIntegrityAndByteEviction()throws Exception{
    var f=CodelistV2ScaleTest.synthetic(257);
    var m=f.withObject("/manifest");
    var pages=f.get("pages");
    var cache=new CodelistV2Cache();
    var index=new CodelistV2Index(m,(i,d)->pages.get(i),Long.MAX_VALUE);
    long limit=index.bytes();
    assertThrows(LotRuntime.Transient.class,()->cache.get("t","s",str(m,"indexHash"),limit-1,()->index));
    assertEquals(0,cache.bytes());
    cache.get("t","s",str(m,"indexHash"),limit,()->index);
    var small=CodelistV2ScaleTest.synthetic(1);
    var next=cache.get("t","s",str(small.get("manifest"),"indexHash"),limit,()->
        new CodelistV2Index(small.get("manifest"),(i,d)->small.get("pages").get(i),limit));
    assertEquals(next.bytes(),cache.bytes());
    var request=obj().put("ordinal",1);
    request.putArray("extensions").add(CodelistV2.PROFILE);
    for(String k:List.of("indexRef","indexHash"))request.set(k,m.get(k));
    for(String kind:List.of("receipt","evidence")){
      var context=f.at("/evidence/context");
      var artifact=obj().put("kind",kind).put("digest",h(f.get(kind)));
      for(String k:List.of("tenant","sourceId","generation"))artifact.set(k,context.get(k));
      artifact.putArray("extensions").add(CodelistV2.PROFILE);
      CodelistV2Exchange.request("ARTIFACT_I_"+kind,artifact,List.of());
      var reply=obj().put("kind",kind).put("digest",h(f.get(kind)));
      reply.set("content",f.get(kind));
      CodelistSemanticClient.verifiedV2("ARTIFACT_I_"+kind,artifact,reply,h(f.get(kind)),null);
    }
    CodelistV2Exchange.request("PAGE_I",request,List.of());
    CodelistV2Exchange.request("MANIFEST_I",request.deepCopy().put("ordinal",-1),List.of());
    CodelistSemanticClient.verifiedV2("PAGE_I",request,pages.get(1),str(m.at("/pages/1"),"pageHash"),m);
    assertThrows(IllegalArgumentException.class,()->CodelistV2Index.checkPage(m,1,null));
    assertThrows(IllegalArgumentException.class,()->CodelistV2Index.checkPage(m,1,pages.get(0)));
    for(String fault:List.of("order","counts","snapshot","anomalies")){
      var changed=f.deepCopy();
      var manifest=changed.withObject("/manifest");
      switch(fault){
        case "order" -> {
          changed.withObject("/pages/1/concepts/0").set("iri",pages.at("/0/concepts/0/iri"));
          manifest.withObject("/pages/1").put("pageHash",h(changed.at("/pages/1")));
        }
        case "counts" -> manifest.put("conceptCount",256);
        case "snapshot" -> manifest.put("snapshotHash",h(arr()));
        case "anomalies" -> manifest.withObject("/anomalies").put("multiplePositive",1);
      }
      manifest.put("indexHash",h(without(manifest,"indexHash")));
      assertThrows(IllegalArgumentException.class,()->new CodelistV2Index(manifest,(i,d)->changed.get("pages").get(i),limit*2));
    }
  }

  @Test void verifiedResolversShareOneByteBudgetAndBindEvidence()throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    var pub=f.withObject("/published");
    var original=pub.deepCopy();
    var receipt=f.withObject("/receipt");
    var pin=pin(pub.get("rule"));
    var db=new CodelistV2ScaleTest.Artifacts(f);
    var cache=new CodelistIndexCache(db,true);
    cache.v2=true;
    cache.byteLimit=0;
    for(var doc:List.of(f.get("manifest"),f.at("/pages/0"),pub,pin,receipt,f.get("evidence")))
      cache.byteLimit+=canonical(doc).length;
    java.util.function.Function<JsonNode,CodelistV2> compile=p->cache.compileV2(str(receipt,"tenant"),
        str(receipt,"sourceId"),p,pin,null,null);
    var first=compile.apply(original);
    assertSame(first,compile.apply(original.deepCopy()));
    assertEquals(4,db.reads);
    f.withObject("/evidence/observations/0").put("frequency",2);
    receipt.withObject("/rows").put("matched",2).put("total",2);
    CodelistV2ScaleTest.seal(f);
    db.stored.put(h(receipt),canonical(receipt));
    assertThrows(LotRuntime.Transient.class,()->compile.apply(pub));
    db.stored.put(h(f.get("evidence")),canonical(f.get("evidence")));
    var second=compile.apply(pub);
    assertNotSame(first,second);
    assertSame(second,compile.apply(pub));
    assertEquals(8,db.reads);
    assertNotSame(first,compile.apply(original));
    assertEquals(10,db.reads);
  }

  @Test void terminalNodeOnlyAndUnknownRemainsPrivate()throws Exception{
    var f=CodelistV2ScaleTest.synthetic(3);
    var b=LotVectors.fixture("esempi/bundle-attesa").<ObjectNode>deepCopy();
    var model=LotVectors.fixture("casi-riferimento/attesa").at("/model").<ObjectNode>deepCopy();
    var leaf=b.withObject("/include/1");
    var original=model.withObject("/plan/leaves/1");
    var rule=f.withObject("/published/rule");
    String node=str(b.at("/nodes/0"),"id"),field=str(leaf,"field");
    String property=str(leaf.get("target"),"propertyIri");
    leaf.withObject("/target").put("node",node);
    original.set("target",leaf.get("target"));
    rule.withObject("/target").put("propertyIri",property).put("node",node);
    rule.put("field",field);
    rule.withObject("/routes/0").put("field",field);
    f.withObject("/receipt").put("field",field);
    f.withObject("/evidence/observations/0/input/0").put("field",field);
    String publication=str(model.get("catalog"),"publicationSetId");
    String ref="urn:synthetic:map@"+publication;
    rule.put("publicationSetId",publication).put("valueMapRef",ref);
    var m=f.withObject("/manifest").put("publicationSetId",publication);
    m.put("indexHash",h(without(m,"indexHash")));
    rule.set("indexHash",m.get("indexHash"));
    f.withObject("/receipt").set("indexHash",m.get("indexHash"));
    CodelistV2ScaleTest.seal(f);
    var resolver=CodelistV2Test.verify(f);
    var pub=f.withObject("/published");
    var evidence=model.get("evidence").valueStream().filter(e->has(original.get("evidenceRefs"),e.get("id"))).findFirst().orElseThrow();
    original.put("valueMapRef",ref).set("codelist",pub.deepCopy().put("evidenceRef",str(evidence,"ref")));
    model.withObject("/plan").putArray("valueMaps").add(pin(rule));
    b.set("valueMaps",model.at("/plan/valueMaps"));
    String decision=UUID.randomUUID().toString();
    var binding=model.withObject("/result/binding").put("planHash",h(model.get("plan")))
        .put("basisHash",h(without(model,"result")));
    var approval=model.withObject("/result/approval").put("receiptRef","ths:row-model:"+decision)
        .put("basisHash",str(binding,"basisHash"));
    b.withObject("/model").set("binding",binding);
    b.withObject("/model").set("approval",approval);
    leaf.put("valueMapRef",ref).set("codelist",pub.deepCopy());
    leaf.withObject("/codelist").set("approval",approval.deepCopy().put("decision","APPROVE").put("decisionId",decision));
    b.put("bundleHash",h(without(b,"bundleHash")));
    var cache=spy(new CodelistIndexCache(null,true));
    cache.v2=true;
    doReturn(resolver).when(cache).compileV2(anyString(),anyString(),any(),any(),any(),any());
    var plan=new MappingPlan(b,LotVectors.archive(model,b),null,false,cache);
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    for(String value:Arrays.asList(null,"")){
      var raw=LotVectors.fixture("lotto-sintetico").at("/records/0").<ObjectNode>deepCopy();
      raw.put(field.substring(1),value);
      var cell=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,0),true).at("/cells/1");
      assertTrue(cell.has("warnings") && cell.get("warnings").isEmpty() && !cell.has("comparison") && !cell.has("resolution"));
    }
    for(boolean known:List.of(true,false)){
      var raw=LotVectors.fixture("lotto-sintetico").at("/records/0").<ObjectNode>deepCopy();
      String value=known?f.at("/pages/0/concepts/2/notations/0").textValue():"unknown-synthetic";
      raw.put(field.substring(1),value);
      var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,0),true).put("ordinal",0).put("page",0).put("offset",0);
      row.set("position",MappingExchange.position(plan,lot));
      int proofs=0,links=0;
      for(var part:row.path("contributions")){
        var entry=LotHandoff.build(plan,lot,row,part,MappingExchange.metadata(lot,row,part));
        var payload=entry.message().required("payload");
        if(payload.get("canonicalPayload").has(property))links++;
        if(!payload.has("codeResolutions"))continue;
        proofs++;
        assertTrue(node.equals(part.at("/projection/node").textValue()));
        var proof=payload.get("codeResolutions").required(property);
        assertTrue(proof.equals(resolver.resolve(k->JSON.valueToTree(value))));
        if(!known)assertTrue(proof.has("reason") && proof.has("ruleVersion") && !proof.has("iri"));
      }
      assertEquals(1,proofs);
      assertEquals(known?1:0,links);
    }
  }
}
