package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class CsvColumnAccessTest {
  private static final String POLICY="urn:ouf:csv:access:v1";
  private static final String MATERIAL="/extractionProfile/runtime/udp/materialization";
  private static final String PROPS=MATERIAL+"/properties";

  private static void classify(ObjectNode leaf,boolean open){
    leaf.put("policyRef",POLICY).put("dataAccessLabel",open?"OPEN":"RESTRICTED")
        .put("accessReason",open?"Apertura esplicita in THS.":"Riservata per difetto.");
  }

  // Rebind after each change so a stale digest cannot mask a classification error.
  private static ObjectNode classified(ObjectNode c,String... opened){
    var model=c.withObject("/evidence/model");
    var plan=model.withObject("/plan");
    plan.withObject("/roots").put("dataset","http://www.w3.org/ns/dcat#Dataset");
    var mapping=c.withObject("/mapping");
    mapping.set("roots",plan.required("roots"));
    var pub=c.withObject("/publication");
    var policies=pub.putArray("dataAccessPolicies");
    var material=(ObjectNode)CsvLocalKeyTest.vector("V3").at("/revision1/configuration"+MATERIAL).deepCopy();
    var template=material.required("properties").required(0);
    material.put("policyRef",str(mapping,"authorityPolicyRef"));
    pub.withObject("/extractionProfile/runtime/udp").set("materialization",material);
    var properties=material.putArray("properties");
    var names=Set.of(opened);
    for(var leaf:plan.required("leaves")){
      classify((ObjectNode)leaf,names.contains(str(leaf,"field")));
      if("EXCLUDE".equals(str(leaf,"action")))continue;
      if("LIST".equals(leaf.at("/nativeList/kind").textValue()))
        ((ObjectNode)leaf.required("target")).put("propertyIri","http://purl.org/dc/terms/identifier");
      String iri=str(leaf.required("target"),"propertyIri"),label=str(leaf,"dataAccessLabel");
      policies.addObject().put("scope","PROPERTY").put("target",iri).put("label",label);
      ObjectNode property=template.deepCopy();
      properties.add(property);
      property.put("propertyIri",iri).put("sourceField",iri).put("accessLabel",label)
          .putArray("authorityOrder").add(str(mapping.required("scope"),"sourceId"));
    }
    bind(c);
    return c;
  }

  static void bind(ObjectNode c){
    var model=c.withObject("/evidence/model");
    var mapping=c.withObject("/mapping");
    var include=mapping.putArray("include");
    for(var leaf:model.at("/plan/leaves")){
      if(!"INCLUDE".equals(str(leaf,"action")))continue;
      ObjectNode executable=leaf.deepCopy();
      executable.putArray("alternatives");
      include.add(executable);
    }
    String basis=h(without(model,"result"));
    model.withObject("/result/binding").put("planHash",h(model.required("plan"))).put("basisHash",basis);
    model.withObject("/result/approval").put("basisHash",basis);
    for(String k:List.of("binding","approval"))mapping.withObject("/model").set(k,model.at("/result/"+k));
    seal(c);
  }

  static void seal(ObjectNode c){
    var pub=c.withObject("/publication");
    var mapping=c.withObject("/mapping");
    if(pub.has("bundleId")){
      pub.put("checksum",h(without(pub,"checksum")));
      mapping.withObject("/scope").put("bundleRef",str(pub,"bundleId")+":"+str(pub,"bundleVersion")+":"+str(pub,"checksum"));
      c.withObject("/evidence").set("scope",mapping.required("scope"));
    }
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    c.withObject("/evidence").set("bundleHash",mapping.required("bundleHash"));
  }

  private static MappingPlan check(ObjectNode c){
    var b=c.required("mapping");
    var p=new MappingPlan(b,LotVectors.archive(c.at("/evidence/model"),b));
    MappingInstallation.checkNative(c.required("publication"),p);
    return p;
  }
  private static ObjectNode sample(String... open){
    return classified(MappingExchange.candidate("esclusione"),open);
  }
  private static void refused(ObjectNode c){
    assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,()->check(c)).getMessage());
  }

  @Test void contract129BeforeDatasetOverride(){
    for(boolean mixed:List.of(false,true)){
      var c=mixed?sample("titolo"):sample();
      var model=c.withObject("/evidence/model").put("revision",mixed?2:1);
      model.withObject("/plan/roots").put("dataset","urn:ns:dcat:Dataset");
      assertEquals("sha256:b48a88b339fb9df8481c3bd35834ee7626735b8905dbcb8007e912656739bf30",h(model.required("source")));
      assertEquals(mixed?"sha256:ddb294e47ee81a9a54a39cb4840a2b60480ff48ef7f772976965a2d524871441":
          "sha256:ca45c0a0979b7d856453be22d7895828f3de47cdc99302aaf5d27e2a3571c7b9",h(model.required("plan")));
      assertEquals(mixed?"sha256:48107e16a2c5287532fd2135b563a9767726f0be789483ad1f5f13a704c12124":
          "sha256:6bdfb36a9cea1e1747dc04a34393ad78c226865e46dbb57a4a976a6b47f83b29",h(without(model,"result")));
    }
  }

  private static JsonNode handoff(MappingPlan p,String... labels){
    var lot=CsvVectors.lot(p);
    var raw=obj().put("sigla","M01").put("titolo","Luce");
    var row=new LotCells(p,Map.of()).read(canonical(raw)).put("ordinal",0);
    var pos=MappingExchange.position(p,lot);
    row.set("position",pos);
    var ids=pos.putArray("labels");
    for(String label:labels)ids.addObject().put("labelId",label);
    var part=row.at("/contributions/0");
    var metadata=LotSource.metadata(lot,row,part,(type,id,data,key)->{
      assertEquals(raw,parse(data));
      return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(data)).put("contentHash",digest(data))
          .put("state","VERIFIED").put("durable",true).put("typeCode",type);
    });
    var payload=LotHandoff.build(p,lot,row,part,metadata).message().required("payload");
    assertEquals(ids,payload.required("dataAccessLabels"));
    return payload.required("canonicalPayload");
  }

  @Test void projectionRawAndOrderedHandoff(){
    var c=sample("titolo");
    var p=check(c);
    assertEquals(List.of("sigla","titolo"),List.copyOf(p.fields.keySet()));
    byte[] csv=LotVectors.fixture("casi-riferimento/esclusione").at("/input/csv").textValue()
        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var page=CsvLotTest.page(p,csv,";",null);
    assertEquals(obj().put("sigla","M01").put("titolo","Luce"),parse(page.records().getFirst().original()));
    assertEquals(obj().put("urn:fixture:prisma:sigla","M01").put("urn:fixture:prisma:titolo","Luce"),
        handoff(p,"RESTRICTED","OPEN"));
    assertThrows(IllegalArgumentException.class,()->handoff(p,"OPEN","RESTRICTED"));
    assertThrows(IllegalArgumentException.class,()->handoff(p,"OPEN"));
    assertThrows(IllegalArgumentException.class,()->handoff(p,"RESTRICTED","OPEN","ANONYMOUS"));
    var rules=c.withArray("/publication/dataAccessPolicies");
    rules.add(rules.remove(0));
    handoff(check(c),"OPEN","RESTRICTED");
    handoff(check(sample()),"RESTRICTED");
    handoff(check(sample("sigla","titolo")),"OPEN");
  }

  @Test void noSwapsDuplicatesOmissionsOrExtraTargets(){
    for(String path:List.of("/dataAccessPolicies",PROPS)){
      String label=path.equals(PROPS)?"accessLabel":"label";
      String target=path.equals(PROPS)?"propertyIri":"target";
      var mixed=sample("titolo");
      mixed.withObject("/publication"+path+"/0").put(label,"OPEN");
      mixed.withObject("/publication"+path+"/1").put(label,"RESTRICTED");
      refused(mixed);
      var c=sample("sigla","titolo");
      var entries=c.withArray("/publication"+path);
      entries.add(entries.get(0).deepCopy());
      refused(c);
      ((ObjectNode)entries.get(2)).put(target,"urn:extra");
      refused(c);
      entries.remove(2);
      entries.remove(1);
      refused(c);
    }
    var c=sample("titolo");
    c.withObject("/publication"+PROPS+"/1").put("sourceField","urn:fixture:prisma:sigla");
    refused(c);
    c=sample("titolo");
    classify(c.withObject("/mapping/include/0"),true);
    seal(c);
    refused(c);
  }

  @Test void completePolicyIncludesExcludedLeavesAndChecksReasons(){
    for(String bad:List.of("ANONYMOUS","PERSONAL","SENSITIVE","OPEN","missing","unknown","reason")){
      var c=sample("sigla","titolo");
      var excluded=c.withObject("/evidence/model/plan/leaves/2");
      switch(bad){
        case "missing" -> excluded.remove("policyRef");
        case "unknown" -> excluded.put("policyRef","urn:other");
        case "reason" -> excluded.put("accessReason","other");
        case "OPEN" -> classify(excluded,true);
        default -> excluded.put("dataAccessLabel",bad);
      }
      bind(c);
      refused(c);
    }
    var api=classified(MappingExchange.candidate("attesa"));
    assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,()->
        new MappingPlan(api.required("mapping"),LotVectors.archive(api.at("/evidence/model"),api.required("mapping"))))
        .getMessage());
    var legacy=MappingExchange.candidate("esclusione");
    legacy.withObject("/evidence/model/plan/leaves/0").put("dataAccessLabel","RESTRICTED").put("policyRef","urn:other");
    bind(legacy);
    refused(legacy);
    legacy.withObject("/evidence/model/plan/leaves/0").put("dataAccessLabel","ANONYMOUS");
    legacy.withArray("/publication/dataAccessPolicies").addObject().put("label","ANONYMOUS");
    bind(legacy);
    handoff(check(legacy),"ANONYMOUS","OPEN");
    check(MappingExchange.candidate("esclusione"));
  }

  enum Access { RESTRICTED, MIXED, OPEN }

  static ObjectNode nativeCsv(Access access){
    var revision=CsvLocalKeyTest.vector("V3").required(access==Access.RESTRICTED?"revision1":"revision2");
    var c=CsvLocalKeyTest.candidate(revision);
    assertNative(c);
    if(access==Access.OPEN){
      classify(c.withObject("/evidence/model/plan/leaves/0"),true);
      c.withObject("/publication/dataAccessPolicies/0").put("label","OPEN");
      c.withObject("/publication"+PROPS+"/0").put("accessLabel","OPEN");
      bindV3(c);
    }
    check(c);
    return c;
  }

  private static void bindV3(ObjectNode c){
    bind(c);
    var model=c.withObject("/evidence/model");
    var review=CsvLocalKeyTest.vector("V3").withObject("/revision"+model.required("revision").asInt()+"/reviewInput");
    var attested=model.deepCopy();
    attested.withObject("/result").remove("approval");
    review.set("model",attested);
    var hash=h(review);
    for(String path:List.of("/publication","/mapping","/evidence","/evidence/thsApproval","/evidence/nativeDecision"))
      c.withObject(path).put("configurationHash",hash);
    seal(c);
  }

  private static void assertNative(ObjectNode c){
    var material=c.at("/publication"+MATERIAL);
    assertEquals(arr(),material.path("bitemporalProperties"));
    for(var property:material.required("properties"))
      assertTrue(java.net.URI.create(str(property,"datatype")).isAbsolute());
  }

  @Test void laterPolicyMarkerPreventsLegacyFallback(){
    var c=nativeCsv(Access.OPEN);
    c.withObject("/evidence/model/plan/leaves/0").remove("policyRef");
    bindV3(c);
    refused(c);
  }

  @Test void includedOpenRequiresExactReason(){
    var c=nativeCsv(Access.OPEN);
    c.withObject("/evidence/model/plan/leaves/0").put("accessReason","Apertura esplicita in THS");
    bindV3(c);
    refused(c);
  }

  @Test void openDerivedValueRequiresOpenInputs(){
    refused(classified(MappingExchange.candidate("liste"),"voce"));
    check(classified(MappingExchange.candidate("liste"),"lista","voce"));
  }

  @Test void listIdentifierOnlyAllowsTheAliasOnTheFrozenExample(){
    var historical=MappingExchange.candidate("liste");
    check(historical);
    for(String iri:List.of("urn:ns:dcterms:identifier","urn:other","http://purl.org/dc/terms/identifier")){
      var c=historical.deepCopy();
      var list=c.withObject("/evidence/model/plan/leaves/1");
      list.put("reason","Lista locale confermata.");
      list.withObject("/target").put("propertyIri",iri);
      bind(c);
      var b=c.required("mapping");
      var archive=LotVectors.archive(c.at("/evidence/model"),b);
      for(boolean enabled:List.of(false,true)){
        if(iri.startsWith("http://"))assertDoesNotThrow(()->new MappingPlan(b,archive,null,enabled));
        else assertThrows(IllegalArgumentException.class,()->new MappingPlan(b,archive,null,enabled));
      }
    }
  }

  private static ObjectNode point(Access access){
    var c=nativeCsv(access);
    var leaf=c.withObject("/evidence/model/plan/leaves/1");
    leaf.withArray("dependsOn").add("id_sede");
    var point=leaf.putObject("constructor").put("constructorId","POINT_FROM_LAT_LON_V1");
    point.putObject("params");
    var inputs=point.putArray("inputs");
    inputs.addObject().put("role","lat").put("fieldName","titolo").put("reader","DECIMAL_DOT_V1");
    inputs.addObject().put("role","lon").put("fieldName","id_sede").put("reader","DECIMAL_DOT_V1");
    var property=c.withObject("/publication"+PROPS+"/1").put("datatype","http://www.opengis.net/ont/geosparql#geoJSONLiteral");
    c.withObject("/publication/extractionProfile/runtime/udp/spatial/geometry")
        .put("sourceField",str(property,"propertyIri")).put("accessLabel",str(property,"accessLabel"));
    bindV3(c);
    assertNative(c);
    assertEquals(List.of("http://www.w3.org/2001/XMLSchema#string","http://www.opengis.net/ont/geosparql#geoJSONLiteral"),
        List.of(str(c.at("/publication"+PROPS+"/0"),"datatype"),str(property,"datatype")));
    return c;
  }

  @Test void pointRequiresBothCoordinatesToBeOpen(){
    refused(point(Access.MIXED));
    check(point(Access.OPEN));
  }

  @Test void geometryMatchesRestrictedProperty(){
    var c=point(Access.RESTRICTED);
    check(c);
    var geometry=c.withObject("/publication/extractionProfile/runtime/udp/spatial/geometry");
    geometry.put("accessLabel","OPEN");
    seal(c);
    refused(c);
    geometry.put("accessLabel","RESTRICTED").put("sourceField","urn:fixture:prisma:sigla");
    seal(c);
    refused(c);
  }

  static ObjectNode linked(boolean key,boolean columns,boolean choice){
    var c=nativeCsv(Access.OPEN);
    var example=LotVectors.fixture("esempi/bundle-attesa");
    var mapping=c.withObject("/mapping");
    mapping.set("nodes",example.required("nodes"));
    for(var projection:example.required("projections"))
      if("ente".equals(str(projection,"node")))mapping.withArray("projections").add(projection);
    c.withObject("/evidence/model/plan").set("nodes",example.required("nodes"));
    c.withObject("/evidence/model/plan/leaves/1/target").put("node","ente");
    for(int i=0;i<2;i++){
      boolean open=i==0?key:columns;
      classify(c.withObject("/evidence/model/plan/leaves/"+i),open);
      c.withObject("/publication/dataAccessPolicies/"+i).put("label",open?"OPEN":"RESTRICTED");
      c.withObject("/publication"+PROPS+"/"+i).put("accessLabel",open?"OPEN":"RESTRICTED");
    }
    if(choice){
      mapping.put("openLinksV1",true);
      c.withObject("/evidence/thsApproval").put("openLinksV1",true);
    }
    c.withArray("/publication/dataAccessPolicies").addObject().put("scope","RELATIONSHIP")
        .put("target","urn:fixture:prisma:gestitoDa").put("label",key&&columns&&choice?"OPEN":"RESTRICTED");
    bindV3(c);
    return c;
  }

  private static MappingPlan verified(ObjectNode c){
    var archive=MappingAuthority.candidateArchive(c,MappingExchange.grant(c,"2030-01-01T00:00:00Z"));
    var p=new MappingPlan(c.required("mapping"),archive,null,true,null,true);
    MappingInstallation.checkNative(c.required("publication"),p);
    return p;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={0,1,2,3,4,5,6,7})
  void relationshipMatrix(int mask){
    var c=linked((mask&4)!=0,(mask&2)!=0,(mask&1)!=0);
    var p=verified(c);
    var labels=p.access.labels();
    assertEquals(mask!=7,labels.findValuesAsText("labelId").contains("RESTRICTED"));
    p.access.handoff(p,labels);
    assertThrows(IllegalArgumentException.class,()->p.access.handoff(p,arr()));
    c.withObject("/publication/dataAccessPolicies/2").put("label",mask==7?"RESTRICTED":"OPEN");
    seal(c);
    assertThrows(IllegalArgumentException.class,()->verified(c));
    c.withArray("/publication/dataAccessPolicies").remove(2);
    seal(c);
    assertThrows(IllegalArgumentException.class,()->verified(c));
  }

  // The row reaches the column through an object that has no column of its own.
  static ObjectNode chained(boolean columns){
    var c=linked(true,columns,true);
    ObjectNode last=c.at("/mapping/nodes/0").deepCopy();
    last.put("id","sede").put("parent","ente");
    last.withObject("/path/0").put("propertyIri","urn:fixture:prisma:haSede").put("classIri","urn:fixture:prisma:Sede");
    var nodes=arr().add(c.at("/mapping/nodes/0")).add(last);
    c.withObject("/mapping").set("nodes",nodes);
    c.withObject("/evidence/model/plan").set("nodes",nodes.deepCopy());
    c.withObject("/evidence/model/plan/leaves/1/target").put("node","sede");
    var projections=c.withObject("/mapping").withArray("projections");
    ObjectNode projection=projections.get(projections.size()-1).deepCopy();
    projections.add(projection.put("node","sede").put("typeCode","sede1").put("classIri","urn:fixture:prisma:Sede"));
    c.withArray("/publication/dataAccessPolicies").addObject().put("scope","RELATIONSHIP")
        .put("target","urn:fixture:prisma:haSede").put("label",columns?"OPEN":"RESTRICTED");
    bindV3(c);
    return c;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void everyHopToThePublicColumnFollowsTheSameDecision(boolean columns){
    var c=chained(columns);
    verified(c);
    // One hop alone can neither open nor close.
    for(int i=2;i<=3;i++){
      var changed=c.deepCopy();
      changed.withObject("/publication/dataAccessPolicies/"+i).put("label",columns?"RESTRICTED":"OPEN");
      seal(changed);
      assertThrows(IllegalArgumentException.class,()->verified(changed));
    }
  }

  @Test void linksRequireMatchingTrueAndCurrentApproval(){
    var valid=linked(true,true,true);
    verified(valid);
    var archive=MappingAuthority.candidateArchive(valid,MappingExchange.grant(valid,"2030-01-01T00:00:00Z"));
    assertThrows(IllegalArgumentException.class,()->new MappingPlan(valid.required("mapping"),archive));
    for(String path:List.of("/mapping","/evidence/thsApproval")){
      for(var value:List.of(obj(),obj().putNull("openLinksV1"),obj().put("openLinksV1",false),
          obj().put("openLinksV1","true"))){
        var c=valid.deepCopy();
        c.withObject(path).remove("openLinksV1");
        c.withObject(path).setAll(value);
        seal(c);
        assertThrows(IllegalArgumentException.class,()->verified(c));
      }
    }
    for(String field:List.of("decisionId","configurationHash","configRevision","onboardingVersionId")){
      var c=valid.deepCopy();
      var decision=c.withObject("/evidence/nativeDecision");
      if(field.equals("configRevision"))decision.put(field,decision.get(field).intValue()+1);
      else decision.put(field,field.equals("configurationHash")?h(arr()):UUID.randomUUID().toString());
      assertThrows(IllegalArgumentException.class,()->verified(c));
    }
    var proof=MappingExchange.grant(valid,"2030-01-01T00:00:00Z");
    valid.withObject("/evidence/thsApproval").remove("openLinksV1");
    assertThrows(IllegalArgumentException.class,()->MappingAuthority.candidateArchive(valid,proof));
  }

  @Test void publicLinkHandoffsKeepOriginalBytesSeparate(){
    var p=verified(linked(true,true,true));
    var lot=CsvVectors.lot(p);
    var raw=CsvLocalKeyTest.vector("V3").at("/rawRows/0");
    var row=new LotCells(p,Map.of()).read(canonical(raw)).put("ordinal",0);
    var pos=MappingExchange.position(p,lot);
    pos.set("labels",p.access.labels());
    row.set("position",pos);
    assertEquals(2,row.required("contributions").size());
    for(var part:row.required("contributions")){
      var metadata=LotSource.metadata(lot,row,part,(type,id,data,key)->{
        assertArrayEquals(canonical(raw),data);
        assertTrue(key.startsWith("raw:"));
        return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(data)).put("contentHash",digest(data))
            .put("state","VERIFIED").put("durable",true).put("typeCode",type);
      });
      var payload=LotHandoff.build(p,lot,row,part,metadata).message().required("payload");
      assertEquals(arr().add(obj().put("labelId","OPEN")),payload.required("dataAccessLabels"));
      assertEquals(1,payload.required("canonicalPayload").size());
      assertFalse(payload.has("original"));
    }
  }
}
