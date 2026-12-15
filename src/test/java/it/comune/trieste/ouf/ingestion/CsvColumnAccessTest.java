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
  static ObjectNode classified(ObjectNode c,String... opened){
    var model=c.withObject("/evidence/model");
    var plan=model.withObject("/plan");
    plan.withObject("/roots").put("dataset","http://www.w3.org/ns/dcat#Dataset");
    var mapping=c.withObject("/mapping");
    mapping.set("roots",plan.required("roots"));
    var pub=c.withObject("/publication");
    var policies=pub.putArray("dataAccessPolicies");
    var material=pub.withObject(MATERIAL);
    material.remove("rules");
    var properties=material.putArray("properties");
    var names=Set.of(opened);
    for(var leaf:plan.required("leaves")){
      classify((ObjectNode)leaf,names.contains(str(leaf,"field")));
      if("EXCLUDE".equals(str(leaf,"action")))continue;
      String iri=str(leaf.required("target"),"propertyIri"),label=str(leaf,"dataAccessLabel");
      policies.addObject().put("scope","PROPERTY").put("target",iri).put("label",label);
      properties.addObject().put("propertyIri",iri).put("sourceField",iri).put("accessLabel",label)
          .put("datatype","string").putArray("authorityOrder").add(str(mapping.required("scope"),"sourceId"));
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

  private static ObjectNode allOpen(){
    return classified(MappingExchange.candidate("liste"),"sigla","lista","voce");
  }

  @Test void laterPolicyMarkerPreventsLegacyFallback(){
    var c=allOpen();
    check(c);
    c.withObject("/evidence/model/plan/leaves/0").remove("policyRef");
    bind(c);
    refused(c);
  }

  @Test void includedOpenRequiresExactReason(){
    var c=allOpen();
    c.withObject("/evidence/model/plan/leaves/0").put("accessReason","Apertura esplicita in THS");
    bind(c);
    refused(c);
  }

  @Test void openDerivedValueRequiresOpenInputs(){
    refused(classified(MappingExchange.candidate("liste"),"voce"));
    check(classified(MappingExchange.candidate("liste"),"lista","voce"));
  }

  private static ObjectNode point(String... opened){
    var c=sample(opened);
    var leaf=c.withObject("/evidence/model/plan/leaves/1");
    leaf.withArray("dependsOn").add("sigla");
    var point=leaf.putObject("constructor").put("constructorId","POINT_FROM_LAT_LON_V1");
    point.putObject("params");
    var inputs=point.putArray("inputs");
    inputs.addObject().put("role","lat").put("fieldName","titolo").put("reader","DECIMAL_DOT_V1");
    inputs.addObject().put("role","lon").put("fieldName","sigla").put("reader","DECIMAL_DOT_V1");
    var property=c.withObject("/publication"+PROPS+"/1").put("datatype","http://www.opengis.net/ont/geosparql#geoJSONLiteral");
    c.withObject("/publication/extractionProfile/runtime/udp/spatial/geometry")
        .put("sourceField",str(property,"propertyIri")).put("accessLabel",str(property,"accessLabel"));
    bind(c);
    return c;
  }

  @Test void pointRequiresBothCoordinatesToBeOpen(){
    refused(point("titolo"));
    check(point("sigla","titolo"));
  }

  @Test void geometryMatchesRestrictedProperty(){
    var c=point();
    check(c);
    var geometry=c.withObject("/publication/extractionProfile/runtime/udp/spatial/geometry");
    geometry.put("accessLabel","OPEN");
    seal(c);
    refused(c);
    geometry.put("accessLabel","RESTRICTED").put("sourceField","urn:fixture:prisma:sigla");
    seal(c);
    refused(c);
  }

  @Test void relationshipCannotBePublic(){
    var c=sample("sigla","titolo");
    var example=LotVectors.fixture("esempi/bundle-attesa");
    var mapping=c.withObject("/mapping");
    mapping.set("nodes",example.required("nodes"));
    mapping.set("projections",example.required("projections"));
    c.withObject("/evidence/model/plan").set("nodes",example.required("nodes"));
    c.withObject("/evidence/model/plan/leaves/1/target").put("node","ente");
    bind(c);
    var rel=c.withArray("/publication/dataAccessPolicies").addObject().put("scope","RELATIONSHIP")
        .put("target","urn:fixture:prisma:gestitoDa").put("label","OPEN");
    refused(c);
    rel.put("label","RESTRICTED");
    check(c);
  }
}
