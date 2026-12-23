package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class CsvRepeatedPropertyTest {
  private static final String UDP="/publication/extractionProfile/runtime/udp/materialization/properties";
  private static ObjectNode sample(String related,String iri){
    return sample(related,iri,"V1");
  }
  private static ObjectNode sample(String related,String iri,String vector){
    var c=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector(vector).required("revision1"));
    int index=vector.equals("V1")?0:1;
    var model=c.withObject("/evidence/model");
    var plan=model.withObject("/plan");
    var mapping=c.withObject("/mapping");
    var pub=c.withObject("/publication");
    var source=model.withObject("/source");
    source.withArray("/projection/header").add("other");
    source.withObject("/projection/columns").set("other",source.at("/projection/columns/titolo").deepCopy());
    source.withObject("/observed/columns").set("other",source.at("/observed/columns/titolo").deepCopy());
    var first=plan.withObject("/leaves/1");
    first.withObject("/target").put("propertyIri",iri);
    var next=first.deepCopy().put("field","other");
    next.withObject("/target").put("node","linked");
    plan.withArray("leaves").add(next);
    var node=plan.withArray("nodes").addObject().put("id","linked").put("parent","record").put("portion","").put("reason","Test");
    node.putArray("evidenceRefs").add("file");
    node.putArray("path").addObject().put("propertyIri","urn:test:link").put("direction","FORWARD")
        .put("classIri",related).put("optionalKey",false).putArray("key");
    mapping.set("nodes",plan.required("nodes"));
    mapping.withArray("projections").addObject().put("classIri",related).put("node","linked").put("step",1)
        .put("onNoMatch","NONE").put("resolutionStrategy","OCCURRENCE").put("typeCode","LINKED");
    pub.withObject("/extractionProfile/projection").set(str(mapping.required("scope"),"typeCode"),source.at("/projection/header"));
    pub.withObject("/dataAccessPolicies/"+index).put("target",iri);
    pub.withArray("dataAccessPolicies").addObject().put("scope","RELATIONSHIP").put("target","urn:test:link").put("label","RESTRICTED");
    c.withObject(UDP+"/"+index).put("sourceField",iri).put("propertyIri",iri);
    var rule=pub.withObject("/semanticMapping/propertyMappings/"+index).put("targetPropertyIri",iri);
    pub.withArray("/semanticMapping/propertyMappings").add(rule.deepCopy().put("sourceField","other"));
    return c;
  }

  private static MappingPlan compile(ObjectNode c){
    var model=c.withObject("/evidence/model");
    var source=model.withObject("/source");
    var snapshot=obj().put("schemaVersion",str(source,"schemaVersion"));
    snapshot.set("projection",source.required("projection"));
    String hash=h(snapshot);
    source.put("schemaHash",hash);
    source.withObject("/unitProfileRef").put("schemaHash",hash);
    c.withObject("/mapping/source").put("schemaHash",hash).set("unitProfileRef",source.required("unitProfileRef"));
    c.withObject("/asset").set("unitProfileRef",source.required("unitProfileRef"));
    c.withObject("/publication/extractionProfile/selection").set("unitProfileRef",source.required("unitProfileRef"));
    model.withObject("/result/binding").put("profileHash",h(source));
    CsvColumnAccessTest.bind(c);
    var archive=MappingAuthority.candidateArchive(c,MappingExchange.grant(c,"2030-01-01T00:00:00Z"));
    var p=new MappingPlan(c.required("mapping"),archive,null,true,null,true);
    MappingInstallation.checkNative(c.required("publication"),p);
    return p;
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void sharedRelationUsesMostRestrictivePath(boolean reverse){
    var c=sample("urn:test:city","urn:test:name","V3");
    var mapping=c.withObject("/mapping").put("openLinksV1",true);
    c.withObject("/evidence/thsApproval").put("openLinksV1",true);
    var plan=c.withObject("/evidence/model/plan");
    var nodes=plan.withArray("nodes");
    var second=plan.withObject("/nodes/0").deepCopy().put("id","another");
    nodes.insert(reverse?0:1,second);
    mapping.withArray("projections").add(mapping.withObject("/projections/1").deepCopy()
        .put("node","another").put("typeCode","ANOTHER"));
    plan.withObject("/leaves/1/target").put("node","another");
    plan.withObject("/leaves/2/target").put("propertyIri","urn:test:other");
    var pub=c.withObject("/publication");
    pub.withObject("/semanticMapping/propertyMappings/2").put("targetPropertyIri","urn:test:other");
    pub.withArray("dataAccessPolicies").addObject().put("scope","PROPERTY")
        .put("target","urn:test:other").put("label","RESTRICTED");
    c.withArray(UDP).add(c.withObject(UDP+"/1").deepCopy()
        .put("sourceField","urn:test:other").put("propertyIri","urn:test:other"));
    for(int i=0;i<2;i++){
      plan.withObject("/leaves/"+i).put("dataAccessLabel","OPEN").put("accessReason","Apertura esplicita in THS.");
      pub.withObject("/dataAccessPolicies/"+i).put("label","OPEN");
      c.withObject(UDP+"/"+i).put("accessLabel","OPEN");
    }
    compile(c);
    pub.withObject("/dataAccessPolicies/2").put("label","OPEN");
    assertThrows(IllegalArgumentException.class,()->compile(c));
    second.withObject("/path/0").put("propertyIri","urn:test:distinct");
    pub.withObject("/dataAccessPolicies/2").put("target","urn:test:distinct");
    pub.withArray("dataAccessPolicies").addObject().put("scope","RELATIONSHIP")
        .put("target","urn:test:link").put("label","RESTRICTED");
    compile(c);
  }

  @ParameterizedTest @CsvSource({
      "false,true,true,OPEN",
      "false,false,true,RESTRICTED",
      "true,false,true,RESTRICTED",
      "true,true,true,OPEN",
      "false,true,false,RESTRICTED"})
  void localKeyLinks(boolean mixed,boolean publicName,boolean confirmed,String expected){
    var c=sample("urn:test:city","urn:test:name");
    var model=c.withObject("/evidence/model/plan");
    var mapping=c.withObject("/mapping");
    if(mixed){
      model.withObject("/leaves/1/target").put("role","IDENTITY");
      model.withArray("/groups/0/key").add("titolo");
      mapping.set("groups",model.required("groups"));
    }
    if(confirmed){
      mapping.put("openLinksV1",true);
      c.withObject("/evidence/thsApproval").put("openLinksV1",true);
    }
    var pub=c.withObject("/publication");
    model.withObject("/leaves/2/target").put("propertyIri","urn:test:cityName");
    pub.withObject("/semanticMapping/propertyMappings/1").put("targetPropertyIri","urn:test:cityName");
    pub.withArray("dataAccessPolicies").addObject().put("scope","PROPERTY")
        .put("target","urn:test:cityName").put("label","OPEN");
    c.withArray(UDP).add(c.withObject(UDP+"/0").deepCopy().put("sourceField","urn:test:cityName")
        .put("propertyIri","urn:test:cityName").put("accessLabel","OPEN"));
    for(int i=publicName?1:2;i<=2;i++)model.withObject("/leaves/"+i)
        .put("dataAccessLabel","OPEN").put("accessReason","Apertura esplicita in THS.");
    if(publicName){
      pub.withObject("/dataAccessPolicies/0").put("label","OPEN");
      c.withObject(UDP+"/0").put("accessLabel","OPEN");
    }
    var relation=pub.withObject("/dataAccessPolicies/1").put("label",expected);
    var plan=compile(c);
    assertEquals(Set.of("OPEN","RESTRICTED"),new HashSet<>(plan.access.labels().findValuesAsText("labelId")));
    var lot=CsvVectors.lot(plan);
    String local="local-only-331";
    assertFalse(plan.access.labels().toString().contains(local));
    var raw=obj().put("id_sede",local).put("titolo","Academy").put("other","Rome");
    var row=new LotCells(plan,Map.of()).read(canonical(raw)).put("ordinal",0);
    var pos=MappingExchange.position(plan,lot);
    pos.set("labels",plan.access.labels());
    row.set("position",pos);
    assertEquals(2,row.path("contributions").size());
    var messages=arr();
    for(var part:row.required("contributions")){
      assertFalse(part.required("values").has("id_sede"));
      var metadata=LotSource.metadata(lot,row,part,(type,k,bytes,key)->obj()
          .put("objectRef","lake://"+UUID.nameUUIDFromBytes(bytes)).put("contentHash",digest(bytes))
          .put("state","VERIFIED").put("durable",true).put("typeCode",type));
      var message=LotHandoff.build(plan,lot,row,part,metadata).message();
      assertFalse(message.toString().contains(local));
      messages.add(message);
    }
    var outcome=CsvLocalKeyTest.measure(plan.bundle,lot,arr().add(row),messages);
    assertFalse(outcome.toString().contains(local));
    relation.put("label",expected.equals("OPEN")?"RESTRICTED":"OPEN");
    assertThrows(IllegalArgumentException.class,()->compile(c));
  }

  @ParameterizedTest @CsvSource({"urn:test:city,urn:test:name,Academy,Rome","urn:test:instrument,urn:test:code,Lab12,S42"})
  void separateHandoffs(String related,String iri,String left,String right){
    var p=compile(sample(related,iri));
    var lot=CsvVectors.lot(p);
    var raw=obj().put("id_sede","001").put("titolo",left).put("other",right);
    var row=new LotCells(p,Map.of()).read(canonical(raw)).put("ordinal",0);
    assertEquals(2,row.path("contributions").size(),row::toString);
    assertEquals(CsvLocalKey.digest(lot.required("scope"),p.bundle.at("/groups/0"),arr().add("001")),str(row,"keyHash"));
    var pos=MappingExchange.position(p,lot);
    pos.set("labels",p.access.labels());
    row.set("position",pos);
    var keys=new HashSet<String>();
    int i=0;
    for(var part:row.required("contributions")){
      var n=LotSource.metadata(lot,row,part,(type,k,bytes,key)->obj()
          .put("objectRef","lake://"+UUID.nameUUIDFromBytes(bytes)).put("contentHash",digest(bytes))
          .put("state","VERIFIED").put("durable",true).put("typeCode",type));
      var entry=LotHandoff.build(p,lot,row,part,n);
      assertTrue(keys.add(entry.idempotencyKey()));
      assertEquals(obj().put(iri,i==0?left:right),entry.message().at("/payload/canonicalPayload"));
      assertEquals(n.lineageId().toString(),row.at("/cells/"+(++i)+"/lineageId").asText());
      assertArrayEquals(canonical(entry.message()),canonical(LotHandoff.build(p,lot,row,part,n).message()));
    }
  }

  @ParameterizedTest @CsvSource({"V1,true","V3,false"})
  void fieldDependenciesStayDistinct(String vector,boolean local){
    var c=sample("urn:test:city","urn:test:name",vector);
    c.withArray("/evidence/model/plan/leaves/2/dependsOn").add("titolo");
    var p=compile(c);
    assertEquals(local,p.localKey);
    assertTrue(p.fields.get("titolo").path("dependsOn").isEmpty());
    assertEquals(arr().add("titolo"),p.fields.get("other").path("dependsOn"));
  }

  @ParameterizedTest @CsvSource({"type,CSV_PROPERTY_DATATYPE_CONFLICT","reader,CSV_PROPERTY_MATERIALIZATION_CONFLICT",
      "policy,CSV_PROPERTY_ACCESS_CONFLICT","label,CSV_PROPERTY_ACCESS_CONFLICT","params,CSV_PROPERTY_MATERIALIZATION_CONFLICT",
      "datatype,CSV_PROPERTY_DATATYPE_CONFLICT","transform,CSV_PROPERTY_MATERIALIZATION_CONFLICT",
      "access,CSV_PROPERTY_ACCESS_CONFLICT","rule,CSV_PROPERTY_MATERIALIZATION_CONFLICT",
      "same,ING_MAPPING_BUNDLE_INVALID"})
  void refused(String fault,String code){
    var c=sample("urn:test:city","urn:test:name");
    var leaf=c.withObject("/evidence/model/plan/leaves/2");
    switch(fault){
      case "same" -> {
        leaf.withObject("/target").put("node","record");
        c.withArray("/mapping/nodes").removeAll();
        c.withArray("/mapping/projections").remove(1);
      }
      case "policy" -> c.withObject("/publication/dataAccessPolicies/0").put("label","OPEN");
      case "label" -> c.withObject(UDP+"/0").put("accessLabel","OPEN");
      case "datatype" -> c.withArray(UDP).add(c.withObject(UDP+"/0").deepCopy().put("datatype","urn:test:number"));
      case "transform" -> c.withObject("/publication/semanticMapping/propertyMappings/1").put("transform","INTEGER_V1");
      case "params" -> c.withObject("/publication/semanticMapping/propertyMappings/1").putObject("transformParams").put("scale",2);
      case "type" -> c.withObject("/evidence/model/source/projection/columns/other").put("type","integer");
      case "reader" -> leaf.put("reader","TEXT_NFC_TRIM_V1");
      case "access" -> leaf.put("dataAccessLabel","OPEN").put("accessReason","Apertura esplicita in THS.");
      case "rule" -> c.withArray(UDP).add(c.withObject(UDP+"/0").deepCopy().put("sourceField","other"));
    }
    var error=assertThrows(IllegalArgumentException.class,()->compile(c));
    assertEquals(code,error.getMessage());
    if(!fault.equals("same")){
      var api=new MappingApi(null,null);
      var request=new org.springframework.mock.web.MockHttpServletRequest();
      var response=api.refused(error,request);
      assertEquals(422,response.getStatusCode().value());
      assertEquals(code,response.getBody().get("code"));
      assertFalse(response.getBody().get("reason").isBlank());
      request.setAttribute("codelistExchange",true);
      var exchange=api.refused(error,request);
      assertEquals(422,exchange.getStatusCode().value());
      assertNull(exchange.getBody());
    }
  }
}
