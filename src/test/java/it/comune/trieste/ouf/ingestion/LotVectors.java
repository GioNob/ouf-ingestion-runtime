package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Can also be run offline with the Java 21 runtime and Jackson. */
final class LotVectors {
  static void check(boolean ok){if(!ok)throw new AssertionError();}
  static void rejects(Runnable action){
    try{action.run();throw new AssertionError("Expected refusal");}catch(RuntimeException refused){}
  }
  static JsonNode load(String name){
    try(var in=LotVectors.class.getResourceAsStream("/ondata2/"+name+".json")){
      return parse(Objects.requireNonNull(in,name).readAllBytes());
    }catch(Exception e){throw new AssertionError(name,e);}
  }
  static JsonNode fixture(String name){
    var value=load(name);
    check(h(value).equals(str(load("impronte"),name+".json")));
    return value;
  }
  static MappingPlan.Archive archive(String name,JsonNode b){
    return archive(fixture("casi-riferimento/"+name).required("model"),b);
  }
  static MappingPlan.Archive archive(JsonNode model,JsonNode b){
    return new MappingPlan.Archive(MappingPlan.PROFILE,model,
        fixture("catalogo"),b.required("scope"),str(b,"bundleHash"),b.at("/model/approval/receiptRef").asText(),
        str(b,"generation"),str(b,"onboardingVersionId"),b.path("configRevision").longValue(),str(b,"configurationHash"),
        str(b.path("source"),"sourceSchemaRef"),str(b,"authorityPolicyRef"),str(b,"changeRepresentationProfile"));
  }
  static MappingPlan plan(String name){
    var b=fixture("esempi/bundle-"+name);
    return new MappingPlan(b,archive(name,b));
  }
  static void lot(boolean duplicate,String reason){
    var p=plan("attesa");
    var sample=fixture(duplicate?"lotto-duplicato":"lotto-sintetico");
    var expected=fixture("esempi/esito"+(duplicate?"-bloccato":reason.isEmpty()?"":"-"+reason.toLowerCase(Locale.ROOT)));
    var rows=arr();
    var messages=arr();
    for(var r:sample.path("records")){
      var changes=reason.isEmpty()?Map.<String,String>of():Map.of("/tono",reason);
      var row=new LotCells(p,changes).read(canonical(r));
      var cell=(ObjectNode)row.at("/cells/1");
      var want=sample.path("expected").get(rows.size());
      check(cell.path("original").equals(want.path("original")));
      check(cell.path("value").equals(want.path("concept")));
      check(row.path("contributions").size()==2);
      for(var c:row.path("contributions")){
        var payload=arr().add(r).add(c.path("projection"));
        var item=sample.path("manifest").findValues("payloadHash");
        check(item.stream().anyMatch(x->x.asText().equals(h(payload))));
        for(var i:sample.path("manifest"))if(str(i,"payloadHash").equals(h(payload))){
          var m=messages.addObject().put("contract","ouf.lot-handoff.v1");
          m.set("lot",expected.path("lot"));
          m.set("item",i);
          m.set("payload",payload);
          if("MOD".equals(str(i,"typeCode")))cell.set("lineageId",i.path("lineageId"));
        }
      }
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("synthetic:trace","synthetic:measure","synthetic:duplicate","synthetic:raw","synthetic:distinct");
    var actual=LotQuality.measure(p.bundle,expected.path("lot"),rows,messages,refs,obj());
    if(!actual.equals(expected)){
      expected.fields().forEachRemaining(e->{if(!actual.path(e.getKey()).equals(e.getValue()))System.err.println(e.getKey()+" "+actual.path(e.getKey()));});
      throw new AssertionError("Outcome mismatch");
    }
  }
  static void readers(){
    var p=plan("decimali");
    var row=new LotCells(p,Map.of()).read(canonical(obj().put("sigla","M01").put("peso","12.50").put("titolo","luce   blu")));
    check("12.50".equals(row.at("/cells/1/original").textValue()));
    check("12.5".equals(row.at("/cells/1/value/decimal").textValue()));
    check("LUCE BLU".equals(row.at("/cells/2/value").textValue()));
    check("Éà A".equals(LotCells.transform(" \u2009Éà\u0085a ",arr().add("SPACES_V1").add("UPPER_ASCII_V1"))));
    rejects(()->LotCells.decimal(new BigDecimal("1e-19")));
    rejects(()->LotCells.decimal(new BigDecimal("1e38")));
    var con=fixture("esempi/composizione").at("/plan/leaves/3/constructor");
    check("E01 Alfa".equals(LotCells.construct(con,fixture("lotto-sintetico").at("/records/0")::at).asText()));
    var csv=plan("esclusione");
    var only=new LotCells(csv,Map.of()).read(canonical(obj().put("sigla","M01").put("extra","private")));
    check(!only.path("original").has("extra"));
    var lists=plan("liste");
    var r=obj().put("sigla","M01").put("voce","X");
    var missing=new LotCells(lists,Map.of()).read(canonical(r));
    check("LIST_MISSING".equals(missing.at("/cells/2/review").asText()));
    var a=new LotCells(lists,Map.of()).read(canonical(r.put("lista","A")));
    var b=new LotCells(lists,Map.of()).read(canonical(r.put("lista","B")));
    check(!a.at("/cells/2/value").equals(b.at("/cells/2/value")));
    var point=obj().put("constructorId","POINT_FROM_LAT_LON_V1");
    point.putArray("inputs").add(obj().put("fieldName","a").put("reader","DECIMAL_DOT_V1").put("role","lat"))
        .add(obj().put("fieldName","b").put("reader","DECIMAL_COMMA_V1").put("role","lon"));
    var parts=obj().put("a","45.1").put("b","13,5");
    check("13.5".equals(LotCells.construct(point,parts::path).at("/coordinates/0/decimal").asText()));
    rejects(()->LotCells.construct(point,parts.put("a","91")::path));
  }
  static void numbers(){
    ObjectNode model=fixture("esempi/numero").deepCopy();
    ObjectNode b=fixture("esempi/bundle-attesa").deepCopy();
    var result=model.withObject("/result").put("status","ATTESA_LOTTO");
    result.putObject("approval").put("channel","THS").put("receiptRef","synthetic:number")
        .put("basisHash",result.at("/binding/basisHash").asText()).put("rulesHash",h(result.path("rules")));
    for(String k:List.of("analysisId","revision","catalog"))b.withObject("/model").set(k,model.get(k));
    for(String k:List.of("status","approval","binding"))b.withObject("/model").set(k,result.get(k));
    for(String k:List.of("schemaHash","unitProfileRef"))b.withObject("/source").set(k,model.path("source").get(k));
    b.withObject("/scope").set("sourceId",model.at("/source/sourceId"));
    for(String k:List.of("nodes","groups","valueMaps","roots"))b.set(k,model.path("plan").get(k));
    b.set("include",model.at("/plan/leaves"));
    var obligations=b.putArray("obligations");
    for(var r:result.path("rules"))if("DEFERRED".equals(str(r,"status")))obligations.add(r);
    ((ObjectNode)b.at("/projections/1")).put("node","misura").put("classIri",model.at("/plan/nodes/0/path/0/classIri").asText());
    b.put("bundleHash",h(without(b,"bundleHash")));
    var p=new MappingPlan(b,archive(model,b));
    var raw="{\"sigla\":\"M01\",\"letture\":[{\"ora\":12.50},{\"ora\":0.25}]}";
    var row=new LotCells(p,Map.of()).read(raw.getBytes(StandardCharsets.UTF_8));
    check(row.path("contributions").size()==3);
    check(row.at("/cells/1/original").asText().equals("12.50"));
    check(row.at("/cells/1/value/decimal").asText().equals("12.5"));
    check(row.at("/cells/2/index/0").intValue()==1);
    var schema=model.withObject("/source/projection/document/properties/letture/items/properties/ora");
    schema.withObject("/constraints").set("multipleOf",obj().put("decimal","0.3"));
    rejects(()->LotCells.verifyNumbers(schema));
  }
  static void delta(){
    ObjectNode bundle=fixture("esempi/bundle-attesa").deepCopy();
    bundle.put("changeRepresentationProfile","DELTA_PATCH");
    bundle.put("bundleHash",h(without(bundle,"bundleHash")));
    var p=new MappingPlan(bundle,archive("attesa",bundle));
    ObjectNode lot=fixture("esempi/esito").path("lot").deepCopy();
    lot.put("bundleHash",str(bundle,"bundleHash"));
    var refs=obj().put("bundleRef",str(bundle.path("scope"),"bundleRef"))
        .put("authorityPolicyRef",str(bundle,"authorityPolicyRef")).put("adapterProfileRef","synthetic:adapter")
        .put("semanticPublicationSetRef","synthetic:catalog").put("sourceSchemaRef",str(bundle.path("source"),"sourceSchemaRef"));
    var original=obj().put("sigla","M01");
    for(boolean explicit:List.of(false,true)){
      if(explicit)original.putNull("tono");
      var row=new LotCells(p,Map.of()).read(canonical(original));
      var change=obj().put("mode","DELTA_PATCH").put("eventSequence",3).put("baseRevisionRef","synthetic:base");
      var nativeInput=new LotHandoff.Native("k","h",UUID.randomUUID(),"i","source","raw",str(row,"rawHash"),
          "2026-01-01T00:00:00Z","UPSERT",refs,change,null,arr().add(obj().put("labelId","OPEN")),obj(),null);
      var contribution=row.at("/contributions/0");
      lot.putNull("baseVisibleHash");
      rejects(()->LotHandoff.build(p,lot,row,contribution,nativeInput));
      lot.put("baseVisibleHash",h(obj()));
      var payload=LotHandoff.build(p,lot,row,contribution,nativeInput).message().path("payload");
      check(payload.at("/changeRepresentation/eventSequence").intValue()==3);
      var value=payload.path("canonicalPayload").path(p.fields.get("/tono").at("/target/propertyIri").asText());
      check(explicit?value.isNull():value.isMissingNode());
    }
  }
  public static void main(String[] args)throws Exception{
    for(String name:List.of("ouf.mapping-bundle.v1.schema","ouf.lot-outcome.v1.schema","intento"))fixture(name);
    for(String text:List.of("{\"x\":1,\"x\":2}","1.5","9007199254740992","\"\\ud800\"","[] []"))
      rejects(()->parse(text.getBytes(StandardCharsets.UTF_8)));
    var p=plan("attesa");
    for(String name:List.of("no-policy","no-proiezione")){
      var bad=fixture("esempi/"+name);
      rejects(()->new MappingPlan(bad,archive("attesa",bad)));
    }
    var bad=obj().put("sigla","M01").put("extra","private");
    check(new LotCells(p,Map.of()).read(canonical(bad)).equals(LotCells.blocked("INCOMPATIBLE_DRIFT")));
    check("UNUSABLE_IDENTITY".equals(new LotCells(p,Map.of()).read(canonical(obj())).path("block").asText()));
    readers();
    numbers();
    delta();
    lot(false,"");
    lot(true,"");
    lot(false,"LIST_MISSING");
    lot(false,"LIST_CHANGED");
    System.out.println("OK lot vectors");
  }
}
