package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class CodelistV2LotTest {
  private static ObjectNode vector()throws Exception{
    try(var stream=CodelistV2LotTest.class.getResourceAsStream("/codelist-v2-lot/depends-on.json")){
      return (ObjectNode)parse(Objects.requireNonNull(stream).readAllBytes());
    }
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void missingPrimaryOrDependency(boolean primary)throws Exception{
    var f=vector();
    var b=f.required("bundle");
    var lot=f.required("lot");
    var cache=new CodelistIndexCache(new CodelistV2ScaleTest.Artifacts(f),true);
    cache.v2=true;
    var plan=new MappingPlan(b,LotVectors.archive(f.required("model"),b),null,false,cache);
    plan.required.add("/tono");
    var raw=(ObjectNode)f.at("/records/2");
    raw.remove(primary?"tono":"nome");
    if(!primary){
      var resolver=org.mockito.Mockito.mock(CodelistV2.class);
      var proof=obj().put("status","UNRESOLVED").put("reason","FIELD_MISSING").put("failedField","/nome");
      proof.putArray("originals").addObject().put("field","/tono").set("original",raw.get("tono"));
      org.mockito.Mockito.when(resolver.resolve(org.mockito.ArgumentMatchers.any(java.util.function.Function.class))).thenReturn(proof);
      plan.v2Resolvers.put("/tono",resolver);
    }
    var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,0),true)
        .put("ordinal",0).put("page",0).put("offset",0);
    row.set("position",MappingExchange.position(plan,lot));
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    var out=LotQuality.measure(b,lot,arr().add(row),arr(),refs,obj());
    assertEquals(1,out.at("/measures/1/missing").intValue());
    assertEquals(0,out.at("/measures/1/observations").intValue());
    assertEquals(0,out.at("/pendingSummary/codes").intValue());
    if(!primary)assertEquals("/nome",row.at("/cells/1/resolution/failedField").asText());
    String code="REQUIRED";
    assertEquals(code,row.at("/cells/1/warnings/0").asText());
    assertTrue(out.path("anomalies").findValuesAsText("code").contains(code));
  }
  @Test void crossModuleLot()throws Exception{
    var f=vector();
    var b=f.required("bundle");
    var lot=f.required("lot");
    var db=new CodelistV2ScaleTest.Artifacts(f);
    var cache=new CodelistIndexCache(db,true);
    cache.v2=true;
    var plan=new MappingPlan(b,LotVectors.archive(f.required("model"),b),null,false,cache);
    var rows=arr();
    var messages=arr();
    var expected=obj();
    var resolutions=expected.putArray("resolutions");
    for(var raw:f.required("records")){
      int ordinal=rows.size();
      var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,ordinal),true)
          .put("ordinal",ordinal).put("page",0).put("offset",ordinal);
      row.set("position",MappingExchange.position(plan,lot));
      var cell=row.at("/cells/1");
      boolean missing=!raw.hasNonNull("tono") || raw.get("tono").textValue().isEmpty();
      assertEquals(missing,!cell.has("resolution"));
      if(missing)assertTrue(cell.get("warnings").isEmpty() && !cell.has("comparison"));
      resolutions.add(cell.get("resolution"));
      for(var part:row.required("contributions")){
        var entry=LotHandoff.build(plan,lot,row,part,MappingExchange.metadata(lot,row,part));
        messages.add(entry.message());
      }
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("synthetic:trace","synthetic:measure","synthetic:duplicate","synthetic:raw","synthetic:distinct");
    var outcome=LotQuality.measure(b,lot,rows,messages,refs,obj());
    expected.set("outcome",outcome);
    expected.set("handoffs",messages);
    // The frozen vector counted the whitespace-only FIELD_MISSING as pending.
    var corrected=(ObjectNode)f.required("expected").deepCopy();
    var measure=(ObjectNode)corrected.at("/outcome/measures/1");
    measure.put("missing",4).put("observations",10).put("distinct",8);
    measure.withObject("/coverage").put("unmatched",6).put("unmatchedRows",7);
    corrected.withObject("/outcome/pendingSummary").put("codes",6).put("occurrences",7);
    ((ObjectNode)corrected.at("/outcome/anomalies/0")).put("count",7);
    var correctedOutcome=corrected.withObject("/outcome");
    // Older than the held rows: a reading without any says so, and nothing else changes.
    correctedOutcome.putObject("heldRows").put("contract","ouf.held-rows.v1").put("rows",0).put("withoutId",0).put("complete",true)
        .putArray("ids");
    correctedOutcome.withObject("/heldRows").putArray("excludedIds");
    correctedOutcome.put("outcomeHash",h(without(correctedOutcome,"outcomeHash")));
    assertTrue(corrected.equals(parse(canonical(expected))));
    assertEquals("COMPLETE",str(outcome,"status"));
    assertEquals(4,outcome.at("/measures/1/missing").intValue());
    assertEquals(2,outcome.at("/measures/1/coverage/ambiguous").intValue());
    assertEquals(3,outcome.at("/measures/1/coverage/ambiguousRows").intValue());
    assertEquals(6,outcome.at("/pendingSummary/codes").intValue());
    assertEquals(7,outcome.at("/pendingSummary/occurrences").intValue());
    var reordered=rows.deepCopy();
    var tuple=(com.fasterxml.jackson.databind.node.ArrayNode)reordered.at("/5/cells/1/resolution/originals");
    tuple.add(tuple.remove(0));
    assertTrue(outcome.equals(LotQuality.measure(b,lot,reordered,messages,refs,obj())));
  }

  @Test void repeatedPlanVerificationAndTenThousandHandoffs()throws Exception{
    var f=vector();
    var b=f.required("bundle");
    var lot=f.required("lot");
    var archive=LotVectors.archive(f.required("model"),b);
    var db=new CodelistV2ScaleTest.Artifacts(f);
    var cache=new CodelistIndexCache(db,true);
    cache.v2=true;
    var tuples=new HashSet<String>();
    var start=System.nanoTime();
    var cold=new MappingPlan(b,archive,null,false,cache);
    int reads=db.reads;
    assertEquals(4,reads);
    var day=java.time.LocalDate.of(2001,1,1);
    var position=MappingExchange.position(cold,lot);
    for(int i=0;i<10000;i++){
      var plan=new MappingPlan(b,archive,null,false,cache);
      assertSame(cold.v2Resolvers.get("/tono"),plan.v2Resolvers.get("/tono"));
      var raw=f.at("/records/2").<ObjectNode>deepCopy().put("sigla","R"+i).put("codice",day.plusDays(i%5000).toString());
      var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,i),true)
          .put("ordinal",i).put("page",i/100).put("offset",i%100);
      row.set("position",position);
      var root=row.at("/contributions/0");
      var msg=LotHandoff.build(plan,lot,row,root,MappingExchange.metadata(lot,row,root)).message();
      var proof=msg.at("/payload/codeResolutions").elements().next();
      assertTrue(proof.has("iri"));
      tuples.add(h(proof.required("originals")));
    }
    assertEquals(5000,tuples.size());
    assertEquals(reads,db.reads);
    System.out.printf("V2 handoffs=10000 tuples=%d coldReads=%d totalReads=%d elapsedMs=%d%n",
        tuples.size(),reads,db.reads,(System.nanoTime()-start)/1000000);
  }
}
