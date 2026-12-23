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
    assertTrue(f.required("expected").equals(parse(canonical(expected))));
    assertEquals("COMPLETE",str(outcome,"status"));
    assertEquals(3,outcome.at("/measures/1/missing").intValue());
    assertEquals(2,outcome.at("/measures/1/coverage/ambiguous").intValue());
    assertEquals(3,outcome.at("/measures/1/coverage/ambiguousRows").intValue());
    assertEquals(7,outcome.at("/pendingSummary/codes").intValue());
    assertEquals(8,outcome.at("/pendingSummary/occurrences").intValue());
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
