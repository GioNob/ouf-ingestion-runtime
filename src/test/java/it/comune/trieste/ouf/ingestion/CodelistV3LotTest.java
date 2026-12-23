package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Whole lots: one difficult cell never decides for the other rows. */
class CodelistV3LotTest {
  record Lot(ObjectNode vector,ArrayNode rows,ArrayNode messages,ObjectNode outcome){}

  static Lot read(ObjectNode f)throws Exception{
    var bundle=CodelistV3Test.seal(f);
    var lot=f.withObject("/lot");
    var cache=new CodelistIndexCache(new CodelistV2ScaleTest.Artifacts(f),true);
    cache.v3=true;
    var plan=new MappingPlan(bundle,LotVectors.archive(f.get("model"),bundle),null,false,cache);
    var rows=arr();
    var messages=arr();
    for(var raw:f.required("records")){
      int ordinal=rows.size();
      var row=new LotCells(plan,Map.of()).read(MappingExchange.item(raw,ordinal),true)
          .put("ordinal",ordinal).put("page",0).put("offset",ordinal);
      row.set("position",MappingExchange.position(plan,lot));
      for(var part:row.path("contributions"))
        messages.add(LotHandoff.build(plan,lot,row,part,MappingExchange.metadata(lot,row,part)).message());
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    return new Lot(f,rows,messages,LotQuality.measure(bundle,lot,rows,messages,refs,obj()));
  }

  /** UDP verifies the same files. OUF_CODELIST_LOTS names a directory where to write them again. */
  static void exchange(String name,Lot lot)throws Exception{
    var file=obj();
    for(String k:List.of("published","manifest","pages","receipt","evidence","bundle","records"))file.set(k,lot.vector.get(k));
    file.set("handoffs",lot.messages);
    file.set("outcome",lot.outcome);
    String target=System.getenv("OUF_CODELIST_LOTS");
    if(target!=null)Files.write(Path.of(target,name+".json"),canonical(file));
    else try(var saved=CodelistV3LotTest.class.getResourceAsStream("/codelist-v3-lot/"+name+".json")){
      assertTrue(parse(canonical(file)).equals(parse(saved.readAllBytes())),name);
    }
  }

  /** The controlled column identifies a linked object that also receives its properties. */
  static ObjectNode linked(boolean key,boolean optional)throws Exception{
    var f=CodelistV3Test.lotVector();
    f.withObject("/published/rule/target").put("node","ente");
    for(String leaves:List.of("/bundle/include","/model/plan/leaves"))f.withObject(leaves+"/1/target").put("node","ente");
    for(String nodes:List.of("/bundle/nodes","/model/plan/nodes")){
      var step=f.withObject(nodes+"/0/path/0").put("optionalKey",optional);
      if(key)step.putArray("key").add("/tono");
    }
    if(key)f.withObject("/bundle/projections/1").put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    var records=f.putArray("records");
    records.addObject().put("sigla","R0").put("tono","Shared").put("codice","2024-01-01").put("nome","100000");
    records.addObject().put("sigla","R1").putNull("tono").putNull("codice").putNull("nome");
    records.addObject().put("sigla","R2").put("tono","").put("codice","").put("nome","");
    records.addObject().put("sigla","R3").put("tono"," \t ").put("codice"," ").put("nome"," ");
    records.addObject().put("sigla","R4");
    return f;
  }

  private static List<JsonNode> linked(Lot lot,int row){
    return lot.rows.get(row).path("contributions").valueStream()
        .filter(c->"ente".equals(c.at("/projection/node").asText())).toList();
  }

  @ParameterizedTest @CsvSource({"true,true","true,false","false,false"})
  void missingOriginalsAreNeitherKeyNorContent(boolean key,boolean optional)throws Exception{
    var lot=read(linked(key,optional));
    assertFalse(lot.rows.get(0).has("block"));
    assertEquals(key?arr().add("Shared"):arr(),linked(lot,0).getFirst().required("key"));
    for(int i=1;i<5;i++){
      assertEquals(key && !optional?"UNUSABLE_IDENTITY":"",lot.rows.get(i).path("block").asText(),"row "+i);
      assertEquals(List.of(),linked(lot,i),"row "+i);
      assertEquals(key && !optional?0:1,lot.rows.get(i).required("contributions").size(),"row "+i);
    }
    assertEquals(key && !optional?"BLOCKED":"COMPLETE",str(lot.outcome,"status"));
    if(optional || !key)exchange(key?"optional-key":"no-key",lot);
  }
}
