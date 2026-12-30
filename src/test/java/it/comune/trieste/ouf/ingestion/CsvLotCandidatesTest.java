package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Point csv.candidates at the synthetic Onboarding exchange. Never write into that directory. */
@EnabledIfSystemProperty(named="csv.candidates",matches=".+")
class CsvLotCandidatesTest {
  private static final Map<String,String> CODES=Map.of("quarantena-colonne","!COLUMN_COUNT",
      "quarantena-intestazione","!HEADER_REPEATED","quarantena-gruppo","!NO_GROUP",
      "quarantena-chiave-vuota","!KEY_MISSING","quarantena-chiave-ripetuta","!KEY_REPEATED");

  private static LotBulkFile.Source source(ObjectNode fixture)throws Exception{
    var candidate=fixture.withObject("/candidate");
    var grant=fixture.withObject("/grant/grant");
    var asset=candidate.withObject("/asset");
    var groups=asset.withArray("rowGroups");
    for(int i=0;i<groups.size();i++){
      String id=groups.get(i).textValue();
      if(CODES.containsKey(id))groups.set(i,CODES.get(id));
    }
    // Drop the artificial exclusions of the prototype and bind the synthetic CHECK again.
    for(String path:List.of("/mapping/groups","/evidence/model/plan/groups")){
      var definitions=candidate.withArray(path);
      for(int i=definitions.size()-1;i>=0;i--)
        if(CODES.containsKey(str(definitions.get(i),"id")))definitions.remove(i);
    }
    var model=candidate.withObject("/evidence/model");
    var mapping=candidate.withObject("/mapping");
    String basis=h(without(model,"result"));
    var result=model.withObject("/result");
    result.withObject("/binding").put("basisHash",basis).put("planHash",h(model.required("plan")));
    result.withObject("/approval").put("basisHash",basis);
    for(String key:List.of("binding","approval"))mapping.withObject("/model").set(key,result.required(key));
    for(var leaf:mapping.required("include"))if(leaf.at("/codelist/approval") instanceof ObjectNode approval)
      approval.put("basisHash",basis);
    String hash=h(without(mapping,"bundleHash"));
    mapping.put("bundleHash",hash);
    candidate.withObject("/evidence").put("bundleHash",hash);
    grant.put("candidateHash",h(candidate)).put("evidenceHash",h(candidate.required("evidence"))).put("bundleHash",hash);
    var lot=grant.withObject("/lot").put("bundleHash",hash);
    var plan=CsvAgreementV3Test.plan(fixture);
    var position=MappingInput.position(lot,plan,plan.execution,"2026-01-02T00:01:00Z");
    return new LotBulkFile.Source(lot,plan,position,asset,MappingInput.listChanges(grant),"lake://"+new UUID(1,1));
  }

  private static ObjectNode fixture(String name)throws Exception{
    return (ObjectNode)parse(Files.readAllBytes(Path.of(System.getProperty("csv.candidates"),name+".json")));
  }

  private static long measure(LotBulkFile.Source source,byte[] csv,int entered,int excluded,int coded){
    long start=System.nanoTime();
    var quality=new LotQuality.Rows(source.plan().bundle,source.lot(),true);
    var items=new LotBulkItems();
    int rows=0;
    var expected=new TreeMap<String,Integer>();
    for(var label:source.asset().required("rowGroups"))
      if(label.asText().startsWith("!"))expected.merge(label.asText(),1,Integer::sum);
    try(var pool=Executors.newFixedThreadPool(4);
        var file=new LotBulkFile(source,csv,0,true,n->true,pool,8)){
      for(var row=file.next();row!=null;row=file.next()){
        assertEquals(rows++,row.ordinal());
        assertFalse(row.trace().has("block"));
        assertEquals(row.trace().has("excluded"),row.elements().isEmpty());
        quality.add(row.trace());
        for(var element:row.elements())items.add(element.item());
      }
    }
    var out=quality.finish(items.size(),items.hash(),new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    assertEquals("COMPLETE",str(out,"status"));
    assertEquals(entered,out.required("represented").intValue());
    assertEquals(entered+excluded+coded,rows);
    assertEquals(rows,out.required("rows").intValue());
    int actualRules=0,actualCodes=0;
    for(var entry:out.required("excluded")){
      String reason=str(entry,"reason");
      int count=entry.required("count").intValue();
      if(reason.startsWith("!")){
        assertEquals(Integer.valueOf(count),expected.remove(reason));
        actualCodes+=count;
      }else actualRules+=count;
    }
    assertTrue(expected.isEmpty());
    assertEquals(coded,actualCodes);
    assertEquals(excluded,actualRules);
    return (System.nanoTime()-start)/1_000_000;
  }

  @ParameterizedTest @CsvSource({"spike-misto,293,0,8","spike-chiave-tecnica,293,0,8","spike-gruppi,203,30,68"})
  void allOccurrencesAccountedFor(String name,int entered,int excluded,int coded)throws Exception{
    var input=fixture(name);
    measure(source(input),str(input,"csv").getBytes(StandardCharsets.UTF_8),entered,excluded,coded);
  }

  @Test void compareOneHundredThousandRowsWithAndWithoutOneThousandExclusions()throws Exception{
    var input=fixture("spike-100k-buono");
    byte[] csv=str(input,"csv").getBytes(StandardCharsets.UTF_8);
    var good=source(input);
    var changed=input.deepCopy();
    var groups=changed.withArray("/candidate/asset/rowGroups");
    for(int i=0;i<100_000;i+=100)groups.set(i,"!NOT_A_RECORD");
    var held=source(changed);
    for(int round=0;round<4;round++){
      boolean first=round%2==0;
      long normal=first?measure(good,csv,100_000,0,0):0;
      long mixed=measure(held,csv,99_000,0,1_000);
      if(!first)normal=measure(good,csv,100_000,0,0);
      System.out.println("CSV rows=100000 round="+round+" normalMs="+normal+" excluded1000Ms="+mixed);
    }
  }
}
