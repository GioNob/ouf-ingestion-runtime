package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;

class CodelistExecutionTest {
  @Test void V03_preliminaryOnlyAndRevocation()throws Exception{
    var source=mock(CodelistPrepublicationReader.Source.class);
    var db=mock(CodelistRecoveryRepository.class);
    var reader=new CodelistPrepublicationReader(db,source);
    ObjectNode mandate=CodelistResolverTest.vector(11).required("evidence").deepCopy();
    mandate.put("expiresAt",Instant.now().plusSeconds(120).toString()).put("collection","synthetic")
        .put("schemaVersion","1").put("fieldsSha256","synthetic");
    var claim=new CodelistRecoveryRepository.Claim(str(mandate,"tenant"),str(mandate,"sourceId"),
        "key",1,mandate,null,null,false,1);
    var page=obj().put("mode","SNAPSHOT").put("hasMore",false).put("snapshotComplete",true)
        .putNull("next").put("snapshotId","one").put("snapshotAt",Instant.now().toString());
    page.putArray("items");
    for(String k:List.of("epoch","schemaVersion","fieldsSha256","collection"))page.set(k,mandate.get(k));
    when(source.authorized(mandate)).thenReturn(true,true,false);
    when(source.authorizedSnapshot(mandate,null,1)).thenReturn(page);
    reader.read(claim);
    verify(db).page(eq(claim),eq(page),any(),eq(true));
    reader.read(claim);
    verify(source,times(1)).authorizedSnapshot(any(),any(),anyLong());
    verify(db).finish(eq(claim),argThat(r->"REVOKED".equals(r.path("status").textValue())));
  }

  @Test void V04_V10_V12_equivalentDeltaAndSnapshot()throws Exception{
    for(int n:new int[]{6,7,12}){
      var v=CodelistResolverTest.vector(n);
      var rule=v.at("/published/rule");
      var field=str(rule,"field");
      var property=str(rule,"propertyIri");
      var cache=mock(CodelistIndexCache.class);
      cache.tenant=str(v.get("receipt"),"tenant");
      when(cache.compile(anyString(),anyString(),any(),any())).thenReturn(CodelistResolverTest.resolver(v));
      Map<String,Object> leaf=Map.of("sourceField",field,"targetPropertyIri",property,"transform","VALUE_MAP_V2",
          "valueMapRef",str(rule,"valueMapRef"),"codelist",v.required("published"),"descriptor",v.required("descriptor"),
          "dependsOn",v.at("/proposal/dependsOn"));
      var config=Map.<String,Object>of("propertyMappings",List.of(leaf),
          "publishedBundle",Map.of("extensions",List.of(CodelistResolver.PROFILE)),
          "expectedFieldNames",JSON.convertValue(v.at("/schema/fields"),List.class));
      var mapping=new ConfiguredValueMapping(config,ValuePins.EMPTY,List.of(),cache,str(v.get("receipt"),"sourceId"));
      for(var c:v.required("cases")){
        var input=c.required("input");
        var data=new HashMap<String,Object>();
        data.put(field,JSON.convertValue(input.get("original"),Object.class));
        for(var dep:v.at("/proposal/dependsOn"))data.put(dep.asText(),input.path(dep.asText()).textValue());
        for(boolean partial:List.of(false,true)){
          var mapped=mapping.apply(data,1);
          var proofs=mapping.resolve(data,input.path("observedAt").textValue(),mapped,partial);
          assertEquals(c.required("expected"),proofs.get(property));
          assertEquals(c.at("/expected/iri").textValue(),mapped.get(property));
        }
      }
      assertTrue(mapping.resolve(Map.of(),null,new HashMap<>(),true).isEmpty());
      if(n==6)assertThrows(LotRuntime.Transient.class,()->mapping.resolve(Map.of(field,"x"),Instant.now().toString(),new HashMap<>(),true));
    }
  }
}
