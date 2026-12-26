package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;
import org.mockito.ArgumentCaptor;

class CodelistRecoveryRuntimeTest {
  @Test void spentRecheckOnlyProbesAndReservesQuarterHourRetry(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var claim=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),129,request,null,null,true,129);
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    when(owner.probe("READ",request,null,129)).thenThrow(new LotRuntime.Transient(null));
    var sql=mock(org.springframework.jdbc.core.JdbcTemplate.class);
    when(sql.update(anyString(),any(Object[].class))).thenReturn(1);
    var store=new CodelistRecoveryRepository(sql,null,2);
    new CodelistRecoveryWorker(store,mock(CodelistIndexCache.class),owner).run(claim);
    verify(owner).probe("READ",request,null,129);
    verifyNoMoreInteractions(owner);
    verify(sql).update(contains("due=clock_timestamp()+greatest"),eq("PENDING"),eq(0L),eq(0L),eq(900),
        anyLong(),eq(claim.tenant()),eq(claim.source()),eq(claim.key()),eq(claim.fence()));
  }
  @Test void V21_V23_V25_readThenCompleteLocally(){
    var v=CodelistExchangeTest.fixture("RECHECK");
    var request=v.at("/request/body");
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var db=mock(CodelistRecoveryRepository.class);
    var cache=mock(CodelistIndexCache.class);
    var worker=new CodelistRecoveryWorker(db,cache,owner);
    var first=claim(request,1,null);
    var data=CodelistExchangeTest.fixture("READ").at("/response/body");
    when(owner.read(request,1)).thenReturn(data);
    when(cache.target(request)).thenReturn(data.required("published"));
    var index=CodelistSemanticClient.assemble(data.at("/published/rule/vocabulary"),
        CodelistExchangeTest.fixture("MANIFEST_I").at("/response/body"),
        (i,d)->CodelistExchangeTest.fixture("PAGE_I").at("/response/body/concepts"));
    when(cache.compile(anyString(),anyString(),any(),any())).thenReturn(
        new CodelistResolver(data.required("published"),data.required("descriptor"),index,null));
    worker.run(first);
    verify(cache).verifyRecoveryGeneration(str(request,"tenant"),str(request,"sourceId"),
        data.required("published"),request.required("target"));
    var saved=ArgumentCaptor.forClass(JsonNode.class);
    verify(db).finish(eq(first),saved.capture());
    assertEquals(v.at("/response/body/value"),saved.getValue().required("value"));
    verify(owner).read(request,1);
    verifyNoMoreInteractions(owner);
  }
  private static CodelistRecoveryRepository.Claim claim(JsonNode r,long fence,JsonNode prepared){
    return new CodelistRecoveryRepository.Claim(str(r,"tenant"),str(r,"sourceId"),CodelistRecoveryWorker.key(r),
        fence,r,null,prepared,false,1);
  }
  @Test void V26_V27_V28_noReadAfterRevocationOrSupersession()throws Exception{
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var db=mock(CodelistRecoveryRepository.class);
    for(String state:List.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET")){
      when(owner.read(request,1)).thenReturn(obj().put("status",state));
      new CodelistRecoveryWorker(db,mock(CodelistIndexCache.class),owner).run(claim(request,1,null));
      verify(db).finish(any(),argThat(result->state.equals(result.path("result").textValue()) && !result.has("value")));
    }
    verify(owner,times(4)).read(request,1);
    verifyNoMoreInteractions(owner);
  }
  @Test void V33_capacity()throws Exception{
    var c=CodelistResolverTest.vector(18).required("capacity");
    assertFalse(CodelistRecoveryRepository.admits(c.path("retained").asLong(),c.path("incoming").asLong(),c.path("limit").asLong()));
  }
}
