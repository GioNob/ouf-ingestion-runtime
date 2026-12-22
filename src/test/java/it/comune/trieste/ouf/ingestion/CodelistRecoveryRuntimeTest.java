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
  @Test void V21_V23_V25_reconcileBeforeResend()throws Exception{
    var v=CodelistResolverTest.vector(13);
    var request=v.required("request");
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var db=mock(CodelistRecoveryRepository.class);
    var cache=mock(CodelistIndexCache.class);
    var worker=new CodelistRecoveryWorker(db,cache,owner);
    var first=claim(request,1,null);
    when(owner.status(eq(request),anyLong())).thenReturn("CURRENT");
    var input=v.at("/cases/0/input");
    when(owner.authorizedRead(request,1)).thenReturn(new CodelistRecoveryWorker.Input(
        v.required("published"),v.required("descriptor"),input.required("original"),str(input,"observedAt"),input));
    when(cache.compileRecovery(any(),any(),any(),any())).thenReturn(CodelistResolverTest.resolver(v));
    when(owner.apply(eq(request),any(),eq(1L))).thenThrow(new LotRuntime.Transient(null));
    worker.run(first);
    verify(cache).compileRecovery(eq(first),eq(v.required("published")),eq(v.required("descriptor")),any());
    var saved=ArgumentCaptor.forClass(JsonNode.class);
    verify(db).prepare(eq(first),saved.capture());
    var prepared=saved.getValue();
    assertEquals(v.at("/completion/value"),prepared.required("value"));
    var restarted=claim(request,2,prepared);
    when(owner.status(request,2)).thenReturn("SUPERSEDED");
    when(owner.reconcile(request,2)).thenReturn(Optional.of(prepared));
    worker.run(restarted);
    verify(db).finish(restarted,prepared);
    verify(owner,times(1)).apply(any(),any(),anyLong());
  }
  private static CodelistRecoveryRepository.Claim claim(JsonNode r,long fence,JsonNode prepared){
    return new CodelistRecoveryRepository.Claim(str(r,"tenant"),str(r,"sourceId"),CodelistRecoveryWorker.key(r),
        fence,r,null,prepared,CodelistRecovery.ready(Instant.EPOCH).reserve(Instant.EPOCH),null);
  }
  @Test void V26_V27_V28_noReadAfterRevocationOrSupersession()throws Exception{
    var request=CodelistResolverTest.vector(14).required("request");
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var db=mock(CodelistRecoveryRepository.class);
    for(String state:List.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET")){
      when(owner.status(request,1)).thenReturn(state);
      new CodelistRecoveryWorker(db,null,owner).run(claim(request,1,null));
      verify(db).finish(any(),argThat(result->state.equals(result.path("result").textValue()) && !result.has("value")));
    }
    verify(owner,never()).authorizedRead(any(),anyLong());
    verify(owner,never()).apply(any(),any(),anyLong());
  }
  @Test void V33_capacity()throws Exception{
    var c=CodelistResolverTest.vector(18).required("capacity");
    assertFalse(CodelistRecoveryRepository.admits(c.path("retained").asLong(),c.path("incoming").asLong(),c.path("limit").asLong()));
  }
}
