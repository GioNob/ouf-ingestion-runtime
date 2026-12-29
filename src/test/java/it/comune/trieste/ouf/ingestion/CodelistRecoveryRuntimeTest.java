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
  static ObjectNode terminal(String status,long fence){
    ObjectNode reply=CodelistExchangeTest.fixture("PROBE_READ").at("/response/body").deepCopy();
    return reply.put("contract","ouf.codelist.probe-read-terminal.v1").put("healthy",false)
        .put("status",status).put("fence",fence);
  }
  static CodelistGateway gateway(JsonNode request,JsonNode reply,long fence){
    var client=spy(new CodelistGateway(new org.springframework.mock.env.MockEnvironment()
        .withProperty("ouf.ingestion.activation.tenant-id",str(request,"tenant"))));
    doReturn(reply).when(client).post("PROBE_READ",CodelistGateway.command("READ",request,fence,null,true));
    return client;
  }
  @Test void onlyReadProbeAcceptsTheVersionedTerminal(){
    var reply=terminal("REVOKED",1);
    for(String name:List.of("READ","PROBE_RECHECK","PROBE_MANDATE","PROBE_SNAPSHOT"))
      assertThrows(RuntimeException.class,()->CodelistExchange.response(name,200,reply),name);
    // The old Ingestion client maps this validation failure on a probe to a transient wait.
    assertThrows(FrozenContractValidator.ContractViolation.class,()->CodelistExchange.validate("readyREAD",reply));
    var read=CodelistExchangeTest.fixture("READ").at("/request/body");
    assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(read,reply));
    assertThrows(RuntimeException.class,()->CodelistExchange.response("PROBE_READ",503,reply));
    assertSame(reply,CodelistExchange.response("PROBE_READ",200,reply));
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"REVOKED","DELETED","SUPERSEDED","STALE_TARGET"})
  void terminalProbeCompletesWithoutReadOrNewSession(String status){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    for(boolean spent:List.of(false,true)){
      long fence=spent?3_000_000_000L:2;
      var claim=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
          CodelistRecoveryWorker.key(request),fence,request,null,null,spent,spent?129:2);
      var owner=gateway(request,CodelistExchange.response("PROBE_READ",200,terminal(status,fence)),fence);
      var db=mock(CodelistRecoveryRepository.class);
      new CodelistRecoveryWorker(db,mock(CodelistIndexCache.class),owner).run(claim);
      var saved=ArgumentCaptor.forClass(JsonNode.class);
      verify(db).finish(eq(claim),saved.capture());
      verifyNoMoreInteractions(db);
      verify(owner,never()).read(any(),anyLong());
      var event=CodelistExchange.completion(request,saved.getValue());
      assertEquals(status,str(event,"result"));
      assertFalse(event.has("value"));
    }
  }
  @Test void uncertainProbeAlwaysWaits(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var command=CodelistGateway.command("READ",request,2,null,true);
    var t=terminal("REVOKED",2);
    for(var bad:List.of(t.deepCopy().put("requestHash",h(arr())),t.deepCopy().put("generation","different"),
        t.deepCopy().put("fence",1),t.deepCopy().put("fence",0),t.deepCopy().put("fence","2"),
        t.deepCopy().put("operation","MANDATE"),t.deepCopy().put("dependency","SOURCE"),
        t.deepCopy().set("pin",obj().put("cursor","other")),t.deepCopy().put("authorized",false),
        t.deepCopy().put("healthy",true),t.deepCopy().put("status","CURRENT"),t.deepCopy().put("status","UNKNOWN"),
        without(t,"pin"),without(t,"healthy"),without(t,"contract"),t.deepCopy().put("contract","unknown"),
        t.deepCopy().put("original","unexpected"))){
      assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(command,bad));
    }
    for(long invalid:List.of(0L,9007199254740992L)){
      var sameFence=CodelistGateway.command("READ",request,invalid,null,true);
      assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(sameFence,terminal("REVOKED",invalid)));
    }
    for(String field:List.of("operation","dependency","pin")){
      ObjectNode wrong=command.deepCopy();
      if(field.equals("pin"))wrong.withObject("/pin").put("cursor","other");
      else wrong.put(field,"other");
      var echoed=t.deepCopy();
      echoed.set(field,wrong.required(field));
      assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(wrong,echoed));
    }
  }
  @Test void oldUdpUnavailableOrDifferentFenceKeepsSpentWorkPaused(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var claim=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),129,request,null,null,true,129);
    var owner=gateway(request,terminal("REVOKED",128),129);
    var db=mock(CodelistRecoveryRepository.class);
    var worker=new CodelistRecoveryWorker(db,mock(CodelistIndexCache.class),owner);
    worker.run(claim);
    doAnswer(call->{CodelistExchange.status(503,List.of("7200"));return null;})
        .when(owner).post(eq("PROBE_READ"),any());
    worker.run(claim);
    var failures=ArgumentCaptor.forClass(LotRuntime.Transient.class);
    verify(db,times(2)).pause(eq(claim),failures.capture());
    assertEquals(Duration.ofHours(2),failures.getValue().after);
    assertEquals(LotFailure.Reason.SERVICE,LotFailure.of(failures.getValue()).reason());
    verifyNoMoreInteractions(db);
    verify(owner,never()).read(any(),anyLong());
  }
  @Test void spentRecheckOnlyProbesAndReservesQuarterHourRetry(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var claim=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),129,request,null,null,true,129);
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    when(owner.probeRead(request,129)).thenThrow(new LotRuntime.Transient(null));
    var sql=mock(org.springframework.jdbc.core.JdbcTemplate.class);
    when(sql.update(anyString(),any(Object[].class))).thenReturn(1);
    var store=new CodelistRecoveryRepository(sql,null,2);
    new CodelistRecoveryWorker(store,mock(CodelistIndexCache.class),owner).run(claim);
    verify(owner).probeRead(request,129);
    verifyNoMoreInteractions(owner);
    verify(sql).update(contains("due=clock_timestamp()+greatest"),eq("PENDING"),eq(0L),eq(0L),eq(900),
        anyLong(),eq(claim.tenant()),eq(claim.source()),eq(claim.key()),eq(claim.fence()));
  }
  @Test void olderRelayRejectionCannotCloseAProbe(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    var client=gateway(request,terminal("REVOKED",2),2);
    for(int status:List.of(409,413,422)){
      doThrow(new CodelistExchange.Refusal(status)).when(client).post(eq("PROBE_READ"),any());
      assertThrows(LotRuntime.Transient.class,()->client.probeRead(request,2));
    }
  }
  @Test void currentProbeAfterExhaustionOnlyResumes(){
    var request=CodelistExchangeTest.fixture("RECHECK").at("/request/body");
    ObjectNode current=CodelistExchangeTest.fixture("PROBE_READ").at("/response/body").deepCopy();
    current.put("fence",129);
    var claim=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),129,request,null,null,true,129);
    var owner=gateway(request,current,129);
    var db=mock(CodelistRecoveryRepository.class);
    new CodelistRecoveryWorker(db,mock(CodelistIndexCache.class),owner).run(claim);
    verify(db).resume(claim,h(current));
    verifyNoMoreInteractions(db);
    verify(owner,never()).read(any(),anyLong());
  }
  @Test void incidentListAndExplanationUseTheSameSafeReason(){
    var id=UUID.randomUUID();
    var actor=mock(TrustedAuthorizationContext.Context.class,RETURNS_DEEP_STUBS);
    when(actor.tenantId()).thenReturn("tenant-a");
    when(actor.decisionRef()).thenReturn("decision");
    var decision=actor.owner().decide(anyString(),any());
    when(decision.allowed()).thenReturn(true);
    when(decision.permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var sql=mock(org.springframework.jdbc.core.simple.JdbcClient.class);
    var view=new OperationalAwarenessService(sql);
    var service=spy(new RuntimeIssueService(sql,JSON));
    for(var entry:Map.of("REVOKED","Il vocabolario è stato ritirato.",
        "DELETED","Il vocabolario è stato eliminato.",
        "SUPERSEDED","Il vocabolario è stato sostituito.",
        "STALE_TARGET","La versione richiesta del vocabolario non è più attuale.").entrySet()){
      String code="ING_CODELIST_"+entry.getKey();
      var row=Map.<String,Object>of("incident_id",id,"error_code",code,"lifecycle_state","RESOLVED",
          "impact_summary","generic","evidence_ref","private");
      var items=JSON.valueToTree(view.envelope("operations.incident.read",List.of(row),actor)).required("items");
      assertEquals(entry.getValue(),items.at("/0/impact_summary").textValue());
      assertFalse(items.get(0).has("evidence_ref"));
      doReturn(Map.of("issue_id",id,"issue_code",code,"status","RESOLVED","resolution_reason","private"))
          .when(service).get(id,actor);
      var explanation=service.explain(id,actor);
      assertEquals(entry.getValue(),explanation.get("personMessage"));
      assertEquals(entry.getValue(),explanation.get("impactSummary"));
      assertEquals("NONE",explanation.get("recommendedAction"));
    }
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
