package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.ingestion.LotJson.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.server.ResponseStatusException;

class LiveIncidentTest {
  private final JdbcClient sql=mock(JdbcClient.class);
  private final TrustedAuthorizationContext.Context actor=mock(TrustedAuthorizationContext.Context.class,RETURNS_DEEP_STUBS);
  private final RuntimeIssueService issues=new RuntimeIssueService(sql,JSON);

  static TrustedAuthorizationContext.Context searchReader(String tenant){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class);
    when(owner.decide(eq(RuntimeIssueService.SEARCH),argThat(r->tenant.equals(r.tenantId()))))
        .thenReturn(new it.comune.trieste.ouf.authorization.AuthorizationPolicy.AuthorizationDecision(
            true,"ALLOW","decision","test",1));
    return new TrustedAuthorizationContext.Context("operator","HUMAN",tenant,Set.of(RuntimeIssueService.SEARCH),"decision",owner);
  }

  @Test void bothOwnerWaitsExcludedFromManualTransition(){
    var write=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(sql.sql(anyString())).thenReturn(write);
    for(String target:List.of("RESOLVED","DISMISSED")){
      var conflict=assertThrows(ResponseStatusException.class,()->issues.close(UUID.randomUUID(),target,"reason",1,actor,"corr"));
      assertEquals(409,conflict.getStatusCode().value());
    }
    verify(sql,times(2)).sql(argThat(q->q.contains("ING_CODELIST_FIRST_LOT_WAIT") && q.contains("ING_CODELIST_RECOVERY_WAIT")));
  }

  private void rows(String table,List<Map<String,Object>> rows){
    var query=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(sql.sql(contains(table))).thenReturn(query);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(query.query()).thenReturn(result);
    when(result.listOfRows()).thenReturn(rows).thenReturn(List.of());
  }
  private List<Map<String,Object>> open(int n){
    return java.util.stream.IntStream.range(0,n).mapToObj(i->Map.<String,Object>of("incident_id",UUID.randomUUID(),
        "source_ref","src","lifecycle_state","OPEN","evidence_ref","private")).toList();
  }
  @Test void ordinarySearchReportsAuthorizedTotal(){
    when(actor.tenantId()).thenReturn("tenant");
    when(actor.owner().decide(anyString(),any()).allowed()).thenReturn(true);
    var records=open(51).stream().map(row->Map.<String,Object>of("issue_id",row.get("incident_id"))).toList();
    rows("runtime_issue",records);
    var page=issues.searchPage("OPEN",null,null,null,50,actor).response();
    assertEquals(true,page.get("partial"));
    assertEquals(51L,page.get("total"));
    assertEquals(50,page.get("returned"));
    assertFalse(JSON.valueToTree(page).at("/items/0").has("total_count"));
  }

  @Test void hiddenFirstPageDoesNotConsumeVisibleLimitOrInflateTotals(){
    var decision=actor.owner().decide(anyString(),any());
    when(actor.tenantId()).thenReturn("tenant");
    when(actor.decisionRef()).thenReturn("decision");
    when(decision.permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    when(decision.allowed()).thenReturn(false,false,true,true,false);
    var service=spy(new OperationalAwarenessService(sql));
    var hidden=open(2);
    var more=new ArrayList<>(open(1));
    more.add(Map.of("incident_id",UUID.randomUUID(),"lifecycle_state","RESOLVED"));
    more.add(Map.of("incident_id",UUID.randomUUID(),"lifecycle_state","RESOLVED"));
    doReturn(hidden).when(service).incidentBatch(null,null,null,2,actor,null);
    doReturn(more).when(service).incidentBatch(null,null,null,512,actor,hidden.getLast());
    var page=service.liveIncidents("operations.incident.read",null,null,null,1,actor);
    assertEquals("REDACTED",page.get("authorization"));
    assertEquals(2L,page.get("total"));
    assertEquals(1L,page.get("openIncidents"));
    assertEquals(true,page.get("truncated"));
    assertEquals(1,page.get("returned"));
    assertEquals(more.getFirst().get("incident_id").toString(),JSON.valueToTree(page).at("/items/0/incident_id").asText());
  }

  @Test void summaryCountsBeyondLimitIncludingSpaceButNeverHiddenRows(){
    var decision=actor.owner().decide(anyString(),any());
    when(actor.tenantId()).thenReturn("tenant");
    when(actor.decisionRef()).thenReturn("decision");
    when(decision.allowed()).thenReturn(true);
    when(decision.permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var service=new OperationalAwarenessService(sql);
    for(int limit:List.of(50,1)){
      for(int storage:List.of(0,1)){
        rows("codelist_storage_alert",open(storage));
        rows("runtime_issue",open(limit+1-storage));
        var page=service.summary(null,null,limit,actor);
        assertEquals(true,page.get("partial"));
        assertEquals("AUTHORIZED",page.get("authorization"));
        assertEquals(true,page.get("truncated"));
        assertEquals(limit,page.get("returned"));
        assertEquals(limit+1L,page.get("total"));
        assertEquals(limit+1L,page.get("openIncidents"));
        assertEquals(limit,JSON.valueToTree(page).path("items").size());
      }
    }
    when(decision.allowed()).thenReturn(false);
    rows("runtime_issue",open(2));
    var hidden=service.summary(null,null,1,actor);
    assertEquals("REDACTED",hidden.get("authorization"));
    assertEquals(0L,hidden.get("total"));
    assertEquals(0L,hidden.get("openIncidents"));
    assertEquals(false,hidden.get("truncated"));
  }

  @Test void readerOfOneSourceGetsACompleteAnswerForIt(){
    when(actor.tenantId()).thenReturn("tenant");
    when(actor.decisionRef()).thenReturn("decision");
    when(actor.owner().decide(anyString(),any()).permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var decision=actor.owner().decide(anyString(),any());
    when(actor.owner().decide(anyString(),any())).thenAnswer(call->{
      var resource=call.<it.comune.trieste.ouf.authorization.ResourceContext>getArgument(1);
      when(decision.allowed()).thenReturn(resource!=null && "one".equals(resource.attributes().get("sourceRef")));
      return decision;
    });
    var service=new OperationalAwarenessService(sql);
    var mine=List.of(Map.<String,Object>of("source_ref","one"));
    for(var rows:List.of(mine,List.<Map<String,Object>>of())){
      assertEquals("AUTHORIZED",service.listPage("one",rows,10,actor).get("authorization"));
      assertEquals(false,service.listPage("one",rows,10,actor).get("partial"));
      assertEquals("AUTHORIZED",service.envelope("ingestion.operations.read","one",rows,actor).get("authorization"));
    }
    // Without a source, or on a forbidden one, the answer is limited whether or not rows exist.
    assertEquals("REDACTED",service.listPage(null,mine,10,actor).get("authorization"));
    for(var rows:List.of(List.of(Map.<String,Object>of("source_ref","two")),List.<Map<String,Object>>of())){
      var hidden=service.listPage("two",rows,10,actor);
      assertEquals("REDACTED",hidden.get("authorization"));
      assertEquals(List.of(),hidden.get("items"));
    }
  }
}
