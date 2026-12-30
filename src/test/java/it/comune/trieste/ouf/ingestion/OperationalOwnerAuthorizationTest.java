package it.comune.trieste.ouf.ingestion;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.test.web.servlet.request.RequestPostProcessor;
import org.springframework.jdbc.core.simple.JdbcClient;
import java.util.*;

class OperationalOwnerAuthorizationTest {
 static RequestPostProcessor actor(boolean detail){return request->{
  TestAuthorization.bind(request,"reader","HUMAN",Set.of("operations.status.read","ingestion.operations.read",OperationalAwarenessService.QUARANTINES));
  var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);var old=engine.currentSnapshot().bundle();
  var grants=old.grants().stream().map(g->new Grant(g.grantId(),g.capabilityId(),g.tenantId(),g.subjectId(),g.servicePrincipalId(),g.organizationId(),g.validFrom(),g.validUntil(),new GrantConstraints("ALLOW",null,"operational",null,Map.of("sourceRef","source-a"),Set.of(),detail?Set.of("TENANT_OPERATIONAL"):Set.of(),null,Set.of(),null))).toList();
  try{TestAuthorization.install(engine,new PolicyBundle(old.bundleId(),2,old.publishedAt(),old.capabilities(),grants));}catch(Exception failure){throw new IllegalStateException(failure);}return request;
 };}
 @Test void sourceAndDetailConstraintsMinimizeBeforeHttpSerialization()throws Exception{
  var service=spy(new OperationalAwarenessService(mock(JdbcClient.class)));
  var rows=List.<Map<String,Object>>of(
    Map.of("source_ref","source-a","job_ref","a","evidence_ref","protected-a","recoveryAction","HUMAN_RESUME_OR_ABORT",
      "decisionDeadline","2030-01-01T00:00:00Z"),
    Map.of("source_ref","source-b","job_ref","hidden-b","recoveryAction","HUMAN_RESUME_OR_ABORT",
      "decisionDeadline","2030-01-02T00:00:00Z"));
  doReturn(rows).when(service).status(any(),anyInt(),any());
  doReturn(rows).when(service).history(any(),any(),anyInt(),any());
  var http=MockMvcBuilders.standaloneSetup(new OperationalAwarenessApi(service,mock(RuntimeIssueService.class),new TrustedAuthorizationContext())).build();
  http.perform(post("/api/internal/v1/ingestion/operations/status").with(actor(true))).andExpect(status().isOk()).andExpect(jsonPath("$.partial").value(true)).andExpect(jsonPath("$.items.length()").value(1)).andExpect(jsonPath("$.items[0].source_ref").value("source-a")).andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("hidden-b")))).andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("protected-a"))));
  http.perform(post("/api/internal/v1/ingestion/operations/status").with(actor(false))).andExpect(status().isOk()).andExpect(jsonPath("$.authorization").value("REDACTED")).andExpect(jsonPath("$.items.length()").value(0));
  for(String operation:List.of("status","history")){
   http.perform(post("/api/internal/v1/ingestion/operations/"+operation).with(actor(true))).andExpect(status().isOk())
     .andExpect(jsonPath("$.items.length()").value(1))
     .andExpect(jsonPath("$.items[0].recoveryAction").value("HUMAN_RESUME_OR_ABORT"))
     .andExpect(jsonPath("$.items[0].decisionDeadline").value("2030-01-01T00:00:00Z"))
     .andExpect(jsonPath("$.items[0].reviewUrl").doesNotHaveJsonPath())
     .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("2030-01-02T00:00:00Z"))));
  }
 }
 @Test void authorizedMcpProjectionPreservesPendingPublicationAndHistoricalIdentity()throws Exception{
  UUID first=UUID.randomUUID(),second=UUID.randomUUID();
  var pending=new LinkedHashMap<String,Object>(Map.of("source_ref","source-a","publication_id",second,"run_state","AWAITING_START","is_current_publication",true));pending.put("job_ref",null);
  var original=Map.<String,Object>of("source_ref","source-a","publication_id",first,"job_ref","old-run","run_state","SUCCEEDED","is_current_publication",false);
  var service=spy(new OperationalAwarenessService(mock(JdbcClient.class)));
  doReturn(List.of(pending)).when(service).status(any(),anyInt(),any());
  doReturn(List.of(pending,original)).when(service).history(any(),any(),anyInt(),any());
  var http=MockMvcBuilders.standaloneSetup(new OperationalAwarenessApi(service,mock(RuntimeIssueService.class),new TrustedAuthorizationContext())).build();
  http.perform(post("/api/internal/v1/ingestion/operations/status").with(actor(true))).andExpect(status().isOk())
    .andExpect(jsonPath("$.items[0].publication_id").value(second.toString())).andExpect(jsonPath("$.items[0].run_state").value("AWAITING_START"))
    .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("old-run"))));
  http.perform(post("/api/internal/v1/ingestion/operations/history").with(actor(true))).andExpect(status().isOk())
    .andExpect(jsonPath("$.items[0].is_current_publication").value(true)).andExpect(jsonPath("$.items[1].publication_id").value(first.toString()))
    .andExpect(jsonPath("$.items[1].is_current_publication").value(false));
 }
 @Test void denialCannotBecomeHealthySummary()throws Exception{
  var service=spy(new OperationalAwarenessService(mock(JdbcClient.class)));doReturn(List.of(Map.of("source_ref","source-b","lifecycle_state","OPEN"))).when(service).incidentBatch(any(),any(),any(),anyInt(),any(),isNull());
  var http=MockMvcBuilders.standaloneSetup(new OperationalAwarenessApi(service,mock(RuntimeIssueService.class),new TrustedAuthorizationContext())).build();
  http.perform(post("/api/internal/v1/ingestion/operations/summary").with(actor(true))).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("UNKNOWN")).andExpect(jsonPath("$.partial").value(true));
 }

 @Test void quarantineSummaryIsSourceScopedAndMinimized()throws Exception{
  var sql=mock(JdbcClient.class,RETURNS_DEEP_STUBS);
  var service=new OperationalAwarenessService(sql);
  var http=MockMvcBuilders.standaloneSetup(new OperationalAwarenessApi(service,mock(RuntimeIssueService.class),new TrustedAuthorizationContext())).build();
  String path="/api/internal/v1/ingestion/operations/quarantines";
  for(boolean detail:List.of(true,false)){
   http.perform(post(path).with(actor(detail)).contentType("application/json")
     .content("{\"sourceId\":\""+(detail?"source-b":"source-a")+"\"}")).andExpect(status().isForbidden());
  }
  verifyNoInteractions(sql);
  var rows=sql.sql(anyString()).param(eq("tenant"),anyString()).param("source","source-a").query();
  when(rows.listOfRows()).thenReturn(List.of(
    Map.of("run_id","private-a","source_id","source-a","reason_code","BAD_ROW","oldest_at",new java.sql.Timestamp(2000),"total",3L),
    Map.of("run_id","private-b","source_id","source-a","reason_code","BAD_ROW","oldest_at",new java.sql.Timestamp(1000),"total",2L),
    Map.of("run_id","private-c","source_id","source-b","reason_code","HIDDEN","oldest_at",new java.sql.Timestamp(0),"total",9L)));
  http.perform(post(path).with(actor(true)).contentType("application/json").content("{\"sourceId\":\"source-a\"}"))
    .andExpect(status().isOk()).andExpect(jsonPath("$.items.length()").value(1))
    .andExpect(jsonPath("$.items[0].reasonCode").value("BAD_ROW"))
    .andExpect(jsonPath("$.items[0].count").value(5))
    .andExpect(jsonPath("$.items[0].oldestAt").value("1970-01-01T00:00:01Z"))
    .andExpect(jsonPath("$.partial").value(true))
    .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("private"))));
 }

}
