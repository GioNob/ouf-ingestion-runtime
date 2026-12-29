package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;

class VisibleListsTest {
  private static final String SEARCH="ouf.ingestion.issue.search";
  private final MockHttpServletRequest request=new MockHttpServletRequest();
  private final JdbcClient sql=mock(JdbcClient.class);
  private final TrustedAuthorizationContext auth=new TrustedAuthorizationContext();
  private final RuntimeIssueService issues=new RuntimeIssueService(sql,LotJson.JSON);
  private final RuntimeIssueTrustedHumanApi ordinary=new RuntimeIssueTrustedHumanApi(issues,auth);
  private final OperationalAwarenessService service=spy(new OperationalAwarenessService(sql));
  private final OperationalAwarenessApi api=new OperationalAwarenessApi(service,issues,auth);
  private final LocalAuthorization engine;

  VisibleListsTest()throws Exception{
    TestAuthorization.bind(request,"reader","HUMAN",Set.of(SEARCH,"operations.incident.read","operations.status.read","ingestion.operations.read"));
    engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    install(2,"reader","B");
  }

  private void install(int version,String subject,String source)throws Exception{
    var bundle=engine.currentSnapshot().bundle();
    var grants=new ArrayList<Grant>();
    for(var g:bundle.grants())if(g.grantId().startsWith("deny:"))grants.add(g);
    for(var g:bundle.grants())if(g.grantId().startsWith("grant:")){
      grants.add(new Grant(g.grantId(),g.capabilityId(),g.tenantId(),"reader",null,null,g.validFrom(),g.validUntil(),
          new GrantConstraints("ALLOW",null,null,null,Map.of(),Set.of(),g.capabilityId().equals(SEARCH)?Set.of():Set.of("TENANT_OPERATIONAL"),null,Set.of(),null)));
      grants.add(new Grant("deny:"+version+":"+g.capabilityId(),g.capabilityId(),g.tenantId(),subject,null,null,g.validFrom(),g.validUntil(),
          new GrantConstraints("DENY",null,null,null,Map.of("sourceRef",source),Set.of(),Set.of(),null,Set.of(),null)));
    }
    TestAuthorization.install(engine,new PolicyBundle(bundle.bundleId(),version,bundle.publishedAt(),bundle.capabilities(),grants));
  }

  private Map<String,Object> row(String source){
    return Map.of("source_ref",source,"incident_id",UUID.randomUUID(),"lifecycle_state","OPEN");
  }

  private void results(String table,List<Map<String,Object>> rows){
    var query=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(sql.sql(contains(table))).thenReturn(query);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(query.query()).thenReturn(result);
    var batch=table.equals("runtime_issue") || table.equals("schema_observation")?512:51;
    when(result.listOfRows()).thenReturn(rows.subList(0,Math.min(batch,rows.size())),
        rows.subList(Math.min(batch,rows.size()),rows.size()),List.of());
  }

  private Map<String,Object> page(String route,List<Map<String,Object>> rows){
    var q=new OperationalAwarenessApi.Query(null,null,null,50);
    return switch(route){
      case "search" -> {results("runtime_issue",ordinaryRows(rows,"issue_id"));yield ordinary.search(null,null,null,null,50,request);}
      case "observations" -> {results("schema_observation",ordinaryRows(rows,"observation_id"));yield ordinary.observations(null,null,50,request);}
      case "history","status" -> {
        boolean history=route.equals("history");
        if(!history)results("periodic_reservation",List.of());
        results(history?"history.*":"current_status",rows.stream().<Map<String,Object>>map(row->new LinkedHashMap<>(row)).toList());
        yield history?api.history(q,request):api.status(q,request);
      }
      default -> throw new AssertionError();
    };
  }

  @ParameterizedTest @ValueSource(strings={"search","observations","history","status"})
  void aDeniedBatchCannotHideTheNextVisibleRow(String route){
    var rows=new ArrayList<>(Collections.nCopies(512,row("B")));
    rows.add(row("A"));
    var page=page(route,rows);
    assertEquals(1,((List<?>)page.get("items")).size());
    assertEquals(false,page.get("truncated"));
  }

  private List<Map<String,Object>> ordinaryRows(List<Map<String,Object>> rows,String key){
    return rows.stream().map(row->Map.of("source_id",row.get("source_ref"),key,row.get("incident_id"))).toList();
  }

  @ParameterizedTest @ValueSource(strings={"search","observations","history","status"})
  void onlyVisibleRowsConsumeTheLimit(String route){
    var rows=new ArrayList<Map<String,Object>>();
    for(int i=0;i<50;i++)rows.add(row("A"));
    var fifty=page(route,rows);
    rows.addFirst(row("B"));
    assertEquals(fifty,page(route,rows));
    assertEquals(50,((List<?>)fifty.get("items")).size());
    assertEquals(false,fifty.get("truncated"));
    if(route.equals("search"))assertEquals(50L,fifty.get("total"));
    rows.add(row("A"));
    var more=page(route,rows);
    assertEquals(50,((List<?>)more.get("items")).size());
    assertEquals(true,more.get("truncated"));
    assertEquals(true,more.get("partial"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void hiddenTailDoesNotChangeTheResponse(boolean summary){
    var q=new OperationalAwarenessApi.Query(null,null,null,1);
    var a=row("A");
    doReturn(List.of(a),List.of(a,row("B"))).when(service).incidentBatch(any(),any(),any(),eq(2),any(),isNull());
    doReturn(List.of()).when(service).incidentBatch(any(),any(),any(),eq(512),any(),any());
    var first=summary?api.summary(q,request):api.incidents(q,request);
    assertEquals(first,summary?api.summary(q,request):api.incidents(q,request));
    assertEquals(1L,first.get("openIncidents"));
  }

  @ParameterizedTest @CsvSource({"true,true","true,false","false,true","false,false"})
  void policyChangesInsideSecondBatch(boolean revoke,boolean summary){
    ServletAuthorization.resolve(request); // an upstream adapter has already pinned the old snapshot
    var q=new OperationalAwarenessApi.Query(null,null,null,1);
    var first=List.of(row("A"),row("A"));
    doReturn(first).when(service).incidentBatch(any(),any(),any(),eq(2),any(),isNull());
    doAnswer(call->{if(engine.currentSnapshot().bundle().version()==2)install(3,revoke?"reader":"other","A");return List.of();})
        .when(service).incidentBatch(any(),any(),any(),eq(512),any(),any());
    var page=summary?api.summary(q,request):api.incidents(q,request);
    assertEquals(revoke?0L:2L,page.get("total"));
    assertEquals(revoke?0L:2L,page.get("openIncidents"));
    assertEquals(revoke?0:1,page.get("returned"));
    if(!revoke)assertTrue(page.toString().contains("fixture:3:operations."+(summary?"status":"incident")+".read"));
  }
}
