package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotFailure.Reason.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.sun.source.tree.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

/** Exercise the production clients. Only the socket, credentials and quota timer are replaced. */
class OutboundFaultTest {
  record Reply<T>(int statusCode,HttpHeaders headers,T body) implements HttpResponse<T>,HttpResponse.ResponseInfo {
    public HttpRequest request(){return null;}
    public URI uri(){return null;}
    public Optional<HttpResponse<T>> previousResponse(){return Optional.empty();}
    public Optional<javax.net.ssl.SSLSession> sslSession(){return Optional.empty();}
    public HttpClient.Version version(){return HttpClient.Version.HTTP_1_1;}
  }
  private Reply<byte[]> reply;
  private boolean directReply;
  private int calls;
  private Duration requested;
  private CompletableFuture<HttpResponse<byte[]>> send(HttpRequest request,HttpResponse.BodyHandler<byte[]> handler){
    calls++;
    requested=request.timeout().orElseThrow();
    if(directReply)return CompletableFuture.completedFuture(reply);
    if(reply.statusCode()==0)return CompletableFuture.failedFuture(new ConnectException());
    if(reply.statusCode()==-1)throw new SecurityException("NO_POLICY_BUNDLE");
    var subscriber=handler.apply(reply);
    subscriber.onSubscribe(new Flow.Subscription(){
      public void request(long n){}
      public void cancel(){}
    });
    if(reply.body()==null)subscriber.onError(new java.io.IOException("unreadable"));
    else{
      subscriber.onNext(List.of(java.nio.ByteBuffer.wrap(reply.body())));
      subscriber.onComplete();
    }
    return subscriber.getBody().toCompletableFuture()
        .thenApply(bytes->new Reply<>(reply.statusCode(),reply.headers(),bytes));
  }
  private CodelistGateway gateway;
  private final Map<String,Runnable> routes=new LinkedHashMap<>();
  private void register(Path dir)throws Exception{register(dir,false);}
  @SuppressWarnings("unchecked")
  private void register(Path dir,boolean csv)throws Exception{
    var token=Files.writeString(dir.resolve("token"),"synthetic").toString();
    var env=new org.springframework.mock.env.MockEnvironment();
    var http=mock(HttpClient.class,withSettings().stubOnly());
    doAnswer(i->send(i.getArgument(0),i.getArgument(1))).when(http).sendAsync(any(),any());
    var fallback=new HttpGatewaySourceClient(http,URI.create("https://gateway"),JSON,
        Duration.ofSeconds(1),100,new GatewayPacing(k->null));
    var adapter=new VerticalSourceAdapter(fallback,JSON,null);
    routes.put("sourceFallback",()->adapter.parse(fallback.fetchPage("gateway://sources/src",Map.of(),"c",Duration.ofSeconds(1)).body()));
    var owner=new CodelistGateway(env);
    gateway=owner;
    env.withProperty("ouf.ingestion.activation.tenant-id","t1");
    ReflectionTestUtils.setField(owner,"http",http);
    for(var entry:CodelistExchange.ROUTES.properties()){
      if(!"I".equals(str(entry.getValue(),"from")))continue;
      String name=entry.getKey();
      var body=CodelistExchangeTest.fixture(name).required("request").required("body");
      String prefix="ouf.ingestion.codelist-"+switch(name){
        case "MANIFEST_I","PAGE_I" -> "semantic";
        case "MANDATE" -> "first-lot";
        case "READ","READ_CLOSED" -> "recovery";
        default -> name.startsWith("ARTIFACT_")?"artifact":name.toLowerCase(Locale.ROOT).replace('_','-');
      };
      env.withProperty(prefix+(prefix.endsWith("semantic")?"-index-url":"-url"),
          "https://gateway"+str(entry.getValue(),"path")).withProperty(prefix+"-token-file",token);
      routes.put(name,()->owner.post(name.equals("READ_CLOSED")?"READ":name,body));
    }
    var proof=PeriodicPreflight.of(CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body"));
    var scope=proof.scope();
    String tenant=str(scope,"tenant");
    var credentials=spy(new LotCredentials(dir,"synthetic",LotRuntime.Dispatch.DIRECT,csv?tenant:null,null));
    doReturn("synthetic").when(credentials).read(any(),any());
    doNothing().when(credentials).verify(any());
    doNothing().when(credentials).authorize(any(),any());
    var pacing=new GatewayPacing(k->null);
    for(String lane:List.of("lake","handoff","references","rowHandoff","checks","lotGroups"))
      ReflectionTestUtils.setField(pacing,lane,mock(GatewayPacing.Lane.class,withSettings().stubOnly()));
    var p=new PublicationGatewayClient(JSON,"https://gateway",token,tenant,this::send,pacing);
    var q=obj().set("scope",scope);
    routes.put("candidate",()->p.candidate(q,credentials));
    routes.put("lotHead",()->p.lotHead(scope,credentials));
    routes.put("csvLists",()->p.csvLists(obj().put("comparisonRef",COMPARISON).put("groupNo",1),credentials));
    routes.put("grant",()->p.grant(q,credentials));
    routes.put("receipt",()->p.receipt("src",q,credentials));
    routes.put("resolveBatch",()->p.resolveBatch(canonical(q)));
    routes.put("resolveOne",()->p.resolveOne(new ReferenceBatch.Pin(0,Map.of(),"id","1","1","1",null)));
    routes.put("discover",()->p.discover(""));
    routes.put("active",()->p.loadAndVerify("src"));
    routes.put("loadHistoricalAndVerify",()->p.loadHistoricalAndVerify("src","ref"));
    UUID run=UUID.randomUUID();
    routes.put("frozenConfiguration",()->p.frozenConfiguration("src",run,"abc"));
    routes.put("compatibility",()->p.compatibility("src",run,"abc"));
    routes.put("attestCompatibility",()->p.attestCompatibility("src",run,"abc",2));
    for(String path:List.of("mapping-evidence","mapping-bundles"))
      routes.put(path,()->p.mappingDocument("/api/internal/v1/onboarding/"+path+"/resolve?bundleRef=ref",credentials,LotRuntime.READ));
    for(String path:List.of("src/active","resolve?bundleRef=ref"))
      routes.put(path,()->p.mappingDocument("/api/onboarding/v1/runtime/publications/"+path,credentials,LotRuntime.READ));
    for(String target:List.of("onboarding","authorization"))
      routes.put(target,()->p.mappingDocument("/api/internal/v1/"+target+"/ingestion-decision?scopeHash="+"1".repeat(64),
          credentials,"ouf."+target+".ingestion-decision.read"));
    var installation=mock(MappingInstallation.class,withSettings().stubOnly());
    installation.bulk=LotBulkSettings.OFF;
    var activation=mock(PublishedActivation.class,withSettings().stubOnly());
    when(activation.tenantId()).thenReturn(tenant);
    when(installation.exchange(proof.body())).thenReturn(true);
    when(installation.verifyPeriodicPublication(activation,proof)).thenAnswer(i->{
      routes.get("src/active").run();throw new AssertionError();
    });
    routes.put("verifySlot",()->p.verifySlot(activation,proof,installation,()->{}));
    var e=new ExecutionGatewayClient(JSON,null,"https://gateway",token,pacing);
    e.configureExchange("https://exchange");
    for(String field:List.of("http","sourceHttp"))ReflectionTestUtils.setField(e,field,http);
    var lot=obj().put("ingestionRunId",run.toString());
    lot.set("scope",scope);
    String hash="1".repeat(64),id="api:"+hash;
    var doc=obj();
    doc.putObject("item").put("handoffId",id);
    doc.putObject("payload").put("handoffId",id);
    if(!csv)doc.withObject("/payload").put("apiObservation",true);
    routes.put(LotRuntime.HANDOFF,()->e.postLot(LotRuntime.HANDOFF,doc,csv?"handoff:"+hash:id,
        credentials,csv?"sha256:"+hash:null));
    for(String path:List.of(LotRuntime.UDP,LotRuntime.ONBOARDING))
      routes.put(path,()->e.postLot(path,doc,csv?"sha256:"+hash:id,credentials,null));
    var group=lot.deepCopy().put("lotId",run.toString());
    for(var request:List.of(LotBulkContract.original(group,new byte[]{'a'}),LotBulkContract.group(group,"sha256:"+hash,new byte[]{'{'}),
        LotBulkContract.manifest(group,obj(),obj().put("ref","lake://"+run).put("contentHash","sha256:"+hash).put("bytes",1),arr(),"sha256:"+hash),
        LotBulkContract.outcome(LotBulkContract.Route.UDP,new byte[]{'{'},"sha256:"+hash),
        LotBulkContract.outcome(LotBulkContract.Route.ONBOARDING,new byte[]{'{'},"sha256:"+hash)))
      routes.put(BULK+request.route(),()->e.startBulk(request,credentials,Duration.ofSeconds(installation.bulk.requestSeconds())).get());
    routes.put("lotOutcomes",()->e.lotOutcomes(lot,"0",credentials));
    routes.put("lotConclusions",()->e.lotConclusions(id,credentials));
    routes.put("lotRaw",()->e.lotRaw(lot,"type","obj",canonical(q),"raw:"+hash,credentials,"datalake.write"));
    routes.put("lotCsv",()->e.lotCsv(new ExecutionBundle("b","1","hash","src","CSV","object://a",
        Map.of("expectedSize",20,"expectedHash","sha256:"+hash)),credentials,CsvPublication.CONTENT_SCOPE));
    routes.put("lotSnapshot",()->MappingInput.snapshotBody(e.lotSnapshot("gateway://sources/src",Map.of(),credentials,"fetch").body()));
    routes.put("fetchPage",()->adapter.parse(e.fetchPage("gateway://sources/src",Map.of(),"c",Duration.ofSeconds(1)).body()));
    routes.put("status",()->e.status(tenant,"src",run,id));
    routes.put("reportConflict",()->e.reportConflict("src",run,id,
        new RuntimePorts.UdpOutcomePort.ConflictEvidence("api-page:"+run+"/1/1",hash)));
    routes.put("schemaNotice",()->e.schemaNotice("src",Map.of("frozenCheckpointRef","f")));
    routes.put("schemaNoticeV4",()->e.schemaNoticeV4("src",Map.of("incidentKey","i")));
  }

  private static final String BULK="bulk ";
  private static final String COMPARISON="10000000-0000-4000-8000-000000000001";
  private static final Set<String> TRANSPORT=Set.of("exchange","exchangeResponse","start","file","periodicWrite","get","getConfiguration");
  // The lot effects start in a block and wait later. Their waiting form is the route tested here.
  private static final Map<String,String> STARTED=Map.of("startLot","postLot","startRaw","lotRaw");

  // Parse the actual send sites, including overloads. A second call even in
  // an existing method changes the multiset. The path-taking wrappers have
  // their own caller inventory because their paths are supplied upstream.
  @Test void declaredExchanges(@TempDir Path dir)throws Exception{
    register(dir);
    var compiler=javax.tools.ToolProvider.getSystemJavaCompiler();
    var names=new ArrayList<String>();
    var builders=new ArrayList<String>();
    var sends=new ArrayList<String>();
    var dynamic=new ArrayList<String>();
    var posts=new HashSet<String>();
    try(var files=compiler.getStandardFileManager(null,null,java.nio.charset.StandardCharsets.UTF_8);
        var sources=Files.walk(Path.of("src/main/java"))){
      var units=files.getJavaFileObjectsFromPaths(sources.filter(p->p.toString().endsWith(".java")).toList());
      var task=(com.sun.source.util.JavacTask)compiler.getTask(null,files,null,List.of("-proc:none"),null,units);
      for(var unit:task.parse()){
        String file=Path.of(unit.getSourceFile().toUri()).getFileName().toString().replace(".java","");
        new com.sun.source.util.TreeScanner<Void,String>(){
          @Override public Void visitMethod(MethodTree method,String ignored){
            return super.visitMethod(method,method.getName().toString());
          }
          @Override public Void visitCase(CaseTree arm,String method){
            if("startLot".equals(method))for(var label:arm.getExpressions())posts.add(label.toString());
            return super.visitCase(arm,method);
          }
          @Override public Void visitMethodInvocation(MethodInvocationTree call,String method){
            String op=call.getMethodSelect().toString();
            if(op.endsWith("HttpRequest.newBuilder"))builders.add(file+"."+method);
            if(op.endsWith(".send") || op.endsWith(".sendAsync") || op.endsWith(".openConnection")
                || op.endsWith(".openStream"))sends.add(file+"."+method);
            if((file.equals("ExecutionGatewayClient") || file.equals("PublicationGatewayClient"))
                && TRANSPORT.contains(op)
                && !TRANSPORT.contains(method))
              names.add(STARTED.getOrDefault(method,method));
            if(op.endsWith(".mappingDocument") || op.equals("runtimeEnvelope") || op.endsWith(".fetchPage"))
              dynamic.add(file+"."+method);
            return super.visitMethodInvocation(call,method);
          }
        }.scan(unit,"");
      }
    }
    assertEquals(List.of("CodelistGateway.post","ExecutionGatewayClient.start",
        "ExecutionGatewayClient.startBulk","HttpGatewaySourceClient.fetch","PublicationGatewayClient.exchange"),builders.stream().sorted().toList());
    // Count each transport call as well as the wrapper that supplies the credentials.
    var expectedSends=new ArrayList<>(builders);
    expectedSends.addAll(List.of("ExecutionGatewayClient.start","ExecutionGatewayClient.startBulk","PublicationGatewayClient.exchange","PublicationGatewayClient.send",
        "LotRuntime.perform","LotBulkRuntime.perform","LotBulkRuntime.perform","LotBulkRuntime.outcome","LotBulkRuntime.groups"));
    assertEquals(expectedSends.stream().sorted().toList(),sends.stream().sorted().toList());
    assertEquals(List.of("MappingDecisions.gateway","MappingInstallation.fetch","MappingInstallation.fetch",
        "MappingInstallation.resolve","MappingInstallation.resolve","MappingInstallation.runtimeEnvelope","MappingInstallation.runtimeEnvelope",
        "MappingInstallation.verifiedDocuments","MappingInstallation.verifyPeriodicPublication",
        "VerticalSourceAdapter.bootstrapBlock","VerticalSourceAdapter.fetch","VerticalSourceAdapter.fetch",
        "VerticalSourceAdapter.readSchema"),dynamic.stream().sorted().toList());
    assertEquals(Set.of("LotRuntime.HANDOFF","LotRuntime.UDP","LotRuntime.ONBOARDING"),posts);
    // Non-lot object storage, generic source and legacy/row delivery are separate ports.
    for(String other:List.of("read","fetch","persist","deliver","deliver"))assertTrue(names.remove(other),other);
    assertTrue(names.remove("postLot"));
    names.addAll(List.of(LotRuntime.HANDOFF,LotRuntime.UDP,LotRuntime.ONBOARDING));
    for(var route:LotBulkContract.Route.values())names.add(BULK+route);
    assertTrue(names.remove("mappingDocument"));
    names.addAll(List.of("mapping-evidence","mapping-bundles","src/active","resolve?bundleRef=ref",
        "onboarding","authorization","verifySlot","sourceFallback"));
    CodelistExchange.ROUTES.properties().stream().filter(r->"I".equals(str(r.getValue(),"from")))
        .forEach(r->names.add(r.getKey()));
    assertEquals(Set.of("MANIFEST_I","PAGE_I","MANDATE","SNAPSHOT","READ","PROBE_MANDATE","PROBE_SNAPSHOT",
        "PROBE_READ","ARTIFACT_I_receipt","ARTIFACT_I_evidence","ARTIFACT_I_localMap","READ_CLOSED"),
        CodelistExchange.ROUTES.properties().stream().filter(r->"I".equals(str(r.getValue(),"from")))
            .map(Map.Entry::getKey).collect(java.util.stream.Collectors.toSet()));
    assertEquals(names.stream().sorted().toList(),routes.keySet().stream().sorted().toList());
  }

  @Test void everyDeclaredExchangeUsesItsRouteAndTheRemainingParentTime(@TempDir Path dir)throws Exception{
    register(dir);
    reply=new Reply<>(0,GatewayPacing.NO_HEADERS,null);
    for(var entry:routes.entrySet()){
      String route=entry.getKey();
      int seconds=switch(route){
        case "schemaNotice","schemaNoticeV4" -> 13;
        case "resolveBatch","resolveOne","discover","active","loadHistoricalAndVerify",
             "compatibility","status","reportConflict" -> 15;
        case "frozenConfiguration","attestCompatibility" -> 65;
        case "fetchPage","sourceFallback" -> 1; // caller and installation in this fixture
        case "lotSnapshot" -> 30;
        case "candidate","lotHead","csvLists","grant","receipt","mapping-evidence","mapping-bundles",
             "src/active","resolve?bundleRef=ref","onboarding","authorization","verifySlot",
             LotRuntime.HANDOFF,LotRuntime.UDP,LotRuntime.ONBOARDING,"lotOutcomes","lotConclusions","lotRaw","lotCsv" -> 40;
        default -> {
          assertTrue(route.startsWith(BULK) || CodelistExchange.ROUTES.has(route),route);
          yield 40;
        }
      };
      requested=null;
      assertThrows(RuntimeException.class,entry.getValue()::run,route);
      assertEquals(Duration.ofSeconds(seconds),requested,route);
      try(var scope=ExchangeDeadline.enter(ExchangeDeadline.after(Duration.ofMillis(750)))){
        requested=null;
        assertThrows(RuntimeException.class,entry.getValue()::run,route);
        assertNotNull(requested,route);
        assertTrue(requested.compareTo(Duration.ofMillis(750))<0,route);
      }
    }
  }

  @Test void unconfirmedSuccessAndQualifiedAlternatives(@TempDir Path dir)throws Exception{
    register(dir);
    var headers=HttpHeaders.of(Map.of("Cache-Control",List.of("no-store"),"Content-Type",List.of("application/json")),(k,v)->true);
    for(var entry:routes.entrySet()){
      String route=entry.getKey();
      int ok=Set.of("lotRaw","attestCompatibility","reportConflict","schemaNotice",LotRuntime.HANDOFF).contains(route)?201:200;
      for(byte[] body:List.of(new byte[0],new byte[]{'{'})){
        reply=new Reply<>(ok,headers,body);
        calls=0;
        var error=assertThrows(RuntimeException.class,()->ExchangeScope.run(true,()->{entry.getValue().run();return null;}),route);
        assertEquals(1,calls,route);
        // CSV is binary, and a different frozen size/hash proves different content.
        assertEquals(route.equals("lotCsv"),LotFailure.of(error).definitive(),route+" "+error);
      }
    }
    reply=new Reply<>(413,headers,canonical(obj().put("code","SEM_REFERENCE_BATCH_TOO_LARGE")));
    assertThrows(ReferenceBatch.TooLarge.class,()->ExchangeScope.run(true,()->{routes.get("resolveBatch").run();return null;}));
    reply=new Reply<>(409,headers,canonical(obj().put("code","UDP_RAW_REFERENCE_CHANGED")));
    assertThrows(LotRuntime.Transient.class,()->ExchangeScope.run(true,()->{routes.get("lotRaw").run();return null;}));
    assertFalse(ExchangeScope.active());
  }

  @Test void snapshotRelayWaitsAndKeepsServerDelay(@TempDir Path dir)throws Exception{
    register(dir);
    var headers=HttpHeaders.of(Map.of("Retry-After",List.of("7200"),"Cache-Control",List.of("no-store"),
        "Content-Type",List.of("application/json")),(k,v)->true);
    for(String name:List.of("SNAPSHOT","PROBE_SNAPSHOT")){
      for(int code:List.of(404,403,503,409,413,200)){
        reply=new Reply<>(code,headers,code==200?null:new byte[0]);
        var request=CodelistExchangeTest.fixture(name).at("/request/body/request");
        var failure=assertThrows(LotRuntime.Transient.class,()->{
          if("SNAPSHOT".equals(name))gateway.authorizedSnapshot(request,null,1);
          else gateway.probe("SNAPSHOT",request,null,1);
        },name);
        assertEquals(Duration.ofHours(2),failure.after);
      }
    }
  }

  @Test void snapshotProbeFitsEscapesAndMaximumFence(@TempDir Path dir)throws Exception{
    register(dir);
    var headers=HttpHeaders.of(Map.of("Cache-Control",List.of("no-store"),
        "Content-Type",List.of("application/json")),(k,v)->true);
    com.fasterxml.jackson.databind.node.ObjectNode proof=CodelistExchangeTest.fixture("PROBE_SNAPSHOT").at("/response/body").deepCopy();
    proof.put("generation","a:"+"\001".repeat(254)).put("fence",9007199254740991L);
    proof.withObject("/pin").put("cursor","\001".repeat(4096));
    assertEquals(26349,canonical(proof).length);
    CodelistExchange.validate("readySNAPSHOT",proof);
    assertSame(proof,CodelistExchange.response("PROBE_SNAPSHOT",200,proof));
    // Exercise the HTTP subscriber with a proof bound to the fixture request.
    var request=CodelistExchangeTest.fixture("PROBE_SNAPSHOT").at("/request/body/request");
    proof.put("generation",str(request,"generation")).put("requestHash",h(request));
    var encoded=canonical(proof);
    var padded=Arrays.copyOf(encoded,65537);
    Arrays.fill(padded,encoded.length,padded.length,(byte)' ');
    reply=new Reply<>(200,headers,Arrays.copyOf(padded,65536));
    assertEquals(h(proof),gateway.probe("SNAPSHOT",request,"\001".repeat(4096),9007199254740991L));
    reply=new Reply<>(200,headers,padded);
    assertThrows(LotRuntime.Transient.class,()->gateway.probe("SNAPSHOT",request,"\001".repeat(4096),9007199254740991L));
  }

  @Test void wrongMandateProofKeepsRetryAfter(@TempDir Path dir)throws Exception{
    register(dir);
    var headers=HttpHeaders.of(Map.of("Retry-After",List.of("7200"),"Cache-Control",List.of("no-store"),
        "Content-Type",List.of("application/json")),(k,v)->true);
    var request=CodelistExchangeTest.fixture("PROBE_MANDATE").at("/request/body/request");
    for(var body:new byte[][]{null,new byte[4097],new byte[]{'{'}}){
      reply=new Reply<>(200,headers,body);
      var wait=assertThrows(LotRuntime.Transient.class,routes.get("PROBE_MANDATE")::run);
      assertEquals(Duration.ofHours(2),wait.after);
    }
    for(String state:List.of("CURRENT","EXPIRED")){
      var proof=CodelistRecoveryRuntimeTest.mandateProbe(request,1,state);
      for(var wrong:List.of(proof.deepCopy().put("fence",2),proof.deepCopy().put("requestHash",h(arr())),
          proof.deepCopy().put("contract","ouf.codelist.probe-mandate-terminal.v2"))){
        reply=new Reply<>(200,headers,canonical(wrong));
        var wait=assertThrows(LotRuntime.Transient.class,routes.get("PROBE_MANDATE")::run);
        assertEquals(Duration.ofHours(2),wait.after);
      }
    }
  }

  @Test void unusableDeadlineDoesNotHoldTheSharedLane(){
    var pacing=new GatewayPacing(k->null);
    var headers=HttpHeaders.of(Map.of("Retry-After",List.of("999999999999999999")),(k,v)->true);
    var wait=assertInstanceOf(LotRuntime.Transient.class,
        CodelistExchange.failure(507,headers.allValues("Retry-After"),"error"));
    assertNull(wait.after);
    pacing.exchangeWait(pacing.references,headers,wait);
    assertDoesNotThrow(()->pacing.references.acquire());
  }

  // Without a route-specific proof. A completed non-JSON reply is not an interrupted transfer.
  private static LotFailure.Reason csvStatus(String route,int status,boolean interrupted){
    if(status==401)return TOKEN;
    if(status==403)return ACCESS;
    if(interrupted)return PENDING;
    if(status>=500 || status==408 || status==425 || status==429)return SERVICE;
    if(status==413 && route.equals("lotHead"))return CONFIGURATION;
    if(status==413 && route.equals(BULK+"GROUP"))return PENDING; // SPLIT, checked below
    return status==413 || status==422?INVALID:CONFIGURATION;
  }

  // CSV credentials select a different contract even for the same URL inside ExchangeScope.
  @Test void csvMatrix(@TempDir Path dir)throws Exception{
    register(dir,true);
    var csv=new ArrayList<>(List.of("candidate","lotHead","csvLists","grant","mapping-evidence","mapping-bundles",
        "src/active","resolve?bundleRef=ref","verifySlot","onboarding","authorization","lotCsv","lotRaw",
        "lotOutcomes","lotConclusions",LotRuntime.HANDOFF,LotRuntime.UDP,LotRuntime.ONBOARDING));
    for(var route:LotBulkContract.Route.values())csv.add(BULK+route);
    for(String route:csv){
      for(int status:List.of(400,401,403,404,405,408,409,410,411,413,418,422,425,429,451,499,500,502,503,504,507,599)){
        var plain=csvStatus(route,status,false);
        csvError(route,status,null,csvStatus(route,status,true));
        csvError(route,status,new byte[0],plain);
        csvError(route,status,new byte[]{'{'},plain);
        csvError(route,status,canonical(obj().put("code","UNKNOWN")),plain);
        // A real code on the wrong route or with the wrong status is not proof.
        boolean held=status==409 && Set.of("lotHead",LotRuntime.UDP,LotRuntime.HANDOFF,
            BULK+"ORIGINAL",BULK+"MANIFEST",BULK+"GROUP",BULK+"UDP").contains(route);
        csvError(route,status,canonical(obj().put("code","LOT_INSTALL_HELD")),held?LOT_INSTALL_HELD:plain);
      }
    }
    for(String route:List.of("candidate","grant","mapping-evidence","mapping-bundles","src/active","verifySlot",
        "resolve?bundleRef=ref","onboarding")){
      csvError(route,400,canonical(obj().put("code","CSV_HASH")),INVALID);
      csvError(route,409,canonical(obj().put("code","CSV_DRIFT")),INVALID);
    }
    csvError("authorization",409,canonical(obj().put("code","CSV_DRIFT")),CONFIGURATION);
    csvError("lotRaw",409,canonical(obj().put("code","UDP_RAW_PIN_DRIFT")),INVALID);
    csvError("lotRaw",409,canonical(obj().put("code","UDP_RAW_REFERENCE_CHANGED")),CONFIGURATION);
    csvError(LotRuntime.HANDOFF,409,canonical(obj().put("code","UDP_HANDOFF_EVIDENCE_CONFLICT")),INVALID);
    csvError(LotRuntime.HANDOFF,409,canonical(obj().put("code","UDP_LOT_PREDECESSOR_PENDING")),CONFIGURATION);
    csvError("csvLists",400,canonical(obj().put("status","REJECTED").put("code","ROW_ARGUMENTS")),INVALID);
    csvError("csvLists",409,canonical(obj().put("status","REJECTED").put("code","CSV_BASE_CHANGED")),CSV_BASE_CHANGED);
    csvError("csvLists",410,canonical(obj().put("status","REJECTED").put("code","CSV_WITHDRAWN")),REVOKED);
    var blocked=obj().put("state","BLOCKED").put("code","CSV_AUTHORITY");
    csvError("csvLists",403,canonical(blocked.put("comparisonRef",UUID.randomUUID().toString())),ACCESS);
    csvError("csvLists",403,canonical(blocked.put("comparisonRef",COMPARISON)),INVALID);
    for(String route:List.of(LotRuntime.UDP,LotRuntime.ONBOARDING,BULK+"UDP",BULK+"ONBOARDING")){
      boolean udp=route.equals(LotRuntime.UDP) || route.equals(BULK+"UDP");
      csvError(route,400,canonical(obj().put("code","ROW_ARGUMENTS")),INVALID);
      csvError(route,409,canonical(obj().put("code","UDP_LOT_CONFLICT")),udp?INVALID:CONFIGURATION);
      csvError(route,409,canonical(obj().put("code","ONB_LOT_OUTCOME_CONFLICT")),udp?CONFIGURATION:INVALID);
      if(!udp){
        var receipt=obj().put("code","ONB_LOT_OUTCOME_CONFLICT").put("receiptRef","registered");
        csvError(route,409,canonical(receipt.put("outcomeHash","sha256:"+"2".repeat(64))),INVALID);
        reply=new Reply<>(409,GatewayPacing.NO_HEADERS,canonical(receipt.put("outcomeHash","sha256:"+"1".repeat(64))));
        calls=0;
        assertDoesNotThrow(routes.get(route)::run,route);
        assertEquals(1,calls,route);
      }
    }
    // Include each recovery action (resend the missing prerequisite, read state, split, etc.).
    for(var rule:JSON.readTree(Files.readAllBytes(Path.of("contracts/ouf.lot-bulk.v1/routes.json"))).required("errors")){
      if(rule.required("code").isNull())continue;
      for(var route:rule.required("routes")){
        var error=csvFailure(BULK+route.textValue(),rule.required("status").intValue(),
            canonical(obj().set("code",rule.required("code"))));
        assertEquals(str(rule,"action"),assertInstanceOf(LotBulkContract.Refused.class,error).action.name(),rule::toString);
      }
    }
  }

  private RuntimeException csvFailure(String route,int status,byte[] body){
    var headers=HttpHeaders.of(Map.of("Retry-After",List.of("90001")),(k,v)->true);
    reply=new Reply<>(status,headers,body);
    calls=0;
    var error=assertThrows(RuntimeException.class,routes.get(route)::run,route+" "+status);
    assertEquals(1,calls,route);
    return error;
  }

  private void csvError(String route,int status,byte[] body,LotFailure.Reason expected){
    String label=route+" "+status+" "+(body==null?"interrupted":new String(body,java.nio.charset.StandardCharsets.UTF_8));
    var error=csvFailure(route,status,body);
    var failure=LotFailure.of(error);
    assertEquals(expected,failure.reason(),label);
    assertEquals(Set.of(INVALID,REVOKED,LOT_INSTALL_HELD,CSV_BASE_CHANGED).contains(expected),failure.definitive(),label);
    if(!failure.definitive())assertEquals(Duration.ofSeconds(90001),failure.after(),label);
    if(status==413 && route.equals(BULK+"GROUP") && body!=null)
      assertEquals(LotBulkContract.Action.SPLIT,assertInstanceOf(LotBulkContract.Refused.class,error).action,label);
  }

  @Test void missingHeadersAndBodyKeepTheServiceFailureOnEveryRoute(@TempDir Path dir)throws Exception{
    register(dir);
    for(boolean direct:List.of(false,true))for(var entry:routes.entrySet()){
      directReply=direct;
      reply=new Reply<>(503,null,null);
      calls=0;
      var error=assertThrows(RuntimeException.class,()->ExchangeScope.run(true,()->{
        entry.getValue().run();return null;
      }),entry.getKey());
      assertEquals(1,calls,entry.getKey());
      if(direct && entry.getKey().startsWith(BULK)){
        var refusal=assertInstanceOf(LotBulkContract.Refused.class,error,entry.getKey());
        assertEquals(503,refusal.status);
        assertEquals(LotBulkContract.Action.RETRY_SAME,refusal.action);
      }else assertInstanceOf(LotRuntime.Transient.class,error,entry.getKey());
    }
  }

  @Test void matrix(@TempDir Path dir)throws Exception{
    register(dir);
    byte[] oversized=new byte[65537];
    var statuses=new ArrayList<>(List.of(-1,0,500,502,503,504,507,599));
    for(int code=400;code<500;code++)statuses.add(code);
    for(var entry:routes.entrySet()){
      String route=entry.getKey();
      for(int status:statuses)for(String header:List.of("","invalid","999999999999999999","90001"))
        for(String body:Set.of(404,409,410,413,422,503).contains(status)
            ?List.of("","{","oversized","unreadable"):List.of("","{")){
          var headers=header.isEmpty()?GatewayPacing.NO_HEADERS:HttpHeaders.of(Map.of("Retry-After",List.of(header)),(k,v)->true);
          reply=new Reply<>(status,headers,switch(body){
            case "oversized" -> oversized;
            case "unreadable" -> null;
            default -> body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
          });
          String label=route+" "+status+" "+header+" "+body;
          calls=0;
          var error=assertThrows(RuntimeException.class,()->ExchangeScope.run(!route.equals("verifySlot"),()->{
            entry.getValue().run();return null;
          }),label);
          assertEquals(1,calls,label+" "+error);
          if(route.equals("resolveBatch") && (status==404 || status==405)){
            assertInstanceOf(ReferenceBatch.EndpointUnavailable.class,error);
            continue;
          }
          boolean refusal=route.equals("csvLists") || route.startsWith(BULK)
              ?csvStatus(route,status,body.equals("unreadable"))==INVALID
              :status>=400 && status<500 && !Set.of(401,403,408,425,429).contains(status);
          var failure=LotFailure.of(error);
          assertEquals(refusal,failure.definitive(),label+" "+error);
          if(route.equals("fetchPage") || route.equals("status") || route.equals("reportConflict")){
            if(error instanceof RuntimePorts.GatewayFailure f)
              assertEquals(!refusal,f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE,label);
            else assertTrue(error instanceof LotRuntime.Transient || error instanceof CodelistExchange.Refusal
                || error instanceof SecurityException,label);
          }
          if(!refusal && status>0 && header.equals("90001"))assertEquals(Duration.ofSeconds(90001),failure.after(),label);
          if(!refusal && status>0 && !header.equals("90001"))assertNull(failure.after(),label);
          var job=obj().put("attempts",127).put("codelistV1",true);
          LotRetry.claim(job,"worker",1,90);
          if(failure.definitive())LotRetry.close(job,failure.reason(),1);
          else LotRetry.pause(job,failure,1);
          long due=1+Math.max(900,failure.after()==null?0:RetryPolicy.seconds(failure.after()));
          assertEquals(refusal?LotRetry.State.CLOSED:LotRetry.State.WAITING,LotRetry.state(job,due-1),label);
          assertEquals(refusal?LotRetry.State.CLOSED:LotRetry.State.READY,LotRetry.state(job,due),label);
        }
    }
  }
}
