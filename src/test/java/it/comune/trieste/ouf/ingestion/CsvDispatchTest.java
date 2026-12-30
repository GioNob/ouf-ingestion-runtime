package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.net.http.*;
import java.nio.file.*;
import java.security.cert.X509Certificate;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

/** Real admission, journal and HTTP clients. Only SQL and the network are replaced. */
class CsvDispatchTest {
  @TempDir Path dir;
  final Instant now=Instant.now().truncatedTo(ChronoUnit.SECONDS);
  final String partition="csv-test",udp=UUID.randomUUID().toString();
  String cert;
  final HttpClient http=mock(HttpClient.class);
  private final PeriodicReservationRepository reservations=mock(PeriodicReservationRepository.class);
  /** The real SQL, for the tests that have a database. */
  PeriodicReservationRepository repository;
  private final AtomicInteger sends=new AtomicInteger();
  private final AtomicInteger checks=new AtomicInteger();
  private final CountDownLatch lastCheck=new CountDownLatch(1),resume=new CountDownLatch(1);
  MappingActivation.Gateway owners;
  ExecutionGatewayClient execution;
  MappingInstallation installation;
  JsonNode scope,base,committed;
  ObjectNode template;
  JsonNode checkedCandidate;
  private String tenant;
  private String reader="reader-i",udpReader="reader-u",producer="owner";
  private final org.springframework.mock.web.MockServletContext context=new org.springframework.mock.web.MockServletContext();
  /** The same scopes, projected for another client. */
  void project(String client)throws Exception{
    try(var files=Files.list(dir.resolve("csv"))){
      for(var file:files.toList())
        Files.writeString(file,token(file.getFileName().toString(),Map.of("client_id",client)));
    }
  }
  void policy(String... readers)throws Exception{
    context.setAttribute(it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME,
        CsvRoleTest.readers(tenant,udpReader,readers));
  }
  int headStatus=200,grantStatus=200,heads,posts;
  ObjectNode visible,headError;
  int exactStatus=200;
  IOException lost;
  private boolean bodyFailure,grantPending;
  Map<String,List<String>> waitHeaders=Map.of("Retry-After",List.of("180"));
  private Consumer<String> beforeRead=path->{};
  private CompletableFuture<HttpResponse<byte[]>> pendingGrant;
  private Runnable beforeGrant=()->{};
  Runnable beforeActive=()->{};
  private boolean delivering;
  LotBlock size=LotBlock.SINGLE;
  private byte[] original;
  SSLSession session;
  Lifecycle lifecycle;
  private String staging="object://test/file";
  int downloads;
  private final AtomicInteger decisions=new AtomicInteger();
  /** Onboarding no longer resolves the version: withdrawn, source disabled or reader revoked. */
  boolean withdrawn;
  final Map<String,Integer> calls=new ConcurrentHashMap<>();
  final Set<String> fresh=ConcurrentHashMap.newKeySet();
  private String denied,downloadScope;
  private Runnable beforeDenial=()->{};
  private String deniedRoute;
  private byte[] routeBody;
  private int routeStatus=403;
  private HttpHeaders routeHeaders=GatewayPacing.NO_HEADERS;
  private ObjectNode vector;
  boolean localKeyEnabled;
  JsonNode listPage;
  /** The answer to the next questions about the lists, when it is not the page. */
  int listStatus=200;
  byte[] listReply;
  Map<String,List<String>> listHeaders=Map.of();
  int listReads;
  Runnable beforeList=()->{};
  long confirmed=25000;
  private final List<String> notices=new ArrayList<>();

  private String token(String name,Map<String,Object> extra)throws Exception{return token(name,extra,now.plusSeconds(3600));}
  private String token(String name,Map<String,Object> extra,Instant exp)throws Exception{
    var claims=new HashMap<String,Object>(extra);
    claims.putIfAbsent("client_id",reader);
    return IngestionIamHttpBoundaryTest.token(IngestionIamHttpBoundaryTest.KEY,IngestionIamHttpBoundaryTest.ISSUER,
        "synthetic",tenant,"SERVICE",name,
        exp,claims);
  }

  @BeforeEach void setup()throws Exception{setupCandidate(null);}

  private void setupCandidate(ObjectNode classified)throws Exception{setupCandidate(classified,null);}

  void setupCandidate(ObjectNode classified,byte[] generated)throws Exception{
    byte[] bytes=generated!=null?generated:vector==null?CsvWorkersPostgresTest.csvBytes():
        str(vector,"csv").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var c=classified!=null?classified:vector==null?CsvWorkersPostgresTest.candidate(bytes,staging):
        CsvLocalKeyTest.candidate(vector.required("revision2"));
    scope=c.at("/mapping/scope");
    tenant=str(scope,"tenant");
    policy(reader);
    for(String name:List.of(LotRuntime.READ,"ouf.udp.lot.ingestion.head.read","ouf.onboarding.lot-grant.request","datalake.write",
        LotRuntime.WRITE,LotRuntime.UDP_WRITE,LotRuntime.ONBOARDING_WRITE))
      Files.writeString(Path.of(CsvWorkersPostgresTest.csvDirectory(dir)).resolve(name),token(name,Map.of()));
    Files.writeString(Path.of(CsvWorkersPostgresTest.apiDirectory(dir)).resolve(LotRuntime.WRITE),"synthetic");
    var leaf=TlsIdentityTest.leaf("primo");
    cert="sha256:"+tlsIdentity(leaf);
    session=mock(SSLSession.class);
    when(session.getLocalCertificates()).thenReturn(new X509Certificate[]{leaf});
    base=CsvGrantVectors.head(scope,partition);
    var publications=new PublicationGatewayClient(JSON,"https://test.invalid","unused",tenant,this::exchange);
    owners=new MappingActivation.Gateway(c,tenant,this::exchange){
      @Override JsonNode candidate(JsonNode request,LotCredentials credentials){
        assertEquals(dir.resolve("csv"),credentials.directory());
        return CsvWorkersPostgresTest.approved(request).put("validUntil",System.currentTimeMillis()+confirmed);
      }
      @Override JsonNode grant(JsonNode request,LotCredentials credentials){
        beforeGrant.run();
        return super.grant(request,credentials);
      }
      @Override JsonNode mappingDocument(String path,LotCredentials credentials,String capability,String lotState){
        assertEquals(dir.resolve("csv"),credentials.directory());
        if(capability.endsWith(".ingestion-decision.read")){
          decisions.incrementAndGet();
          fresh.add(capability);
          if(capability.startsWith("ouf.onboarding"))notices.add(lotState==null?"":str(parse(lotState.getBytes()),"state")
              +parse(lotState.getBytes()).path("reason").asText());
          if(capability.equals(denied)){
            beforeDenial.run();
            throw new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE);
          }
        }
        calls.merge(path.split("[?]")[0],1,Integer::sum);
        beforeRead.accept(path);
        if(path.endsWith("/active"))beforeActive.run();
        if(visible!=null && path.contains("/publications/"))
          return publications.mappingDocument(path,credentials,capability,lotState);
        if(withdrawn && (path.contains("/active") || path.contains("/mapping-evidence/")))
          throw new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE);
        var result=super.mappingDocument(path,credentials,capability,lotState);
        if(lifecycle!=null && capability.endsWith(".ingestion-decision.read"))
          return lifecycle.decision((ObjectNode)result);
        if(capability.equals("ouf.authorization.ingestion-decision.read") && checks.decrementAndGet()==0){
          lastCheck.countDown();
          try{assertTrue(resume.await(30,TimeUnit.SECONDS));}
          catch(InterruptedException interrupted){throw new AssertionError(interrupted);}
        }
        return result;
      }
    };
    template=MappingExchange.grant(c,now.plusSeconds(3600).toString()).put("gatewayCertificateSha256",cert);
    template.withObject("/events/ONBOARDING/0").set("eventId",owners.active.required("publicationId"));
    for(var stream:template.required("events"))((ObjectNode)stream.get(0)).put("effectiveAt",now.minusSeconds(1).toString());
    var proof=PeriodicPreflight.of(without(template,"events"));
    when(reservations.csvReserved(scope)).thenReturn(true);
    when(reservations.confirmed(scope)).thenReturn(true);
    when(reservations.read(scope,false)).thenReturn(proof);
    when(reservations.waitingCsv(eq(tenant),eq(""),anyInt())).thenReturn(List.of(scope));
    doAnswer(call->{
      CsvPublication csv=call.getArgument(0);
      if(reservations.csv(scope,partition)==null)when(reservations.csv(scope,partition)).thenReturn(csv);
      return null;
    }).when(reservations).checkedCsv(any(CsvPublication.class),anyLong(),anyBoolean(),any());
    execution=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused",new GatewayPacing(key->null),false,files){
      @Override byte[] lotCsv(ExecutionBundle b,LotCredentials credentials,String capability){
        downloads++;
        if(downloadUnavailable)throw new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
        downloadScope=capability;
        if(lifecycle!=null){
          assertTrue(lifecycle.rereads || lifecycle.outcome==null);
          // Onboarding stops serving the file as soon as it has the outcome.
          if(lifecycle.rereads && lifecycle.promoting)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_ACCESS_DENIED",AdapterSpi.ErrorClass.AUTH_ROUTE);
          lifecycle.reads++;
        }
        if(altered){
          byte[] other=bytes.clone();
          other[other.length-3]^=1;
          return other;
        }
        verifyCsv(bytes,bytes.length,str(owners.grant.required("fileProof"),"fileHash"));
        return bytes;
      }
    };
    ReflectionTestUtils.setField(execution,"http",http);
    when(http.sendAsync(any(),any())).thenAnswer(call->{
      HttpRequest request=call.getArgument(0);
      if(request.uri().getPath().equals(deniedRoute)){
        sends.incrementAndGet();
        var response=mock(HttpResponse.class);
        when(response.sslSession()).thenReturn(Optional.of(session));
        when(response.statusCode()).thenReturn(routeStatus);
        when(response.headers()).thenReturn(routeHeaders);
        if(routeBody!=null){
          // Through the real handler: the client must choose to keep the body of this status.
          var info=mock(HttpResponse.ResponseInfo.class);
          when(info.statusCode()).thenReturn(routeStatus);
          var body=((HttpResponse.BodyHandler<byte[]>)call.getArgument(1)).apply(info);
          body.onSubscribe(mock(java.util.concurrent.Flow.Subscription.class));
          body.onNext(List.of(java.nio.ByteBuffer.wrap(routeBody)));
          body.onComplete();
          when(response.body()).thenReturn(body.getBody().toCompletableFuture().join());
        }
        return CompletableFuture.completedFuture(response);
      }
      if(lifecycle!=null)return lifecycle.receive(request);
      if(delivering && !request.uri().getPath().equals(LotRuntime.HANDOFF)){
        var doc=parse(requestBody(request));
        boolean raw=doc.has("contentBase64");
        if(raw)assertEquals(Set.of("runId","sourceId","typeCode","sourceObjectId","zone","contentBase64",
            "contentHash","idempotencyKey"),doc.properties().stream().map(Map.Entry::getKey).collect(java.util.stream.Collectors.toSet()));
        else{
          assertTrue(Set.of(LotRuntime.UDP,LotRuntime.ONBOARDING).contains(request.uri().getPath()));
          CONTRACTS.validate("/ondata2/ouf.lot-outcome.v1.schema.json",doc);
        }
        var ack=obj().put("duplicate",false).put("receiptRef","ack").put("outcomeHash",doc.path("outcomeHash").asText());
        if(raw)ack=obj().put("objectRef","lake://"+UUID.randomUUID()).put("typeCode",str(doc,"typeCode"))
            .put("contentHash",str(doc,"contentHash")).put("state","VERIFIED").put("durable",true);
        var reply=mock(HttpResponse.class);
        when(reply.sslSession()).thenReturn(Optional.of(session));
        when(reply.statusCode()).thenReturn(raw?201:200);
        when(reply.body()).thenReturn(canonical(ack));
        when(reply.headers()).thenReturn(HttpHeaders.of(Map.of(),(k,v)->true));
        return CompletableFuture.completedFuture(reply);
      }
      sends.incrementAndGet();
      return CompletableFuture.failedFuture(new EOFException());
    });
    installation=replica();
    checkedCandidate=c.deepCopy();
    if(repository!=null)assertTrue(installation.receiveCsv(proof));
    var local=installation.compatibility(c,proof.body());
    owners.evidence.putArray("attestations").add(local).add(((ObjectNode)local.deepCopy())
        .put("consumer","UDP").put("attestationRef",udp));
    MappingExchange.project(installation.authority,template,owners.evidence);
  }

  LotBulkSettings bulk=LotBulkSettings.OFF;
  boolean altered,downloadUnavailable;
  long journalBytes=33554432;
  FileReadSettings files=FileReadSettings.DEFAULT;
  MappingInstallation replica(){
    var i=new MappingInstallation(owners,execution,dir.toString(),journalBytes,dir.toString(),CsvWorkersPostgresTest.apiDirectory(dir),cert,"",
        tenant,reader,udpReader,"/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",false);
    i.setServletContext(context);
    i.configurePeriodic(PeriodicProfile.empty(),repository==null?reservations:repository,new MappingServiceIdentity(null,producer,"other",cert,tenant),
        null,"",false,true,true);
    i.configureCsv(partition,CsvWorkersPostgresTest.csvDirectory(dir),"https://exchange.invalid");
    i.csvLocalKeyEnabled=localKeyEnabled;
    i.csvVersionEnabled=listPage!=null;
    i.bulk=bulk;
    return i;
  }

  MappingWorker worker(long seconds){
    var instance=replica();
    var clock=Clock.fixed(now.plusSeconds(seconds),ZoneOffset.UTC);
    if(lifecycle!=null && lifecycle.longOutage){
      var authority=instance.authority;
      ReflectionTestUtils.setField(authority,"clock",clock);
      ReflectionTestUtils.setField(authority.withdrawals,"clock",clock);
      ReflectionTestUtils.setField(ReflectionTestUtils.getField(authority,"decisions"),"clock",clock);
    }
    return new MappingWorker(instance,execution,null,false,clock,1,5000,size);
  }

  private static RuntimeException database(String state){
    return new org.springframework.dao.DataAccessResourceFailureException("fixture",new java.sql.SQLException("fixture",state));
  }

  @Test void noPublicationIsNeutralEvenAfterAReadOutage(){
    var instance=replica();
    var inbox=spy(instance.authority.withdrawals);
    ReflectionTestUtils.setField(instance.authority,"withdrawals",inbox);
    doReturn(Optional.empty()).when(inbox).publication(any());
    var csv=reservations.csv(scope,partition);
    doThrow(database("57P03")).doReturn(csv).when(reservations).csv(scope,partition);
    worker(0).poll();
    for(int second:List.of(10,11,12))
      new MappingWorker(instance,execution,null,false,Clock.fixed(now.plusSeconds(second),ZoneOffset.UTC)).poll();
    var waiting=admission();
    assertEquals(1,waiting.required("attempts").asInt());
    assertEquals(now.getEpochSecond(),waiting.required("start").asLong());
    assertFalse(waiting.has("token") || waiting.has("stop") || waiting.has("done"));
    assertEquals(0,heads);
    worker(13).poll();
    assertTrue(admission().has("done"));
    assertEquals(2,admission().required("attempts").asInt());
  }

  private void leave(JsonNode event){
    installation.journal.inbox(root->root.withObject("/AUTHORIZATION").set(str(event,"eventId"),event.deepCopy()));
  }
  /** The admissions of the service, with a decision that only another version can read. */
  @Test void anUnreadableDecisionOfAnotherSourceDoesNotStopThisFile(){
    var other=(ObjectNode)installation.journal.inbox(root->root.path("AUTHORIZATION").iterator().next().deepCopy());
    leave(other.put("eventId",UUID.randomUUID().toString()).put("sourceId","another-source")
        .put("scope",arr().add("MAPPING_READ").add(str(other,"bundleRef")).add("a-client").toString()));
    worker(0).poll();
    assertTrue(admission().has("done"));
  }
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anUnreadableDecisionOfThisFileMakesItWaitUntilTheRightOneArrives(boolean refusal){
    var right=(ObjectNode)installation.journal.inbox(root->root.path("AUTHORIZATION").iterator().next().deepCopy());
    leave(right.deepCopy().put("scope",arr().add("MAPPING_READ").add(str(right,"bundleRef")).add("a-client").toString()));
    owners.grant=template; // The owner answers, and the answer is ignored.
    for(int second:List.of(0,1,30,31,200,2000,4000))worker(second).poll(); // Each one is a restart.
    var waiting=admission();
    assertEquals("PAUSED",str(waiting,"state"));
    assertEquals("CONFIGURATION",str(waiting,"reason"));
    assertFalse(waiting.has("stop"));
    assertEquals(List.of("WAITINGCONFIGURATION"),notices); // Told once, not at every attempt.
    assertEquals(0,posts+heads);
    owners.grant=null;
    if(refusal)right.put("allowed",false);
    replica().authority.withdrawals.exchange("AUTHORIZATION",true,false,right,str(right,"eventId"));
    worker(8000).poll();
    assertEquals(refusal,admission().path("stop").asText().equals("INTERVENTION_REQUIRED"));
    assertEquals(refusal?"REVOKED":"",admission().path("reason").asText());
    assertEquals(!refusal,admission().has("done"));
  }

  @Test void staleActivationCannotStopOrRunTheSuccessorsLot(){
    var completed=new AtomicReference<ObjectNode>();
    var snapshot=new AtomicReference<ObjectNode>();
    var first=new AtomicBoolean(true);
    doAnswer(call->{
      if(first.getAndSet(false)){
        var id=LotJournal.partition(command().at("/request/lot"));
        worker(1).poll();
        assertTrue(installation.journal.read(id).at("/jobs/verify").isEmpty());
        worker(91).poll();
        completed.set(admission());
        snapshot.set(installation.journal.read(id));
        throw database("42501");
      }
      return null;
    }).when(reservations).activateCsv(any(),any());
    worker(0).poll();
    assertTrue(completed.get().has("done"));
    assertTrue(snapshot.get().at("/jobs/verify").has("receipt"));
    assertEquals(completed.get(),admission());
    assertEquals(snapshot.get(),installation.journal.read(LotJournal.partition(command().at("/request/lot"))));
    assertEquals(1,posts);
  }

  @Test void spentActivationBudgetKeepsRetryingWhenDiscoveryNoLongerReturnsTheScope(){
    doThrow(database("57P03")).doNothing().when(reservations).activateCsv(any(),any());
    worker(0).poll();
    doReturn(List.of()).when(reservations).waitingCsv(anyString(),anyString(),anyInt());
    installation.journal.control(arr().add("csv-admission").add(scope),s->s.put("attempts",128));
    long due=admission().required("due").asLong()-now.getEpochSecond();
    worker(due-1).poll();
    verify(reservations,times(1)).activateCsv(any(),any());
    worker(due).poll();
    assertTrue(admission().has("done"));
    assertFalse(admission().has("stop"));
    assertEquals(now.getEpochSecond(),admission().required("start").asLong());
    assertEquals(129,admission().required("attempts").asInt());
    assertFalse(admission().has("cumulative"));
    verify(reservations,times(2)).activateCsv(any(),any());
  }

  @ParameterizedTest @ValueSource(strings={"57P03","42501"})
  void selectedReservationReadSharesTheAdmissionBudget(String state){
    var csv=reservations.csv(scope,partition);
    clearInvocations(reservations);
    doThrow(database(state)).doReturn(csv).when(reservations).csv(scope,partition);
    worker(0).poll();
    var saved=admission();
    worker(1).poll();
    worker(2).poll();
    verify(reservations,times(1)).csv(scope,partition);
    assertEquals(1,saved.path("attempts").asInt());
    assertEquals(saved,admission());
    assertEquals(0,heads);
    worker(10).poll();
    assertEquals("DATABASE",saved.path("reason").asText());
    assertTrue(saved.path("due").asLong()>=now.getEpochSecond()+5);
    assertEquals(2,admission().path("attempts").asInt());
    assertTrue(admission().has("done"));
  }

  @ParameterizedTest @ValueSource(strings={"57P03","42501","lost","crash"})
  void activeCommandAloneNeverAdmitsALot(String fault){
    boolean committed=fault.equals("lost") || fault.equals("crash");
    doAnswer(call->{
      if(committed)doReturn(List.of()).when(reservations).waitingCsv(anyString(),anyString(),anyInt());
      if(fault.equals("crash"))throw new PeriodicPeers.Crash();
      throw database(committed?"57P03":fault);
    }).doNothing().when(reservations).activateCsv(any(),any());
    if(fault.equals("crash"))assertThrows(PeriodicPeers.Crash.class,()->worker(0).poll());
    else worker(0).poll();
    var original=command();
    assertEquals("ACTIVE",str(original,"stage"));
    var id=LotJournal.partition(original.at("/request/lot"));
    var pending=admission();
    assertFalse(pending.has("done"));
    worker(1).poll();
    assertTrue(installation.journal.read(id).at("/jobs/verify").isEmpty());
    assertEquals(pending,admission());
    worker(fault.equals("crash")?91:10).poll();
    assertEquals(original,command());
    assertEquals(1,posts);
    assertEquals(1,heads);
    assertEquals(pending.path("start"),admission().path("start"));
    var verify=installation.journal.read(id).at("/jobs/verify");
    assertTrue(admission().has("done"));
    assertEquals(2,admission().path("attempts").asInt());
    assertTrue(verify.has("receipt"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void columnAccessSurvivesRestartWithOwnerBoundRaw(boolean allOpen,@TempDir Path otherDir)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=otherDir;
    csv.vector=CsvLocalKeyTest.vector("V3");
    csv.setupCandidate(CsvColumnAccessTest.nativeCsv(allOpen?CsvColumnAccessTest.Access.OPEN:CsvColumnAccessTest.Access.MIXED));
    csv.runThroughPromotion(true);
    var labels=arr();
    if(!allOpen)labels.addObject().put("labelId","RESTRICTED");
    labels.addObject().put("labelId","OPEN");
    for(var doc:csv.lifecycle.effects.values()){
      if(doc.has("contentBase64")){
        assertEquals("RAW",str(doc,"zone"));
        assertEquals(csv.owners.grant.at("/lot/ingestionRunId"),doc.required("runId"));
        assertEquals(csv.scope.required("sourceId"),doc.required("sourceId"));
        assertTrue(has(csv.vector.required("rawRows"),parse(Base64.getDecoder().decode(str(doc,"contentBase64")))));
      }else if(doc.has("payload"))assertEquals(labels,doc.at("/payload/dataAccessLabels"));
    }
  }

  static CsvDispatchTest local(Path dir,String id)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.vector=CsvLocalKeyTest.vector(id);
    csv.localKeyEnabled=true;
    csv.setup();
    csv.lifecycle=csv.new Lifecycle();
    return csv;
  }

  // Every poll starts from the journal alone. With blocks too, each lost reply is asked again once.
  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"V1,false","V2,false","V3,false","V1,true","V2,true","V3,true"})
  void revisionTwoUsesRuntimeLotAndReconcilesLostReplies(String id,boolean blocks,@TempDir Path otherDir)throws Exception{
    var csv=local(otherDir,id);
    if(blocks){
      csv.size=LotBlock.STANDARD;
      csv.lifecycle.block=csv.size.effects();
    }
    int rows=csv.vector.path("rawRows").size();
    csv.lifecycle.loseReplies=true;
    for(int i=0;i<42;i++)csv.worker(i*60L).poll();
    var state=csv.lifecycle.state();
    assertTrue(state.path("finished").asBoolean(),state.path("jobs")::toString);
    assertEquals(2,state.at("/lot/revision").asInt());
    assertEquals(rows,state.path("prefix").asInt());
    assertEquals(1,csv.lifecycle.promotions);
    assertEquals(rows*2+2,csv.lifecycle.effects.size());
    for(int n:csv.lifecycle.attempts.values())assertEquals(2,n);
    for(int i=0;i<rows;i++){
      assertEquals(csv.vector.at("/rawRows/"+i),state.at("/rows/"+i+"/original"));
      assertEquals(csv.vector.at("/expected/payload/"+i),state.at("/handoffs/"+i+"/payload/canonicalPayload"));
      assertEquals(csv.vector.at("/revision2/handoffs/"+i+"/payload/dataAccessLabels"),
          state.at("/handoffs/"+i+"/payload/dataAccessLabels"));
    }
  }

  @ParameterizedTest @ValueSource(strings={"raw","prefix","disabled","payload","bundle","cell","extra","part","preparedCell"})
  void frozenTechnicalRowsCannotDriftOnRestart(String change,@TempDir Path otherDir)throws Exception{
    var csv=local(otherDir,"V1");
    boolean prepared=Set.of("disabled","payload","bundle","preparedCell").contains(change);
    for(int i=0;i<18;i++){
      csv.worker(i).poll();
      var state=csv.lifecycle.state();
      if(prepared?state.has("outcome"):state.at("/jobs/read").has("receipt"))break;
    }
    var state=csv.lifecycle.state();
    assertTrue(state.at("/jobs/read").has("receipt"));
    assertEquals(prepared,state.has("outcome"));
    var attempts=Map.copyOf(csv.lifecycle.attempts);
    if(change.equals("disabled"))csv.localKeyEnabled=false;
    else csv.installation.journal.update(LotJournal.partition(state.required("lot")),s->{
      switch(change){
        case "bundle" -> s.remove("bundle");
        case "prefix" -> s.put("prefix",1);
        case "cell","preparedCell" -> s.withObject("/rows/0/cells/1").put("value"," 007 ");
        case "extra" -> s.withObject("/rows/0/cells/1").put("unexpected",true);
        case "part" -> s.withObject("/rows/0/contributions/0/values").put("titolo"," 007 ");
        case "raw" -> {
          var row=s.withObject("/rows/0");
          row.withObject("/original").put("id_sede","007");
          row.put("rawHash",h(row.path("original")));
        }
        case "payload" -> s.withObject("/handoffs/0/payload/canonicalPayload").put("urn:extra","007");
      }
      return null;
    });
    csv.worker(30).poll();
    assertEquals(attempts,csv.lifecycle.attempts);
    assertFalse(csv.lifecycle.state().has("finished"));
  }

  @ParameterizedTest @ValueSource(strings={"contribution","row","null","blank","number","rewind","premature"})
  void corruptedProgressStopsBeforeAnotherEffect(String change,@TempDir Path otherDir)throws Exception{
    var csv=local(otherDir,"V1");
    boolean preparing=Set.of("row","contribution").contains(change);
    boolean pending=change.equals("premature");
    for(int i=0;i<24;i++){
      csv.worker(i).poll();
      var state=csv.lifecycle.state();
      if(preparing?state.at("/jobs/prepare/contribution").asInt()==1 && !state.path("jobs").has("recheck"):
          pending?state.at("/jobs/item-0").has("receipt"):state.path("prefix").asInt()==1)break;
    }
    var attempts=Map.copyOf(csv.lifecycle.attempts);
    csv.installation.journal.update(LotJournal.partition(csv.owners.grant.required("lot")),s->{
      assertEquals(preparing || pending?0:1,s.path("prefix").asInt());
      assertEquals(1,s.at("/jobs/prepare/contribution").asInt());
      assertEquals(pending,s.path("jobs").has("recheck"));
      var item=s.withObject("/jobs/item-0");
      if(!preparing)assertTrue(item.path("receipt").isTextual());
      switch(change){
        case "row" -> s.withObject("/jobs/prepare").put("row",1);
        case "contribution" -> s.withObject("/jobs/prepare").put("contribution",0);
        case "null" -> item.putNull("receipt");
        case "blank" -> item.put("receipt","  ");
        case "number" -> item.put("receipt",1);
        case "rewind" -> s.put("prefix",0);
        case "premature" -> s.put("prefix",1);
      }
      return null;
    });
    csv.worker(30).poll();
    csv.worker(60).poll();
    assertEquals(attempts,csv.lifecycle.attempts);
    assertTrue(csv.lifecycle.state().path("reconciliationRequired").asBoolean());
  }

  @Test void classifiedCsvCannotUseHistoricalReservation()throws Exception{
    var c=CsvColumnAccessTest.nativeCsv(CsvColumnAccessTest.Access.OPEN);
    String tenant=str(c.at("/mapping/scope"),"tenant");
    var grant=MappingExchange.grant(c,now.plusSeconds(3600).toString());
    var proof=without(grant,"events");
    Files.write(dir.resolve(h(grant.required("scope")).substring(7)+".preflight"),canonical(proof));
    var gateway=new MappingActivation.Gateway(c,tenant);
    var historical=new MappingInstallation(gateway,execution,dir.toString(),2000000,dir.toString(),
        dir.toString(),"unused",str(c.required("publication"),"checksum"),tenant,"reader-i","reader-u",
        "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,
        ()->historical.compatibility(c,proof)).getMessage());
    verifyNoInteractions(http);
  }

  @Test void tamperedStagedLabelsStopBeforeRaw(@TempDir Path otherDir)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=otherDir;
    csv.vector=CsvLocalKeyTest.vector("V3");
    csv.setup();
    csv.lifecycle=csv.new Lifecycle();
    csv.worker(0).poll();
    csv.worker(1).poll();
    csv.installation.journal.update(LotJournal.partition(csv.owners.grant.required("lot")),s->{
      assertEquals("STAGED",s.at("/jobs/read/receipt").asText());
      var first=s.withObject("/pages/0/position/labels/0");
      assertEquals("RESTRICTED",str(first,"labelId"));
      first.put("labelId","OPEN");
      return null;
    });
    csv.worker(2).poll();
    assertTrue(csv.lifecycle.attempts.isEmpty(),"unexpected RAW request");
    assertEquals("INTERVENTION_REQUIRED",csv.lifecycle.state().at("/jobs/prepare/stop").asText());
  }

  @Test void swappedOriginalsOfTwoAuthorizedLotsAreRejectedLocally(@TempDir Path otherDir)throws Exception{
    var other=new CsvDispatchTest();
    other.dir=otherDir;
    other.staging="object://test/other";
    other.setup();
    worker(0).poll();
    other.worker(0).poll();
    var a=command().at("/request/lot");
    var b=other.command().at("/request/lot");
    var first=installation.verify(a);
    var second=other.installation.verify(b);
    assertNotEquals(first.execution.bindingRef(),second.execution.bindingRef());
    assertEquals(owners.grant.required("fileProof"),other.owners.grant.required("fileProof"));
    swap(a,first,second);
    other.swap(b,second,first);

    // Replacing a complete grant or just its publication must fail before
    // either owner is asked for an assent, even with both valid archives.
    int before=decisions.get();
    var file=dir.resolve(h(scope).substring(7)+".json");
    ObjectNode changed=owners.grant.deepCopy();
    changed.set("publicationId",other.owners.grant.required("publicationId"));
    for(var invalid:List.of(changed,other.owners.grant)){
      LotJournal.publish(file,canonical(invalid));
      assertThrows(IllegalArgumentException.class,()->installation.authority.run(a,LotRuntime.READ));
    }
    assertEquals(before,decisions.get());
  }

  private void swap(JsonNode lot,MappingPlan own,MappingPlan other){
    var b=own.execution;
    var changed=new ExecutionBundle(b.bundleId(),b.bundleVersion(),b.checksum(),b.sourceId(),
        b.acquisitionMode(),other.execution.bindingRef(),b.configuration());
    var mixed=new MappingPlan(own.bundle,MappingAuthority.archive(owners.evidence,owners.grant),changed);
    int before=heads+decisions.get()+downloads;
    for(var plan:List.of(mixed,other))
      assertThrows(IllegalArgumentException.class,()->installation.page(lot,plan,null,Runnable::run));
    assertEquals(before,heads+decisions.get()+downloads);
    verifyNoInteractions(http);
  }

  @ParameterizedTest @ValueSource(strings={"ouf.onboarding.ingestion-decision.read","ouf.authorization.ingestion-decision.read"})
  void service403WaitsAndResumesAfterRestart(String owner){
    lifecycle=new Lifecycle();
    worker(0).poll();
    worker(0).poll();
    assertEquals(1,downloads);
    denied=owner;
    worker(1).poll();
    var waiting=lifecycle.state();
    assertFalse(waiting.has("revoked"));
    assertEquals("ACCESS",waiting.at("/jobs/prepare/reason").asText());
    assertEquals(now.getEpochSecond()+1,waiting.at("/jobs/prepare/since").asLong());
    denied=null;
    finishOnce(300);
    assertFalse(installation.journal.control(scope,s->s.has("revoked") || s.has("denial")).booleanValue());
  }

  // Every effect reached the owner exactly once, unless the test lost its reply.
  void finishOnce(long from){
    for(int i=0;i<32 && !lifecycle.state().path("finished").asBoolean();i++)worker(from+i*60L).poll();
    assertTrue(lifecycle.state().path("finished").asBoolean(),lifecycle.state().path("jobs")::toString);
    assertEquals(2,lifecycle.state().path("prefix").asInt());
    assertEquals(6,lifecycle.effects.size());
    assertEquals(1,lifecycle.promotions);
    for(int count:lifecycle.attempts.values())assertEquals(1,count);
  }

  @ParameterizedTest @ValueSource(strings={LotRuntime.WRITE,LotRuntime.UDP_WRITE,LotRuntime.ONBOARDING_WRITE,"datalake.write"})
  void expiredTokenWaitsForItsReplacement(String name)throws Exception{
    lifecycle=new Lifecycle();
    var file=dir.resolve("csv").resolve(name);
    Files.writeString(file,token(name,Map.of(),now.minusSeconds(1)));
    ObjectNode state=null;
    for(int i=0;i<20;i++){
      worker(i).poll();
      state=lifecycle.state();
      if(state.path("jobs").findValuesAsText("reason").contains("TOKEN"))break;
    }
    assertTrue(state.path("jobs").findValuesAsText("reason").contains("TOKEN"),state.path("jobs")::toString);
    assertTrue(state.path("jobs").findValues("stop").isEmpty());
    installation.journal.update(LotJournal.partition(state.required("lot")),s->{
      for(var job:s.required("jobs"))if(job.has("reason"))((ObjectNode)job).put("attempts",128);
      return null;
    });
    // Half an hour with the same expired token, across a restart at every attempt.
    for(int at=60;at<1800;at+=60)worker(at).poll();
    assertEquals(0,lifecycle.promotions);
    assertTrue(lifecycle.state().path("jobs").findValues("stop").isEmpty());
    assertTrue(lifecycle.state().path("jobs").findValuesAsText("alert").contains("EXHAUSTED"));
    assertEquals("WAITINGTOKEN",notices.getLast());
    var lot=state.required("lot").deepCopy();
    var renewed=TlsIdentityTest.leaf("rinnovato");
    assertNotEquals(TlsIdentityTest.leaf("primo").getPublicKey(),renewed.getPublicKey());
    assertEquals(cert,"sha256:"+tlsIdentity(renewed));
    when(session.getLocalCertificates()).thenReturn(new X509Certificate[]{renewed});
    clearInvocations(session);
    Files.writeString(file,token(name,Map.of(),now.plusSeconds(7200)));
    finishOnce(1800);
    verify(session,atLeastOnce()).getLocalCertificates();
    assertEquals(lot,lifecycle.state().required("lot"));
    assertTrue(notices.contains("RUNNING"));
  }

  // The state left by the previous version: no reason, and a service 403 recorded as a denial.
  private void stopAsPredecessor(String stop,boolean denial){stopAsPredecessor(stop,denial,null);}
  // After a rollback the previous version leaves in place the reason of a wait that it does not know.
  private void stopAsPredecessor(String stop,boolean denial,String reason){
    installation.journal.update(LotJournal.partition(owners.grant.required("lot")),s->{
      for(var node:s.required("jobs")){
        var job=(ObjectNode)node;
        if(job.has("receipt"))continue;
        job.remove(List.of("reason","since","token","alert"));
        job.put("stop",stop).put("attempts",128).put("start",now.getEpochSecond());
        if(reason!=null)job.put("reason",reason).put("since",now.getEpochSecond());
      }
      if(denial)s.put("revoked",true).put("denial",h(arr().add("old")));
      return null;
    });
    if(denial)installation.journal.control(scope,s->{s.put("revoked",true).put("denial",h(arr().add("old")));return null;});
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"EXHAUSTED,false,","INTERVENTION_REQUIRED,false,","INTERVENTION_REQUIRED,true,",
      "EXHAUSTED,false,NETWORK","INTERVENTION_REQUIRED,false,TOKEN","INTERVENTION_REQUIRED,true,ACCESS"})
  void lotStoppedByThePreviousVersionRestartsByItself(String stop,boolean denial,String reason){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    stopAsPredecessor(stop,denial,reason);
    finishOnce(240);
  }

  @ParameterizedTest @ValueSource(strings={"INVALID","DISCARDED","EXPIRED","REVOKED","UNKNOWN"})
  void verdictOfThisVersionIsNeverReopened(String reason){
    var job=obj().put("stop","INTERVENTION_REQUIRED").put("reason",reason);
    assertFalse(LotRetry.reopen(job,1));
    assertEquals(reason,job.path("reason").asText());
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource(delimiter='|',value={
      "/api/internal/v1/lake/objects|{\"code\":\"UDP_RAW_REFERENCE_CHANGED\"}",
      "/api/internal/v1/lake/objects|{\"status\":409,\"error\":\"Conflict\"}",
      LotRuntime.HANDOFF+"|{\"code\":\"UDP_RAW_REFERENCE_CHANGED\"}",
      LotRuntime.HANDOFF+"|{\"code\":\"UDP_LOT_PREDECESSOR_PENDING\"}"})
  void rawMovedByUdpDuringTheCheckIsReadAgain(String route,String body){
    lifecycle=new Lifecycle();
    deniedRoute=route;
    routeStatus=409;
    routeBody=body.getBytes();
    for(int step=0;step<20 && sends.get()==0;step++)worker(step).poll();
    assertEquals(1,sends.get());
    deniedRoute=null;
    assertTrue(lifecycle.state().path("jobs").findValues("stop").isEmpty(),lifecycle.state().path("jobs")::toString);
    assertTrue(lifecycle.state().path("jobs").findValuesAsText("reason").contains("CONFIGURATION"));
    finishOnce(240);
  }

  @ParameterizedTest @ValueSource(strings={"UDP_RAW_PIN_DRIFT","UDP_LAKE_OBJECT_QUARANTINED"})
  void provenRawConflictStillCloses(String code){
    lifecycle=new Lifecycle();
    deniedRoute="/api/internal/v1/lake/objects";
    routeStatus=409;
    routeBody=canonical(obj().put("code",code));
    for(int step=0;step<20 && sends.get()==0;step++)worker(step).poll();
    assertTrue(lifecycle.state().path("jobs").findValuesAsText("reason").contains("INVALID"));
  }

  @Test void realRefusalFoundInAnOldStopClosesAgain(){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    stopAsPredecessor("INTERVENTION_REQUIRED",true);
    lifecycle.veto="ONBOARDING";
    worker(240).poll();
    assertTrue(lifecycle.state().path("refused").asBoolean());
    lifecycle.veto=null;
    var closed=lifecycle.state();
    for(int i=1;i<5;i++)worker(240+i*3600L).poll();
    assertEquals(closed,lifecycle.state());
    assertEquals(3,lifecycle.effects.size());
  }

  @Test void explicitRevocationIsNeverReopened(){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    worker(0).revoke(owners.grant.required("lot"));
    var closed=lifecycle.state();
    for(int i=0;i<5;i++)worker(i*RetryPolicy.SECONDS).poll();
    assertEquals(closed,lifecycle.state());
    assertEquals(3,lifecycle.effects.size());
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"EXHAUSTED,","INTERVENTION_REQUIRED,","INTERVENTION_REQUIRED,ACCESS"})
  void admissionStoppedByThePreviousVersionRestartsByItself(String stop,String reason){
    headStatus=403;
    worker(0).poll();
    assertEquals("ACCESS",admission().path("reason").asText());
    installation.journal.control(arr().add("csv-admission").add(scope),s->{
      s.remove(List.of("reason","since","due"));
      if(reason!=null)s.put("reason",reason).put("since",now.getEpochSecond());
      s.put("stop",stop).put("state","INTERVENTION_REQUIRED").put("attempts",128);
      return null;
    });
    headStatus=200;
    worker(1).poll();
    assertTrue(admission().has("done"));
    assertEquals(1,posts);
  }

  @Test void refusedRowDoesNotStopItsSiblingAndTheStopIsRepeatedToOnboarding(){
    readyForRows();
    deniedRoute=LotRuntime.HANDOFF;
    routeStatus=409;
    routeBody=canonical(obj().put("code","UDP_HANDOFF_IDEMPOTENCY_CONFLICT"));
    worker(0).poll();
    deniedRoute=null;
    assertEquals("INVALID",lifecycle.state().at("/jobs/item-0/reason").asText());
    assertFalse(lifecycle.state().has("hold"));
    assertEquals("CLOSEDINVALID",notices.getLast());
    worker(1).poll();
    assertEquals("ANNOUNCED",lifecycle.state().at("/jobs/item-1/delivery").asText());
    assertEquals("CLOSEDINVALID",notices.getLast());
    installation.journal.update(LotJournal.partition(owners.grant.required("lot")),s->{
      s.withObject("/jobs/item-1").put("receipt","done").put("delivery","RECEIVED");
      return null;
    });
    worker(2).poll();
    int before=notices.size();
    for(int second=3;second<900;second+=30)worker(second).poll();
    int repeated=notices.size()-before;
    assertTrue(repeated>=3 && repeated<=6,"repeated="+repeated);
    assertEquals(Set.of("CLOSEDINVALID"),new HashSet<>(notices.subList(before,notices.size())));
    assertTrue(lifecycle.state().at("/jobs/item-0").has("stop"));
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"onboarding,true","authorization,true","onboarding,false","authorization,false"})
  void lateOwner403CannotRevokeSuccessor(String producer,boolean admission){
    if(!admission)worker(0).poll();
    denied="ouf."+producer+".ingestion-decision.read";
    var succeeded=new AtomicReference<ObjectNode>();
    var control=new AtomicReference<ObjectNode>();
    beforeDenial=()->{
      denied=null;
      worker(91).poll();
      var state=installation.journal.read(LotJournal.partition(owners.grant.required("lot")));
      assertTrue(state.at(admission?"/jobs/verify":"/jobs/read").has("receipt"));
      succeeded.set(state);
      control.set(installation.journal.control(scope,ObjectNode::deepCopy));
    };
    worker(0).poll();
    assertNotNull(succeeded.get());
    assertEquals(h(succeeded.get()),h(installation.journal.read(LotJournal.partition(owners.grant.required("lot")))));
    var actual=installation.journal.control(scope,ObjectNode::deepCopy);
    assertFalse(actual.has("denial") || actual.has("revoked"));
    assertEquals(control.get(),actual);
  }

  @ParameterizedTest @ValueSource(strings={"57P03","55P03","53300"})
  void nestedSqlOutagePausesAndResumesSameRead(String sqlState){
    worker(0).poll();
    var id=LotJournal.partition(owners.grant.required("lot"));
    var error=new org.springframework.transaction.CannotCreateTransactionException("tx",
        new org.springframework.jdbc.CannotGetJdbcConnectionException("db",new java.sql.SQLException("fixture",sqlState)));
    doThrow(error).doReturn(true).when(reservations).csvReserved(scope);
    var runtime=new LotRuntime(installation.journal,worker(1),Clock.fixed(now.plusSeconds(1),ZoneOffset.UTC),true,false);
    assertTrue(runtime.tick(id));
    var paused=installation.journal.read(id);
    assertEquals(1,paused.at("/jobs/read/attempts").asInt());
    assertFalse(paused.has("reconciliationRequired") || paused.at("/jobs/read").has("stop"));
    assertTrue(paused.at("/jobs/read/due").asLong()>=now.getEpochSecond()+6);
    worker(2).poll();
    assertEquals(h(paused),h(installation.journal.read(id)));
    worker(10).poll();
    var read=installation.journal.read(id).at("/jobs/read");
    assertEquals(2,read.path("attempts").asInt());
    assertTrue(read.has("receipt"));
    assertEquals(1,downloads);
  }

  @ParameterizedTest @ValueSource(strings={LotRuntime.UDP,LotRuntime.ONBOARDING,LotRuntime.HANDOFF})
  void serviceRefusalWaitsWithoutRepeatingEffects(String route){
    lifecycle=new Lifecycle();
    deniedRoute=route;
    for(int step=0;step<20 && sends.get()==0;step++)worker(step).poll();
    assertEquals(1,sends.get());
    deniedRoute=null;
    var state=lifecycle.state();
    assertFalse(state.path("revoked").asBoolean() || state.has("denial"));
    assertTrue(state.path("jobs").findValues("stop").isEmpty());
    assertEquals(route.equals(LotRuntime.UDP)?2:route.equals(LotRuntime.ONBOARDING)?3:4,lifecycle.effects.size());
    finishOnce(240);
  }

  @Test void changedCommandCannotUseLostGrantReconciliation(){
    lost=new EOFException();
    worker(0).poll();
    assertTrue(admission().path("reconciling").asBoolean());
    installation.journal.control(CsvPublication.commandKey(scope),s->{
      var request=s.withObject("/request");
      request.withObject("/lot").put("ingestionRunId",UUID.randomUUID().toString());
      request.put("commandHash",h(obj().set("lot",request.required("lot"))));
      return null;
    });
    worker(240).poll();
    assertEquals(1,posts);
    assertTrue(admission().has("stop"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void restartWithNewReadersResumesOneLostGrant(boolean back)throws Exception{
    var first=reader;
    var inbox=installation.authority.withdrawals;
    ObjectNode other=inbox.saved("AUTHORIZATION",template.at("/events/AUTHORIZATION/0")).deepCopy();
    other.put("eventId",UUID.randomUUID().toString()).put("allowed",false)
        .put("scope",arr().add("MAPPING_READ").add(str(scope,"bundleRef")).add("UDP").toString());
    inbox.exchange("AUTHORIZATION",true,false,other,str(other,"eventId"));
    lost=new EOFException();
    worker(0).poll();
    assertEquals(1,posts);
    var request=command().required("request");
    assertTrue(admission().path("reconciling").asBoolean());
    String second=UUID.randomUUID().toString();
    udpReader=UUID.randomUUID().toString();
    producer=UUID.randomUUID().toString();
    reader=second;
    policy(second);
    // Old projections cannot send, even after a restart with the new configuration.
    worker(15).poll();
    assertEquals(1,posts);
    assertFalse(admission().has("stop"));
    assertEquals(request,command().required("request"));
    reader=back?first:UUID.randomUUID().toString();
    policy(second,reader);
    for(String name:List.of(LotRuntime.READ,"ouf.onboarding.lot-grant.request"))
      Files.writeString(dir.resolve("csv").resolve(name),token(name,Map.of("jti",UUID.randomUUID().toString())));
    worker(120).poll();
    assertEquals("ACTIVE",str(command(),"stage"));
    assertTrue(admission().has("done"));
    assertEquals(1,heads);
    assertEquals(2,posts);
    assertEquals(request,command().required("request"));
    assertEquals(committed,installation.authority.pinned(request).orElseThrow());
  }

  @Test void revokedBetweenRowsWaitsForNewCredentialsWithoutRepeatingAnEffect()throws Exception{
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.effects.isEmpty();i++)worker(0).poll();
    assertEquals(1,lifecycle.effects.size());
    var lot=lifecycle.state().required("lot");
    var next=UUID.randomUUID().toString();
    policy(next);
    for(int i=0;i<5;i++)worker(i*60L).poll();
    assertEquals(1,lifecycle.effects.size());
    assertFalse(lifecycle.state().has("hold"));
    assertFalse(lifecycle.state().has("revoked"));
    for(String name:List.of(LotRuntime.READ,"ouf.udp.lot.ingestion.head.read","datalake.write",
        LotRuntime.WRITE,LotRuntime.UDP_WRITE,LotRuntime.ONBOARDING_WRITE))
      Files.writeString(dir.resolve("csv").resolve(name),token(name,Map.of("client_id",next)));
    finishOnce(1500);
    assertEquals(lot,lifecycle.state().required("lot"));
  }

  @Test void roleIsVerifiedInsideTheDispatchFence()throws Exception{
    var csv=reservations.csv(scope,partition);
    var active=CsvRoleTest.readers(tenant,udpReader,reader);
    var key=it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME;
    context.setAttribute(key,active);
    var credentials=LotCredentials.csv(dir.resolve("csv"),installation.credentials,tenant,()->active)
        .fenced(send->{active.refreshFailure("BUNDLE_LOAD_FAILED");send.run();});
    assertThrows(RuntimePorts.GatewayFailure.class,()->owners.lotHead(scope,partition,credentials));
    assertEquals(0,heads);
    for(var policy:List.of(CsvRoleTest.readers(tenant,reader),CsvRoleTest.readers(tenant,udpReader),
        CsvRoleTest.readers(tenant,reader,reader))){
      context.setAttribute(key,policy);
      assertThrows(RuntimePorts.GatewayFailure.class,()->installation.csvHead(csv));
      assertEquals(0,heads);
    }
    policy(reader);
    assertEquals(base,installation.csvHead(csv));
    assertEquals(1,heads);
  }

  @Test void contentHasDistinctOAuthScope(){
    worker(0).poll();
    worker(0).poll();
    assertEquals(CsvPublication.CONTENT,str(owners.grant,"sourceCapability"));
    assertEquals("ouf.internal.object-storage.read",downloadScope);
  }

  @Test void candidateAndFileUseRotatingScopeCredentialsOnly()throws Exception{
    String candidate="ouf.onboarding.lot-candidate.read";
    var creds=LotCredentials.csv(dir.resolve("csv"),installation.credentials,tenant,()->CsvServicePolicy.engine(context));
    var file=creds.directory().resolve(candidate);
    var first=token(candidate,Map.of("jti","first"));
    var successor=UUID.randomUUID().toString();
    var second=token(candidate,Map.of("jti","second","client_id",successor));
    policy(reader,successor);
    var requests=new ArrayList<HttpRequest>();
    var owner=new PublicationGatewayClient(JSON,"https://internal.invalid","unused",tenant,(request,handler)->{
      requests.add(request);
      var body=parse(requestBody(request));
      assertEquals(3,body.size());
      for(String key:List.of("scope","candidateHash","evidenceHash"))assertEquals(template.get(key),body.get(key));
      assertEquals("https://internal.invalid/api/internal/v1/onboarding/lot-candidates/resolve",request.uri().toString());
      assertTrue(request.headers().firstValue("Idempotency-Key").isEmpty());
      var response=mock(HttpResponse.class);
      when(response.statusCode()).thenReturn(200);
      when(response.sslSession()).thenReturn(Optional.of(session));
      when(response.body()).thenReturn(canonical(CsvWorkersPostgresTest.approved(body)));
      return CompletableFuture.completedFuture(response);
    });
    var proof=PeriodicPreflight.of(without(template,"events"));
    for(var jwt:List.of(first,second)){
      Files.writeString(file,jwt);
      CsvPublication.confirm(proof,owner,creds);
      assertTrue(requests.getLast().headers().firstValue("Authorization").orElseThrow().equals("Bearer "+jwt));
    }
    for(var invalid:List.of(token(candidate,Map.of("source_id",str(scope,"sourceId"))),
        token(candidate,Map.of("azp",successor)),
        token(candidate+" extra",Map.of()),token(CsvPublication.CONTENT,Map.of()))){
      Files.writeString(file,invalid);
      assertEquals("ING_WORKLOAD_TOKEN_INVALID",assertThrows(RuntimePorts.GatewayFailure.class,
          ()->CsvPublication.confirm(proof,owner,creds)).safeCode());
    }
    assertEquals(2,requests.size());
    var bytes=CsvWorkersPostgresTest.csvBytes();
    var jwt=token("ouf.internal.object-storage.read",Map.of());
    Files.writeString(dir.resolve("csv/ouf.internal.object-storage.read"),jwt);
    var client=new ExecutionGatewayClient(JSON,null,"https://internal.invalid","unused");
    var transport=mock(HttpClient.class);
    ReflectionTestUtils.setField(client,"http",transport);
    when(transport.sendAsync(any(),any())).thenAnswer(call->{
      HttpRequest request=call.getArgument(0);
      assertEquals("GET",request.method());
      assertTrue(request.headers().firstValue("Authorization").orElseThrow().equals("Bearer "+jwt));
      assertTrue(request.headers().firstValue("Idempotency-Key").isEmpty());
      assertEquals("https://internal.invalid/internal/object-storage/v1/content?ref=object%3A%2F%2Ftest%2Ffile",request.uri().toString());
      var response=mock(HttpResponse.class);
      when(response.statusCode()).thenReturn(200);
      when(response.sslSession()).thenReturn(Optional.of(session));
      when(response.body()).thenReturn(bytes);
      return CompletableFuture.completedFuture(response);
    });
    var b=PublishedExecutionMapper.map(owners.mappingPublication(owners.active).execution());
    assertArrayEquals(bytes,client.lotCsv(b,creds,CsvPublication.CONTENT_SCOPE));
  }

  @Test void conclusionsNeverUseInternalHost(){
    String id="api:"+"a".repeat(64);
    var missing=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused");
    ReflectionTestUtils.setField(missing,"http",http);
    assertThrows(IllegalArgumentException.class,()->missing.lotConclusions(id,installation.credentials));
    verifyNoInteractions(http);
    assertThrows(RuntimePorts.GatewayFailure.class,()->execution.lotConclusions(id,installation.credentials));
    verify(http).sendAsync(argThat(r->r.uri().toString().equals("https://exchange.invalid/api/internal/v1/handoffs/"+id)
        && "GET".equals(r.method()) && r.headers().firstValue("Idempotency-Key").isEmpty()),any());
  }

  static byte[] requestBody(HttpRequest http){
    assertTrue(Set.of("POST","PUT").contains(http.method()));
    var body=HttpResponse.BodySubscribers.ofByteArray();
    http.bodyPublisher().orElseThrow().subscribe(new Flow.Subscriber<java.nio.ByteBuffer>(){
          public void onSubscribe(Flow.Subscription s){body.onSubscribe(s);}
          public void onNext(java.nio.ByteBuffer b){body.onNext(List.of(b));}
          public void onError(Throwable error){body.onError(error);}
          public void onComplete(){body.onComplete();}
        });
    return body.getBody().toCompletableFuture().join();
  }

  private static byte[] received(HttpResponse.BodyHandler<byte[]> handler,int status,JsonNode reply){
    var info=mock(HttpResponse.ResponseInfo.class);
    when(info.statusCode()).thenReturn(status);
    var body=handler.apply(info);
    body.onSubscribe(mock(Flow.Subscription.class));
    body.onNext(List.of(java.nio.ByteBuffer.wrap(canonical(reply))));
    body.onComplete();
    return body.getBody().toCompletableFuture().join();
  }

  @SuppressWarnings("unchecked")
  private CompletableFuture<HttpResponse<byte[]>> exchange(HttpRequest http,HttpResponse.BodyHandler<byte[]> handler){
    var response=(HttpResponse<byte[]>)mock(HttpResponse.class);
    when(response.sslSession()).thenReturn(Optional.of(session));
    if(http.method().equals("GET")){
      String root="/api/onboarding/v1/runtime/publications/";
      boolean active=http.uri().getPath().equals(root+str(scope,"sourceId")+"/active");
      if(!active)assertEquals(root+"resolve?bundleRef="+str(scope,"bundleRef"),http.uri().getPath()+"?"+http.uri().getQuery());
      int status=active?200:exactStatus;
      if(status==0)return CompletableFuture.failedFuture(new EOFException());
      var kept=received(handler,status,active?visible:owners.resolved);
      when(response.statusCode()).thenReturn(status);
      when(response.headers()).thenReturn(GatewayPacing.NO_HEADERS);
      when(response.body()).thenReturn(kept);
      return CompletableFuture.completedFuture(response);
    }
    var bytes=requestBody(http);
    var request=parse(bytes);
    if(http.uri().getPath().equals("/api/internal/v1/udp/csv-version/lists")){
      assertEquals("POST",http.method());
      try{
        assertTrue(http.headers().firstValue("Authorization").orElseThrow().equals(
            "Bearer "+Files.readString(dir.resolve("csv/udp.candidate.write"))));
      }catch(IOException failure){throw new AssertionError(failure);}
      assertEquals(3,request.size());
      for(String k:List.of("comparisonRef","comparisonHash","groupNo"))assertEquals(listPage.required(k),request.required(k));
      assertTrue(http.headers().firstValue("Idempotency-Key").isEmpty());
      listReads++;
      beforeList.run();
      when(response.statusCode()).thenReturn(listStatus);
      when(response.headers()).thenReturn(HttpHeaders.of(listHeaders,(k,v)->true));
      if(listStatus==200)when(response.body()).thenReturn(canonical(listPage));
      else{
        // Through the real handler: the client must choose to keep the body of this status.
        var info=mock(HttpResponse.ResponseInfo.class);
        when(info.statusCode()).thenReturn(listStatus);
        var body=handler.apply(info);
        body.onSubscribe(mock(Flow.Subscription.class));
        if(listReply!=null)body.onNext(List.of(java.nio.ByteBuffer.wrap(listReply)));
        body.onComplete();
        var kept=body.getBody().toCompletableFuture().join();
        when(response.body()).thenReturn(kept);
      }
    }else if(http.uri().getPath().equals("/api/internal/v1/udp/lot-head/INGESTION")){
      heads++;
      assertTrue(http.headers().firstValue("Idempotency-Key").isEmpty());
      assertEquals(obj().put("partitionKey",partition).set("scope",scope),request);
      when(response.statusCode()).thenReturn(headStatus);
      when(response.headers()).thenReturn(HttpHeaders.of(waitHeaders,(k,v)->true));
      var kept=received(handler,headStatus,headError!=null?headError:lifecycle==null?base:lifecycle.head());
      when(response.body()).thenReturn(kept);
    }else{
      assertEquals("/api/internal/v1/onboarding/lot-grants",http.uri().getPath());
      assertThrows(LotRuntime.Transient.class,()->installation.journal.inbox(root->null));
      assertEquals(h(request),http.headers().firstValue("Idempotency-Key").orElseThrow());
      assertEquals(base,request.required("base"));
      assertEquals(owners.active.required("publicationId"),request.required("publicationId"));
      assertEquals(8,request.required("lot").size());
      CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lot",request.required("lot"));
      posts++;
      if(grantPending){
        when(response.statusCode()).thenReturn(503);
        when(response.headers()).thenReturn(HttpHeaders.of(waitHeaders,(k,v)->true));
        return CompletableFuture.completedFuture(response);
      }
      if(committed==null){
        original=bytes;
        committed=CsvGrantVectors.response(template.deepCopy(),request,
            CsvGrantVectors.file(owners.evidence.required("model"),owners.mapping),udp);
        owners.grant=committed.required("grant");
        if(pendingGrant!=null)return pendingGrant;
        if(grantStatus!=200){
          when(response.statusCode()).thenReturn(grantStatus);
          when(response.headers()).thenReturn(HttpHeaders.of(Map.of("Retry-After",List.of("180")),(k,v)->true));
          return CompletableFuture.completedFuture(response);
        }
        if(lost!=null){
          if(!bodyFailure)return CompletableFuture.failedFuture(lost);
          var info=mock(HttpResponse.ResponseInfo.class);
          when(info.statusCode()).thenReturn(200);
          var subscriber=handler.apply(info);
          subscriber.onSubscribe(mock(Flow.Subscription.class));
          subscriber.onNext(List.of(java.nio.ByteBuffer.wrap(Arrays.copyOf(canonical(committed),20))));
          subscriber.onError(lost);
          return subscriber.getBody().toCompletableFuture().thenApply(ignored->response);
        }
      }else assertArrayEquals(original,bytes);
      when(response.statusCode()).thenReturn(200);
      when(response.body()).thenReturn(canonical(committed));
    }
    return CompletableFuture.completedFuture(response);
  }

  ObjectNode admission(){
    return installation.journal.control(arr().add("csv-admission").add(scope),ObjectNode::deepCopy);
  }
  ObjectNode command(){
    return installation.journal.control(CsvPublication.commandKey(scope),ObjectNode::deepCopy);
  }

  // The two decision producers observe UDP independently. WAITING has no promoted head.
  class Lifecycle {
    // A lot in groups reads its file again after a restart, also once the outcome is known.
    boolean rereads;
    final Map<String,JsonNode> effects=new LinkedHashMap<>();
    final Map<String,Integer> attempts=new HashMap<>();
    final Set<String> afterPromotion=new HashSet<>(),written=new HashSet<>();
    JsonNode outcome,promoted;
    int refusal;
    boolean contradictory;
    boolean promoting,loseReplies,unavailable,laggingOwners,revokeInFlight,waitForList;
    int reads,handoffs,promotions,covered=1,block=size.effects();
    String veto,expectedReceipt;
    boolean longOutage;
    String renewal;

    ObjectNode state(){
      return installation.journal.read(LotJournal.partition(owners.grant.required("lot")));
    }
    JsonNode head(){return promoted==null?base:promoted;}

    // Independent retries may deliver the items in any order: "3 receipt" asks for three items with that receipt.
    private boolean received(String expected){
      if(expected.startsWith("/"))return state().at(expected).isValueNode();
      var parts=expected.split(" ");
      int found=0;
      for(var job:state().path("jobs").properties())
        if(job.getKey().startsWith("item-") && job.getValue().at("/"+parts[1]).isValueNode())found++;
      return found>=Integer.parseInt(parts[0]);
    }
    synchronized ObjectNode decision(ObjectNode answer){
      String owner=str(answer,"producer");
      if(renewal!=null){
        answer.put("effectiveAt",now.plusSeconds(90000).toString())
            .put("expiresAt",now.plusSeconds(98000).toString()).putNull("consentExpiresAt");
        if("EXPIRED".equals(renewal))answer.put("consentExpiresAt",now.plusSeconds(89999).toString());
        if("AUTHORIZATION".equals(owner)){
          if(Set.of("FINITE","SEQUENCE","VERSION").contains(renewal))
            answer.put("consentExpiresAt",now.plusSeconds(93000).toString());
          if("MISSING".equals(renewal))answer.remove("consentExpiresAt");
          if("OFFSET".equals(renewal))answer.put("consentExpiresAt",now.plusSeconds(93000).atOffset(ZoneOffset.ofHours(1)).toString());
          if("LATER".equals(renewal))answer.put("consentExpiresAt",now.plusSeconds(97000).toString());
          if("SEQUENCE".equals(renewal))answer.put("sequence",answer.path("sequence").asLong()+1);
          if("VERSION".equals(renewal))answer.put("version",answer.path("version").asLong()+1);
        }
        if("INVALID".equals(renewal))answer.put("grantHash",h(arr().add("different")));
      }
      if(expectedReceipt!=null){
        assertTrue(received(expectedReceipt),"missing before decision "+expectedReceipt+" "+state().path("jobs"));
        expectedReceipt=null;
      }
      if(unavailable)throw new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofSeconds(180));
      if(promoted!=null)afterPromotion.add(owner);
      boolean own=promoting && head().path("lotId").equals(outcome.at("/lot/lotId"))
          && head().path("ingestionRunId").equals(outcome.at("/lot/ingestionRunId"))
          && head().path("outcomeHash").equals(outcome.path("outcomeHash"));
      return answer.put("allowed",!owner.equals(veto) && (laggingOwners || head().equals(owners.grant.required("base")) || own));
    }

    @SuppressWarnings("unchecked")
    CompletableFuture<HttpResponse<byte[]>> receive(HttpRequest request){
      // One pair of decisions covers one effect, or one block when the test declares it.
      if(!fresh.isEmpty()){
        assertEquals(2,fresh.size());
        fresh.clear();
        covered=0;
      }
      assertTrue(++covered<=block);
      String route=request.uri().getPath();
      String key=request.headers().firstValue("Idempotency-Key").orElseThrow();
      var doc=parse(requestBody(request));
      String id=route+"#"+key;
      int attempt=attempts.merge(id,1,Integer::sum);
      var previous=effects.putIfAbsent(id,doc);
      if(previous!=null)assertEquals(previous,doc);
      var ack=obj().put("duplicate",previous!=null).put("receiptRef","ack:"+key);
      boolean raw=doc.has("contentBase64");
      boolean item=route.equals(LotRuntime.HANDOFF);
      if(raw){
        assertNull(outcome);
        assertEquals(str(doc,"idempotencyKey"),key);
        ack=obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(canonical(doc))).put("typeCode",str(doc,"typeCode"))
            .put("contentHash",str(doc,"contentHash")).put("state","VERIFIED").put("durable",true);
        // A lost reply leaves its object to the next block, even when others were in flight.
        if(!loseReplies || attempt>1)written.add(id);
        expectedReceipt=written.size()+" rawReceipt/objectRef";
      }else if(item){
        assertTrue(promoting);
        assertEquals(outcome.required("lot"),doc.required("lot"));
        assertEquals("handoff:"+str(doc.required("item"),"sourceObjectId").substring(7),key);
        if(previous==null && ++handoffs==outcome.required("handoffCount").asInt()){
          promoted=PeriodicAssent.result(doc.required("lot"),str(outcome,"outcomeHash"));
          promotions++;
        }
        ack.put("durable",true);
        expectedReceipt=waitForList?"/jobs/item-"+doc.at("/payload/lotOccurrence/ordinal").asInt()+"/receipt":handoffs+" receipt";
      }else{
        assertTrue(Set.of(LotRuntime.UDP,LotRuntime.ONBOARDING).contains(route));
        assertEquals(0,handoffs);
        assertEquals(h(without(doc,"outcomeHash")),key);
        if(refusal>0){
          var refused=(HttpResponse<byte[]>)mock(HttpResponse.class);
          when(refused.sslSession()).thenReturn(Optional.of(session));
          when(refused.statusCode()).thenReturn(refusal);
          when(refused.headers()).thenReturn(GatewayPacing.NO_HEADERS);
          when(refused.body()).thenReturn(new byte[0]);
          return CompletableFuture.completedFuture(refused);
        }
        // The two deliveries are independent: either may be the first.
        if(outcome==null)outcome=doc;
        assertEquals(outcome,doc);
        if(route.equals(LotRuntime.ONBOARDING))promoting=true;
        if(contradictory)ack.put("outcomeHash",h(obj()));
        else ack.put("outcomeHash",key);
        expectedReceipt=contradictory?null:route.equals(LotRuntime.UDP)?"/jobs/udp/receipt":"/jobs/onboarding/receipt";
      }
      if(loseReplies && attempt==1){
        expectedReceipt=null;
        return CompletableFuture.failedFuture(new EOFException());
      }
      var response=(HttpResponse<byte[]>)mock(HttpResponse.class);
      when(response.sslSession()).thenReturn(Optional.of(session));
      boolean pending=waitForList && item && promoted==null;
      if(pending)expectedReceipt=null;
      when(response.statusCode()).thenReturn(pending?202:raw || item?201:200);
      when(response.headers()).thenReturn(pending?routeHeaders:GatewayPacing.NO_HEADERS);
      when(response.body()).thenReturn(canonical(ack));
      if(revokeInFlight && route.equals(LotRuntime.UDP)){
        return new CompletableFuture<>(){
          @Override public HttpResponse<byte[]> get(long timeout,TimeUnit unit){
            worker(0).revoke(owners.grant.required("lot"));
            return response;
          }
        };
      }
      return CompletableFuture.completedFuture(response);
    }
  }

  @Test void restartHalfwayThrough48Writes(@TempDir Path root)throws Exception{
    callsPerBlock(48,root);
  }

  // The verifications follow the blocks. The same file with ten times the rows asks the owners the same
  // things until a block is full.
  @ParameterizedTest @ValueSource(ints={24,40,240})
  void callsPerBlock(int rows,@TempDir Path root)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=root;
    var input=new StringBuilder("sigla;lista;voce\n");
    var hashes=arr();
    var groups=arr();
    for(int i=0;i<rows;i++){
      String id="M"+i,list=i%2==0?"A":"B";
      input.append(id).append(';').append(list).append(";X\n");
      hashes.add(h(obj().put("sigla",id).put("lista",list).put("voce","X")));
      groups.add("all");
    }
    byte[] bytes=input.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var c=CsvWorkersPostgresTest.candidate(bytes);
    var model=c.withObject("/evidence/model");
    var observed=model.withObject("/source/observed").put("fileHash",digest(bytes)).put("rowCount",rows);
    observed.withObject("/columns/sigla").put("distinctCount",rows);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    var runtime=c.withObject("/publication/extractionProfile/runtime").put("contentHash",digest(bytes));
    runtime.withObject("/execution").put("maxRows",rows+1);
    for(var node:c.findParents("propertyIri"))
      if("urn:ns:dcterms:identifier".equals(node.path("propertyIri").asText()))
        ((ObjectNode)node).put("propertyIri","http://purl.org/dc/terms/identifier");
    var asset=c.withObject("/asset").put("fileHash",digest(bytes));
    asset.set("rowHashes",hashes);
    asset.set("rowGroups",groups);
    CsvColumnAccessTest.bind(c);
    csv.setupCandidate(c,bytes);
    csv.lifecycle=csv.new Lifecycle();
    csv.lifecycle.block=LotBlock.STANDARD.effects();
    var pacing=new GatewayPacing(k->k.endsWith("-per-minute")?"600":null,()->0L,
        delay->fail("Unexpected wait "+delay));
    ReflectionTestUtils.setField(csv.execution,"pacing",pacing);
    var clock=Clock.fixed(csv.now,ZoneOffset.UTC);
    boolean restart=rows==48;
    if(restart){
      // verify, read, 24 RAW, recheck.
      new MappingWorker(csv.installation,csv.execution,null,false,clock,4,5000,
          new LotBlock(24,8,Duration.ofSeconds(5))).pollWithTimer(()->0L);
      assertEquals(24,csv.lifecycle.effects.size());
    }
    var worker=new MappingWorker(restart?csv.replica():csv.installation,csv.execution,null,false,clock,16,5000);
    var context=new org.springframework.scheduling.support.SimpleTriggerContext(clock);
    context.update(csv.now,csv.now,csv.now);
    var tasks=new org.springframework.scheduling.config.ScheduledTaskRegistrar();
    worker.configureTasks(tasks);
    var trigger=tasks.getTriggerTaskList().getFirst().getTrigger();
    for(int i=0;i<rows;i++){
      worker.pollWithTimer(()->0L);
      if(csv.lifecycle.state().has("finished"))break;
      assertEquals(csv.now,trigger.nextExecution(context));
    }
    worker.pollWithTimer(()->0L);
    assertEquals(csv.now.plusSeconds(1),trigger.nextExecution(context));
    assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
    var state=csv.lifecycle.state();
    assertEquals(rows,state.path("prefix").asInt(),state.path("jobs")::toString);
    assertTrue(state.has("finished"));
    assertEquals(2*rows+2,csv.lifecycle.effects.size());
    System.out.println("rows="+rows+" calls="+csv.calls);
    // Two activations, the initial verification, two outcomes. Each block of RAW
    // or of handoffs adds one pair, which also rechecks its receipts. Before each block of RAW
    // Onboarding resolves the publication again. The proofs are asked once by each process.
    int size=LotBlock.STANDARD.effects(),deliveries=(rows+size-1)/size,writes=restart?2:deliveries;
    assertEquals(6,csv.calls.size());
    csv.calls.forEach((path,count)->{
      if(path.endsWith("ingestion-decision"))assertEquals(writes+deliveries+5+(restart?1:0),count,path);
      else if(path.endsWith("/active"))assertEquals(writes+3,count,path);
      else assertEquals(restart?2:1,count,path);
    });
  }

  // The archive that holds the proofs is immutable. A process that has already bound them does not ask again:
  // it relies on the live owners, which also read the installation at UDP. A new process asks and refuses.
  @Test void changedUdpAttestationIsRefusedByTheNextProcess(){
    lifecycle=new Lifecycle();
    var worker=new MappingWorker(installation,execution,null,false,Clock.fixed(now,ZoneOffset.UTC),4,30000,LotBlock.SINGLE);
    worker.poll();
    assertEquals(1,lifecycle.effects.size());
    owners.evidence.withObject("/attestations/1").put("compatible",false);
    worker(0).poll();
    assertEquals(1,lifecycle.effects.size());
    assertEquals("INVALID",lifecycle.state().at("/jobs/prepare/reason").asText());
  }
  /** As in the service: the lot of this file goes on while its admission ends on another thread. */
  @Test void admissionsBesideTheLotsDeliverEveryEffectOnce()throws Exception{
    lifecycle=new Lifecycle();
    try(var pool=Executors.newFixedThreadPool(4)){
      var worker=new MappingWorker(installation,execution,null,false,Clock.fixed(now,ZoneOffset.UTC),16,30000,LotBlock.SINGLE);
      worker.admitBeside(4,pool);
      for(int i=0;i<400 && (owners.grant==null || !lifecycle.state().has("finished"));i++){
        worker.poll();
        Thread.sleep(5);
      }
    }
    assertTrue(admission().has("done"));
    assertEquals(1,admission().path("attempts").asInt());
    assertTrue(lifecycle.state().has("finished"),()->lifecycle.state().path("jobs").toString());
    assertTrue(lifecycle.attempts.values().stream().allMatch(n->n==1),()->lifecycle.attempts.toString());
  }
  @Test void udpInstallationNoLongerValidStopsAWarmProcess(){
    lifecycle=new Lifecycle();
    var worker=new MappingWorker(installation,execution,null,false,Clock.fixed(now,ZoneOffset.UTC),3,30000,LotBlock.SINGLE);
    worker.poll(); // Verify, read, first RAW. Its recheck asks both owners.
    assertEquals(1,lifecycle.effects.size());
    lifecycle.veto="AUTHORIZATION";
    worker.poll();
    assertEquals(1,lifecycle.effects.size());
    assertTrue(lifecycle.state().path("revoked").asBoolean());
  }

  @Test void restartBetweenRowsRevalidatesThePublicationAndDetectsDrift(){
    lifecycle=new Lifecycle();
    var first=new MappingWorker(installation,execution,null,false,Clock.fixed(now,ZoneOffset.UTC),4,30000,LotBlock.SINGLE);
    first.poll(); // Verify, read, first RAW and recheck.
    assertEquals(1,lifecycle.effects.size());
    assertFalse(lifecycle.state().path("jobs").has("recheck"));
    var freshCalls=decisions.get();
    owners.mapping.put("configurationHash",h(obj()));
    worker(1).poll();
    assertTrue(decisions.get()>=freshCalls+2);
    assertEquals(1,lifecycle.effects.size());
    assertEquals("INVALID",lifecycle.state().at("/jobs/prepare/reason").asText());
    assertEquals(2,calls.get("/api/internal/v1/onboarding/mapping-bundles/resolve"));
  }

  @Test void concurrentColdChecksShareOnlyImmutableInputs()throws Exception{
    worker(0).poll();
    var lot=owners.grant.required("lot");
    var cold=replica();
    calls.clear();
    var first=new AtomicBoolean(true);
    beforeActive=()->{
      if(!first.getAndSet(false))return;
      lastCheck.countDown();
      try{assertTrue(resume.await(30,TimeUnit.SECONDS));}
      catch(InterruptedException e){throw new AssertionError(e);}
    };
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var pending=pool.submit(()->cold.verify(lot));
      MappingPlan second;
      try{
        assertTrue(lastCheck.await(30,TimeUnit.SECONDS));
        second=cold.verify(lot);
      }finally{resume.countDown();}
      assertEquals(second.bundle,pending.get().bundle);
    }
    assertEquals(6,calls.size());
    calls.forEach((path,count)->assertEquals(path.endsWith("/resolve") && !path.contains("/mapping-evidence/")?1:2,count,path));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void outcomeBeforeHandoffsAndPromotionSurviveEveryRestart(boolean lostReplies){
    runThroughPromotion(lostReplies);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void blocksSurviveEveryRestart(boolean lostReplies){
    size=LotBlock.STANDARD;
    runThroughPromotion(lostReplies);
  }

  @ParameterizedTest @ValueSource(ints={0,2,3,4,6})
  void vetoStopsEveryPhaseOfTheBlocks(int accepted){
    size=LotBlock.STANDARD;
    vetoStopsEveryPhaseWithoutErasingReceipts(accepted);
  }

  private void readyForRows(){
    lifecycle=new Lifecycle();
    lifecycle.waitForList=true;
    worker(0).poll();
    for(int i=0;i<16 && !lifecycle.state().at("/jobs/onboarding").has("receipt");i++)worker(0).poll();
    assertEquals("onboarding",lifecycle.state().at("/jobs/recheck/after").asText());
    worker(0).poll();
  }

  @Test void pendingRowContinuesInTheSamePassAndFirstReceiptWakesIt(){
    readyForRows();
    routeHeaders=HttpHeaders.of(Map.of("X-RateLimit-Remaining",List.of("100"),
        "X-RateLimit-Reset",List.of("60")),(k,v)->true);
    new MappingWorker(replica(),execution,null,false,Clock.fixed(now,ZoneOffset.UTC),2,30000,LotBlock.SINGLE).poll();
    var state=lifecycle.state();
    assertEquals(2,lifecycle.handoffs);
    assertEquals("ANNOUNCED",state.at("/jobs/item-0/delivery").asText());
    assertEquals("RECEIVED",state.at("/jobs/item-1/delivery").asText());
    assertEquals("item-1",state.at("/jobs/recheck/after").asText());
    assertEquals(0,state.path("prefix").asInt());
    assertEquals(now.getEpochSecond(),state.at("/jobs/item-0/due").asLong());
    for(int i=0;i<3;i++)worker(0).poll();
    assertTrue(lifecycle.state().path("finished").asBoolean());
    assertEquals(6,lifecycle.effects.size());
    assertEquals(2,lifecycle.state().at("/jobs/item-0/attempts").asInt());
  }

  @ParameterizedTest @ValueSource(ints={408,429,500,503,599})
  void rowFailureYieldsAndDoesNotBlockAnotherRow(int status){
    readyForRows();
    deniedRoute=LotRuntime.HANDOFF;
    routeStatus=status;
    routeHeaders=HttpHeaders.of(Map.of("Retry-After",List.of("180")),(k,v)->true);
    new MappingWorker(replica(),execution,null,false,Clock.fixed(now,ZoneOffset.UTC),2,30000,LotBlock.SINGLE).poll();
    var state=lifecycle.state();
    assertEquals(1,sends.get());
    assertEquals("PENDING",state.at("/jobs/item-0/delivery").asText());
    assertEquals(1,state.at("/jobs/item-0/consecutiveFailures").asInt());
    assertTrue(state.at("/jobs/item-0/notBefore").asLong()>=now.getEpochSecond()+180);
    deniedRoute=null;
    worker(1).poll();
    assertEquals("ANNOUNCED",lifecycle.state().at("/jobs/item-1/delivery").asText());
  }

  @Test void verticalAndOutcome202StillPause(){
    routeStatus=202;
    var doc=obj();
    String key="api:"+"a".repeat(64);
    doc.putObject("item").put("handoffId",key);
    doc.putObject("payload").put("handoffId",key).putObject("apiObservation");
    deniedRoute=LotRuntime.HANDOFF;
    assertThrows(LotRuntime.Transient.class,()->worker(0).send(LotRuntime.HANDOFF,doc,key,null,LotRuntime.Dispatch.DIRECT));
    readyForRows();
    var outcome=lifecycle.state().required("outcome");
    for(String route:List.of(LotRuntime.UDP,LotRuntime.ONBOARDING)){
      deniedRoute=route;
      assertThrows(LotRuntime.Transient.class,()->worker(0).send(route,outcome,str(outcome,"outcomeHash"),null,Runnable::run));
    }
  }

  @Test void pendingRowHonoursBothServerWaitAndExhaustedQuota(){
    readyForRows();
    deniedRoute=LotRuntime.HANDOFF;
    routeStatus=202;
    routeHeaders=HttpHeaders.of(Map.of("Retry-After",List.of("45"),
        "RateLimit-Remaining",List.of("0"),"RateLimit-Reset",List.of("180")),(k,v)->true);
    new MappingWorker(replica(),execution,null,false,Clock.fixed(now,ZoneOffset.UTC),2,30000,LotBlock.SINGLE).poll();
    var state=lifecycle.state();
    assertEquals("ANNOUNCED",state.at("/jobs/item-0/delivery").asText());
    assertTrue(state.at("/jobs/item-0/notBefore").asLong()>=now.getEpochSecond()+45);
    assertEquals(1,sends.get());
    assertEquals("PENDING",state.at("/jobs/item-1/delivery").asText());
    // The quota holds the other row. It is not claimed, and the owners are not asked in vain.
    assertFalse(state.at("/jobs/item-1").has("attempts"));
    int asked=decisions.get();
    worker(1).poll();
    assertEquals(1,sends.get());
    assertEquals(asked,decisions.get());
    assertEquals(state,lifecycle.state());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void restartDuringAnnouncementPreservesPriorityAndRevocation(boolean revoke){
    readyForRows();
    worker(0).poll();
    var state=lifecycle.state();
    assertEquals("ANNOUNCED",state.at("/jobs/item-0/delivery").asText());
    assertFalse(state.at("/jobs/item-0").has("receipt"));
    if(revoke)worker(1).revoke(state.required("lot"));
    worker(60).poll();
    assertEquals(revoke?1:2,lifecycle.handoffs);
    for(int i=0;i<4;i++)worker(61).poll();
    assertEquals(!revoke,lifecycle.state().path("finished").asBoolean());
    assertEquals(revoke?5:7,lifecycle.attempts.values().stream().mapToInt(Integer::intValue).sum());
  }

  private void runThroughPromotion(boolean lostReplies){
    lifecycle=new Lifecycle();
    lifecycle.loseReplies=lostReplies;
    if(lostReplies)lost=new EOFException();
    for(int step=0;step<32;step++)worker(step*60L).poll();
    var state=lifecycle.state();
    assertTrue(state.path("finished").asBoolean(),state.path("jobs")::toString);
    assertEquals(2,state.path("prefix").asInt());
    assertEquals(1,lifecycle.reads);
    assertEquals(1,lifecycle.promotions);
    assertEquals(Set.of("ONBOARDING","AUTHORIZATION"),lifecycle.afterPromotion);
    assertNull(lifecycle.expectedReceipt);
    assertEquals(lostReplies?2:1,posts);
    assertEquals(6,lifecycle.effects.size());
    for(int count:lifecycle.attempts.values())assertEquals(lostReplies?2:1,count);
  }

  @ParameterizedTest @ValueSource(ints={0,1,2,3,4,5,6})
  void vetoStopsEveryPhaseWithoutErasingReceipts(int accepted){
    lifecycle=new Lifecycle();
    for(int step=0;step<24;step++){
      if(lifecycle.effects.size()==accepted)lifecycle.veto=accepted%2==0?"ONBOARDING":"AUTHORIZATION";
      worker(step*60L).poll();
      if(installation.journal.control(scope,s->s.has("revoked")))break;
    }
    assertTrue(installation.journal.control(scope,s->s.has("revoked") && s.has("denial")).booleanValue());
    lifecycle.veto=null;
    for(int step=24;step<28;step++)worker(step*60L).poll();
    assertEquals(accepted,lifecycle.effects.size());
    assertFalse(lifecycle.state().has("finished"));
    assertNull(lifecycle.expectedReceipt);
  }

  @ParameterizedTest @ValueSource(strings={"measure","onboarding"})
  void csvHandoffsWaitForBothOutcomeReceiptsDuringBackoff(String paused){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.effects.size()<2;i++)worker(0).poll();
    assertEquals(2,lifecycle.effects.size());
    worker(0).poll(); // Recheck the second RAW receipt.
    worker(0).poll(); // Finish preparation.
    assertTrue(lifecycle.state().at("/jobs/measure").isObject());
    int seconds=0;
    for(String step:List.of("measure","udp","onboarding","item-0","item-1")){
      if(step.equals(paused)){
        lifecycle.unavailable=true;
        worker(0).poll();
        lifecycle.unavailable=false;
        var waiting=lifecycle.state();
        assertTrue(waiting.at("/jobs/"+step+"/due").asLong()>=now.getEpochSecond()+180);
        for(int second:List.of(1,90,179)){
          worker(second).poll();
          assertEquals(waiting,lifecycle.state());
          assertEquals(0,lifecycle.handoffs);
        }
        seconds=240;
      }
      worker(seconds).poll();
      var state=lifecycle.state();
      assertTrue(state.at("/jobs/"+step).has("receipt"),step);
      if(step.equals("measure"))continue;
      assertEquals(step,state.at("/jobs/recheck/after").asText());
      assertFalse(state.has("finished"));
      worker(seconds).poll();
      assertFalse(lifecycle.state().path("jobs").has("recheck"));
    }
    assertTrue(lifecycle.state().path("finished").asBoolean());
    assertEquals(2,lifecycle.state().path("prefix").asInt());
    assertEquals(6,lifecycle.effects.size());
  }

  @Test void contradictoryOutcomeReceiptStops(){
    lifecycle=new Lifecycle();
    lifecycle.contradictory=true;
    worker(0).poll();
    for(int i=0;i<20 && !lifecycle.state().has("hold");i++)worker(i*10L).poll();
    assertEquals("ING_LOT_REPLY_INVALID",lifecycle.state().at("/jobs/udp/errorCode").asText());
    assertEquals(0,lifecycle.handoffs);
  }

  /** 400 is a disagreement between services: once it is repaired the lot goes on by itself. An untyped conflict also needs investigation. */
  @ParameterizedTest @ValueSource(ints={400,413,422,409})
  void aRefusedOutcomeStopsOnlyForContentOrConflict(int status){
    lifecycle=new Lifecycle();
    worker(0).poll();
    for(int i=0;i<16 && !lifecycle.state().has("outcome");i++)worker(0).poll();
    lifecycle.refusal=status;
    worker(0).poll();
    lifecycle.refusal=0;
    var refused=lifecycle.state();
    boolean terminal=status==413 || status==422;
    assertEquals(terminal,refused.has("hold"));
    assertEquals(terminal,refused.at("/jobs/udp").has("stop"));
    for(int step=1;step<20;step++)worker(step*20L).poll();
    assertEquals(!terminal,lifecycle.state().path("finished").asBoolean());
    if(!terminal)assertEquals(2,lifecycle.state().path("prefix").asInt());
  }

  @Test void onboardingReceiptAloneCannotReleaseHandoffsWhileUdpIsRetrying(){
    lifecycle=new Lifecycle();
    worker(0).poll();
    for(int i=0;i<16 && !lifecycle.state().has("outcome");i++)worker(0).poll();
    assertTrue(lifecycle.state().has("outcome"));
    lifecycle.loseReplies=true;
    worker(0).poll(); // UDP accepted the outcome but its receipt was lost.
    lifecycle.loseReplies=false;
    worker(1).poll(); // Onboarding confirms the same outcome.
    worker(2).poll(); // Recheck the Onboarding receipt.
    var waiting=lifecycle.state();
    assertTrue(waiting.at("/jobs/onboarding").has("receipt"));
    assertFalse(waiting.at("/jobs/udp").has("receipt"));
    assertTrue(waiting.at("/jobs/udp/due").asLong()>now.getEpochSecond()+3);
    worker(3).poll();
    assertEquals(0,lifecycle.handoffs);
    assertEquals(waiting,lifecycle.state());
    worker(10).poll();
    assertTrue(lifecycle.state().at("/jobs/udp").has("receipt"));
    for(int i=0;i<5;i++)worker(10).poll();
    assertTrue(lifecycle.state().path("finished").asBoolean());
    assertEquals(6,lifecycle.effects.size());
  }

  @Test void unavailableAfterOutcomePausesOnlyTheNextStep(){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    assertNotNull(lifecycle.outcome);
    lifecycle.unavailable=true;
    worker(0).poll();
    assertTrue(lifecycle.state().at("/jobs/udp").has("receipt"));
    assertTrue(lifecycle.state().at("/jobs/recheck/due").asLong()>=now.getEpochSecond()+180);
    lifecycle.unavailable=false;
    worker(179).poll();
    assertEquals(3,lifecycle.effects.size());
    for(int step=0;step<16;step++)worker(240+step*60L).poll();
    assertTrue(lifecycle.state().path("finished").asBoolean());
    assertEquals(6,lifecycle.effects.size());
  }

  @Test void revocationInFlightPreservesTheConfirmedOutcomeWithoutAdvancing(){
    lifecycle=new Lifecycle();
    lifecycle.revokeInFlight=true;
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    worker(240).poll();
    var state=lifecycle.state();
    assertTrue(state.path("revoked").asBoolean());
    assertEquals("ack:"+str(lifecycle.outcome,"outcomeHash"),state.at("/jobs/udp/receipt").asText());
    assertFalse(state.at("/jobs/onboarding").has("receipt"));
    assertEquals(0,state.path("prefix").asInt());
    assertEquals(3,lifecycle.effects.size());
  }

  @Test void recheckResumesAfterASpentBudgetWithReceiptIntact(){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    lifecycle.unavailable=true;
    worker(0).poll();
    lifecycle.unavailable=false;
    assertTrue(lifecycle.state().at("/jobs/udp").has("receipt"));
    assertEquals(3,lifecycle.effects.size());
    installation.journal.update(LotJournal.partition(owners.grant.required("lot")),
        s->s.withObject("/jobs/recheck").put("attempts",128));
    finishOnce(240);
  }

  @ParameterizedTest @ValueSource(strings={"OK","LATER","SEQUENCE","VERSION","MISSING","OFFSET"})
  void restartCannotExtendObservedConsent(String response){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    lifecycle.longOutage=true;
    lifecycle.renewal="FINITE";
    var lot=owners.grant.required("lot");
    var instance=replica();
    var clock=Clock.fixed(now.plusSeconds(92000),ZoneOffset.UTC);
    ReflectionTestUtils.setField(instance.authority,"clock",clock);
    ReflectionTestUtils.setField(instance.authority.withdrawals,"clock",clock);
    ReflectionTestUtils.setField(ReflectionTestUtils.getField(instance.authority,"decisions"),"clock",clock);
    instance.authority.run(lot,LotRuntime.READ);
    lifecycle.renewal=response;
    if("MISSING".equals(response))
      assertThrows(LotRuntime.Transient.class,()->instance.authority.run(lot,LotRuntime.READ));
    else assertThrows(IllegalArgumentException.class,()->instance.authority.run(lot,LotRuntime.READ));
    lifecycle.renewal="OK";
    worker(93000).poll();
    assertEquals("EXPIRED",lifecycle.state().at("/hold/reason").asText());
    assertEquals(3,lifecycle.effects.size());
  }

  @ParameterizedTest @ValueSource(strings={"OK","VETO","REVOKED","INVALID","EXPIRED"})
  void restartAfterTwentyFiveHoursOf403(String decision){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    var receipt=lifecycle.state().at("/jobs/udp/receipt");
    assertTrue(receipt.isValueNode());
    lifecycle.longOutage=true;
    denied="ouf.onboarding.ingestion-decision.read";
    for(long second=0;second<=90000;second+=900)worker(second).poll();
    assertEquals("ACCESS",lifecycle.state().at("/jobs/recheck/reason").asText());
    assertEquals(3,lifecycle.effects.size());
    denied=null;
    worker(91000).poll(); // The old positive answer is still expired.
    assertEquals(3,lifecycle.effects.size());
    assertFalse(lifecycle.state().has("hold"));
    lifecycle.renewal=decision;
    if("VETO".equals(decision))lifecycle.veto="AUTHORIZATION";
    if("REVOKED".equals(decision))worker(92000).revoke(owners.grant.required("lot"));
    if("OK".equals(decision)){
      var frozen=reservations.csv(scope,partition);
      var expiry=now.plusSeconds(98000).toString();
      var next=PeriodicPreflight.of(without(template,"events").put("expiresAt",expiry).put("attestationExpiresAt",expiry));
      when(reservations.read(scope,false)).thenReturn(next);
      var hash=h(owners.grant);
      var renewed=replica();
      var clock=Clock.fixed(now.plusSeconds(92000),ZoneOffset.UTC);
      ReflectionTestUtils.setField(renewed.authority,"clock",clock);
      ReflectionTestUtils.setField(renewed.authority.withdrawals,"clock",clock);
      var fresh=renewed.compatibility(checkedCandidate,next.body());
      assertEquals(expiry,str(fresh,"expiresAt"));
      assertEquals(fresh,renewed.compatibility(checkedCandidate,next.body()));
      assertEquals(frozen,reservations.csv(scope,partition));
      finishOnce(92000);
      worker(95000).poll();
      assertEquals(hash,h(owners.grant));
      assertEquals(1,lifecycle.promotions);
      assertEquals(1,lifecycle.reads);
    }else{
      worker(92000).poll();
      var held=lifecycle.state();
      assertEquals("HELD",held.at("/hold/state").asText());
      assertEquals(decision,held.at("/hold/reason").asText());
      assertTrue(held.at("/hold/alert").asText().contains("THS"));
      lifecycle.renewal="OK";
      lifecycle.veto=null;
      worker(95000).poll();
      assertEquals(held,lifecycle.state());
      assertEquals(3,lifecycle.effects.size());
    }
    assertEquals(receipt,lifecycle.state().at("/jobs/udp/receipt"));
  }

  @Test void restartCannotReopenAcquisitionAfterOutcome(){
    lifecycle=new Lifecycle();
    for(int i=0;i<16 && lifecycle.outcome==null;i++)worker(0).poll();
    assertNotNull(lifecycle.outcome);
    String id=LotJournal.partition(owners.grant.required("lot"));
    installation.journal.update(id,s->s.withObject("/jobs/read").remove("receipt"));
    for(int i=0;i<5;i++)worker(60L*i).poll();
    assertEquals(1,lifecycle.reads);
    assertEquals(3,lifecycle.effects.size());
    assertTrue(lifecycle.state().path("reconciliationRequired").asBoolean());
  }

  @ParameterizedTest @ValueSource(strings={"lotId","ingestionRunId","outcomeHash"})
  void otherPromotionCannotCompleteReconciliation(String changed){
    lifecycle=new Lifecycle();
    lifecycle.loseReplies=true;
    for(int i=0;i<26 && lifecycle.promoted==null;i++)worker(60L*i).poll();
    assertNotNull(lifecycle.promoted);
    // Both producers still see the previous base. On replay Ingestion must
    // compare UDP's actual head with its own frozen outcome.
    lifecycle.laggingOwners=true;
    var head=(ObjectNode)lifecycle.promoted;
    if(changed.equals("outcomeHash")){
      head.put(changed,h(obj()));
      head.put("visibleHash",h(arr().add("visible").add(head.required(changed))));
    }else head.put(changed,UUID.randomUUID().toString());
    worker(1700).poll();
    worker(1800).poll();
    assertFalse(lifecycle.state().has("finished"));
    assertFalse(lifecycle.state().at("/jobs/item-1").has("receipt"));
    assertTrue(lifecycle.state().has("reconciliationRequired"));
    assertFalse(installation.journal.control(scope,s->s.has("revoked")).booleanValue());
  }

  @ParameterizedTest @ValueSource(strings={"otherLot","unavailable","sizeLimit","base"})
  void firstClosingRecheckReadsUdpEvenWithoutLostReplies(String head){
    lifecycle=new Lifecycle();
    for(int i=0;i<24 && lifecycle.promoted==null;i++)worker(0).poll();
    var before=lifecycle.state();
    assertEquals("item-1",before.at("/jobs/recheck/after").asText());
    assertTrue(before.at("/jobs/item-1").has("receipt"));
    assertEquals(1,before.path("prefix").asInt());
    int reads=heads;
    lifecycle.laggingOwners=true;
    if(head.equals("otherLot"))((ObjectNode)lifecycle.promoted).put("lotId",UUID.randomUUID().toString());
    if(head.equals("base"))lifecycle.promoted=null;
    if(head.equals("unavailable"))headStatus=503;
    if(head.equals("sizeLimit"))headStatus=413;
    worker(0).poll();
    assertEquals(reads+1,heads);
    if(!head.equals("base")){
      var pending=lifecycle.state();
      assertFalse(pending.has("finished"));
      assertEquals(1,pending.path("prefix").asInt());
      for(String step:List.of("udp","onboarding","item-0","item-1"))
        assertEquals(before.at("/jobs/"+step),pending.at("/jobs/"+step));
      if(head.equals("otherLot")){
        assertTrue(pending.path("reconciliationRequired").asBoolean());
        worker(240).poll();
        assertEquals(pending,lifecycle.state());
        return;
      }
      if(head.equals("sizeLimit"))assertEquals("CONFIGURATION",pending.at("/jobs/recheck/reason").asText());
      assertTrue(pending.at("/jobs/recheck/due").asLong()>=now.getEpochSecond()+180);
      headStatus=200;
      worker(179).poll();
      assertEquals(pending,lifecycle.state());
      worker(240).poll();
      assertEquals(reads+2,heads);
    }
    assertTrue(lifecycle.state().path("finished").asBoolean());
    assertEquals(2,lifecycle.state().path("prefix").asInt());
    for(int count:lifecycle.attempts.values())assertEquals(1,count);
  }

  @Test void pendingInstallationRespectsRetryAfterAcrossRestart(){
    headStatus=503;
    worker(0).poll();
    assertEquals(1,heads);
    assertFalse(admission().has("stop"));
    assertTrue(admission().path("due").asLong()>=now.getEpochSecond()+180);
    assertFalse(command().has("request"));
    headStatus=200;
    worker(179).poll();
    assertEquals(1,heads);
    worker(240).poll();
    assertEquals(2,heads);
    assertEquals(2,admission().path("attempts").asInt());
    assertEquals("ACTIVE",command().path("stage").textValue());
  }

  /** The two owners finish the installation 6 and 7 seconds after the approval, as measured. */
  @Test void anInstallationReadyInAFewSecondsStartsTheLotInAFewSeconds(){
    waitHeaders=Map.of();
    int second=0;
    for(;second<60 && !admission().has("done");second++){
      headStatus=second<6?503:200;
      grantPending=second<7;
      worker(second).poll();
      assertFalse(admission().has("stop"));
    }
    assertTrue(admission().has("done"));
    // Before: at least 5+15 seconds, with the second owner paying for the wait of the first.
    assertTrue(second<=14,"started after "+second+" s");
    assertTrue(admission().path("attempts").asInt()<=3);
  }

  @Test void aNewCommandDoesNotInheritTheWaitsOfThePreviousStep(){
    waitHeaders=Map.of();
    grantPending=true;
    installation.journal.control(arr().add("csv-admission").add(scope),s->s.put("attempts",5).put("consecutiveFailures",5)
        .put("start",now.getEpochSecond()).put("due",now.getEpochSecond()));
    worker(0).poll();
    assertEquals("REQUESTED",command().path("stage").textValue());
    assertTrue(admission().path("due").asLong()<=now.getEpochSecond()+3);
  }

  @Test void theDocumentsAndTheCurrentPublicationAreReadTogether(){
    var evidence=new AtomicBoolean();
    var together=new CountDownLatch(3);
    var met=new AtomicInteger();
    beforeRead=path->{
      if(path.contains("ingestion-decision"))return;
      if(path.contains("/mapping-evidence/")){
        evidence.set(true);
        return;
      }
      if(!evidence.get() || together.getCount()==0)return;
      together.countDown();
      try{if(together.await(3,TimeUnit.SECONDS))met.incrementAndGet();}
      catch(InterruptedException stopped){throw new AssertionError(stopped);}
    };
    worker(0).poll();
    assertEquals(3,met.get());
    assertTrue(admission().has("done"));
  }

  @Test void absentWorkloadTokenResumesAfterProjection()throws Exception{
    String scope="ouf.udp.lot.ingestion.head.read";
    var file=dir.resolve("csv").resolve(scope);
    Files.delete(file);
    worker(0).poll();
    assertFalse(admission().has("stop"));
    assertTrue(admission().path("due").asLong()>now.getEpochSecond());
    assertEquals(0,heads);
    Files.writeString(file,token(scope,Map.of()));
    worker(240).poll();
    assertEquals(1,heads);
    assertEquals("ACTIVE",command().path("stage").textValue());
  }

  @ParameterizedTest @ValueSource(ints={500,502,504,599})
  void peerRestartDuringHeadReadIsRetried(int status){
    headStatus=status;
    worker(0).poll();
    assertFalse(admission().has("stop"));
    assertFalse(command().has("request"));
    headStatus=200;
    worker(240).poll();
    assertEquals(2,heads);
    assertEquals("ACTIVE",command().path("stage").textValue());
  }

  @ParameterizedTest @ValueSource(ints={403})
  void refusedHeadReadWaitsBeforeTheGrant(int status){
    headStatus=status;
    worker(0).poll();
    assertEquals("ACCESS",admission().path("reason").textValue());
    assertEquals(0,posts);
    headStatus=200;
    worker(240).poll();
    assertEquals(2,heads);
    assertEquals(1,posts);
    assertTrue(admission().has("done"));
  }

  @ParameterizedTest @ValueSource(strings={LotRuntime.UDP,LotRuntime.HANDOFF})
  void heldInstallationStopsTheWholeLot(String route){
    lifecycle=new Lifecycle();
    deniedRoute=route;
    routeStatus=409;
    routeBody=canonical(obj().put("code","LOT_INSTALL_HELD"));
    for(int step=0;step<24;step++)worker(step*30L).poll();
    assertEquals("LOT_INSTALL_HELD",lifecycle.state().at("/hold/reason").textValue());
    assertEquals(1,sends.get());
    assertEquals(0,lifecycle.promotions);
  }

  @Test void heldInstallationIsReportedBeforeAnyGrant(){
    headStatus=409;
    headError=obj().put("code","LOT_INSTALL_HELD");
    denied="ouf.onboarding.ingestion-decision.read"; // No grant yet. The owner still receives the notice.
    worker(0).poll();
    worker(240).poll();
    assertEquals(1,heads);
    assertEquals(0,posts);
    assertTrue(admission().has("stop"));
    assertTrue(notices.contains("CLOSEDLOT_INSTALL_HELD"),notices::toString);
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"400,CONFIGURATION","401,TOKEN","403,ACCESS","404,CONFIGURATION",
      "409,CONFIGURATION","429,SERVICE","503,SERVICE"})
  void headNeedsAnExplicitVerdict(int status,String reason){
    headStatus=status;
    headError=obj().put("code",status==409?"UNKNOWN":"LOT_INSTALL_HELD");
    worker(0).poll();
    assertEquals(reason,admission().path("reason").asText());
    assertFalse(admission().has("stop"));
    worker(179).poll();
    assertEquals(1,heads);
    headStatus=200;
    headError=null;
    worker(240).poll();
    assertTrue(admission().has("done"));
    assertEquals(1,posts);
  }

  @Test void pendingInstallationContinuesAfterASpentBudget(){
    headStatus=503;
    worker(0).poll();
    installation.journal.control(arr().add("csv-admission").add(scope),s->s.put("attempts",128));
    worker(240).poll();
    headStatus=200;
    worker(241).poll();
    assertFalse(admission().has("stop"));
    assertEquals("EXHAUSTED",admission().path("alert").textValue());
    worker(480).poll();
    assertEquals(2,heads);
    worker(1141).poll();
    assertTrue(admission().has("done"));
    assertEquals(3,heads);
    assertEquals(1,posts);
  }

  @Test void admissionExpiresAfterPersistingRequestBeforeHttp(){
    var time=new AtomicReference<>(now);
    var clock=mock(Clock.class);
    when(clock.instant()).thenAnswer(call->time.get());
    beforeGrant=()->time.set(now.plusSeconds(90));
    new MappingWorker(replica(),execution,null,false,clock).poll();
    assertEquals(0,posts);
    var persisted=command().required("request");
    worker(120).poll();
    assertEquals(1,posts);
    assertArrayEquals(canonical(persisted),original);
    assertEquals("ACTIVE",command().path("stage").textValue());
  }

  @Test void withdrawalConfirmedAfterPublicationPreventsGrant()throws Exception{
    var instance=replica();
    var inbox=spy(instance.authority.withdrawals);
    ReflectionTestUtils.setField(instance.authority,"withdrawals",inbox);
    var ready=new AtomicBoolean();
    beforeGrant=()->ready.set(true);
    doAnswer(call->{
      var publication=call.callRealMethod();
      if(ready.get()){
        lastCheck.countDown();
        assertTrue(resume.await(30,TimeUnit.SECONDS));
      }
      return publication;
    }).when(inbox).publication(any());
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var first=new MappingWorker(instance,execution,null,false,Clock.fixed(now,ZoneOffset.UTC));
      var pending=pool.submit(first::poll);
      try{
        assertTrue(lastCheck.await(30,TimeUnit.SECONDS));
        var event=obj().put("eventId",UUID.randomUUID().toString()).put("version",UUID.randomUUID().toString())
            .put("effectiveAt",now.minusSeconds(1).toString()).put("sequence",1);
        for(String field:List.of("tenant","sourceId","bundleRef"))event.set(field,scope.required(field));
        var ack=installation.authority.withdrawals.receive(event,str(event,"eventId"));
        assertEquals(h(event),str(ack,"bodyHash"));
        assertEquals(0,posts);
      }finally{resume.countDown();}
      pending.get();
    }
    worker(240).poll();
    assertEquals(0,posts);
    assertEquals("REQUESTED",command().path("stage").textValue());
  }

  @Test void grantWaitReleasesAdmissionScopeAndInbox(){
    var waiting=new AtomicBoolean();
    pendingGrant=new CompletableFuture<>(){
      @Override public HttpResponse<byte[]> get(long timeout,TimeUnit unit)throws ExecutionException{
        admission();
        installation.journal.control(scope,state->null);
        installation.journal.inbox(root->null);
        waiting.set(true);
        throw new ExecutionException(new EOFException());
      }
    };
    worker(0).poll();
    assertTrue(waiting.get());
    assertTrue(admission().path("reconciling").asBoolean());
  }

  @ParameterizedTest @ValueSource(strings={"body","reset","502","504","eof","truncated",
      "Not an error","Internal error","Settings timeout","Stream not processed","refused","Stream cancelled","Processing capacity exceeded"})
  void lostGrantIsReconciledAcrossRestart(String kind){
    bodyFailure=kind.equals("body");
    lost=switch(kind){
      case "body" -> new IOException("synthetic read failure");
      case "reset" -> new java.net.SocketException("Connection reset");
      case "refused" -> new IOException("request not processed by peer");
      case "502","504" -> {grantStatus=Integer.parseInt(kind);yield null;}
      case "eof" -> new EOFException();
      case "truncated" -> new IOException("fixed content-length: 500, bytes received: 20",new EOFException());
      default -> new IOException("Received RST_STREAM: "+kind);
    };
    worker(0).poll();
    assertEquals("REQUESTED",command().path("stage").textValue());
    assertArrayEquals(original,canonical(command().required("request")));
    assertFalse(admission().has("stop"));
    assertTrue(admission().path("reconciling").asBoolean());
    if(grantStatus!=200)assertTrue(admission().path("due").asLong()>=now.getEpochSecond()+180);
    worker(grantStatus==200?1:179).poll();
    assertEquals(1,posts);
    worker(grantStatus==200?15:240).poll();
    assertEquals(2,admission().path("attempts").asInt());
    assertEquals(1,heads);
    assertEquals(2,posts);
    assertEquals("ACTIVE",command().path("stage").textValue());
    assertFalse(admission().has("reconciling"));
    assertEquals(committed,installation.authority.pinned(command().required("request")).orElseThrow());
  }

  @Test void lostConnectionIsTemporaryOnEveryCredentialedRoute()throws Exception{
    var gateway=new PublicationGatewayClient(JSON,"https://test.invalid","unused",tenant,
        (request,handler)->CompletableFuture.failedFuture(new IOException("Received RST_STREAM: Internal error")));
    Files.writeString(dir.resolve("ouf.udp.lot.ingestion.head.read"),"synthetic");
    Files.writeString(dir.resolve("ouf.onboarding.lot-grant.request"),"synthetic");
    var credentials=new LotCredentials(dir,cert);
    for(Runnable call:List.<Runnable>of(()->gateway.lotHead(scope,partition,credentials),
        ()->gateway.grant(obj().put("dueAt",now.toString()),credentials)))
      assertEquals(LotFailure.Reason.NETWORK,LotFailure.of(assertThrows(RuntimePorts.GatewayFailure.class,call::run)).reason());
  }

  @Test void lostGrantIsReplayedAfterASpentBudget(){
    lost=new IOException("Received RST_STREAM: Internal error");
    worker(0).poll();
    assertTrue(admission().path("reconciling").asBoolean());
    worker(RetryPolicy.SECONDS).poll();
    assertTrue(admission().has("done"));
    assertEquals(2,posts);
    assertArrayEquals(original,canonical(command().required("request")));
  }

  @ParameterizedTest @ValueSource(strings={"tls","wrappedTls","unknown","protocol",
      "Protocol error","Flow control error","Stream is closed","Frame size error","Compression state not updated",
      "TCP Connection error on CONNECT","Negotiated TLS parameters not acceptable","Use HTTP/1.1 for request","Unknown error: 14"})
  void tlsAndProtocolFailuresReplayTheSameGrant(String kind){
    bodyFailure=true;
    lost=switch(kind){
      case "tls" -> new javax.net.ssl.SSLHandshakeException("synthetic");
      case "wrappedTls" -> new IOException("Received RST_STREAM: Stream cancelled",new javax.net.ssl.SSLException("synthetic"));
      case "protocol" -> new java.net.ProtocolException("synthetic");
      case "unknown" -> {bodyFailure=false;yield new IOException("unknown");}
      default -> new IOException("Received RST_STREAM: "+kind);
    };
    worker(0).poll();
    assertEquals(kind.toLowerCase().contains("tls") && !kind.startsWith("Negotiated")?"TLS":"NETWORK",admission().path("reason").textValue());
    worker(240).poll();
    assertEquals(2,posts);
    assertArrayEquals(original,canonical(command().required("request")));
    assertTrue(admission().has("done"));
  }

  @ParameterizedTest @ValueSource(strings={"revoke","takeover","handoff","expiry"})
  void lastAuthorizationBeforeDispatch(String interruption)throws Exception{
    delivering=interruption.equals("handoff");
    var first=worker(0);
    var time=new AtomicReference<>(now);
    if(interruption.equals("expiry")){
      var clock=mock(Clock.class);
      when(clock.instant()).thenAnswer(call->time.get());
      first=new MappingWorker(replica(),execution,null,false,clock);
    }
    first.poll();
    first.poll();
    var lot=command().at("/request/lot");
    var id=LotJournal.partition(lot);
    assertEquals("STAGED",installation.journal.read(id).at("/jobs/read/receipt").textValue());
    if(delivering){
      for(int i=0;i<14 && !installation.journal.read(id).at("/jobs/onboarding").has("receipt");i++)first.poll();
      assertTrue(installation.journal.read(id).at("/jobs/onboarding").has("receipt"));
      first.poll(); // Recheck the grant after persisting the Onboarding receipt.
    }
    // A replacement worker has no unused pair from staging or recheck.
    var replacement=new MappingWorker(replica(),execution,null,false,
        (Clock)ReflectionTestUtils.getField(first,"clock"));
    checks.set(1);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var pending=pool.submit(replacement::poll);
      try{
        assertTrue(lastCheck.await(30,TimeUnit.SECONDS));
        assertEquals(0,sends.get());
        if(interruption.equals("expiry"))time.set(now.plusSeconds(90));
        else if(!interruption.equals("takeover"))worker(1).revoke(lot);
        else{
          worker(91).poll();
          assertEquals(1,sends.get());
          assertEquals(2,installation.journal.read(id).at("/jobs/prepare/attempts").asInt());
        }
      }finally{resume.countDown();}
      pending.get();
    }
    assertEquals(interruption.equals("takeover")?1:0,sends.get());
  }
}
