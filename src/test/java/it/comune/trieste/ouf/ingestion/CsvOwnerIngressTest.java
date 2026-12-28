package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class CsvOwnerIngressTest {
  @TempDir Path dir;
  PeriodicPeers peers;
  PeriodicIngress api;
  MappingInstallation installation;
  PeriodicReservationRepository repository=mock(PeriodicReservationRepository.class);
  PublicationGatewayClient gateway=mock(PublicationGatewayClient.class);
  PeriodicPreflight proof;
  ObjectNode candidate;
  String source,client;

  @BeforeEach void setup()throws Exception{
    configure(null);
  }

  private void configure(String tenant)throws Exception{
    peers=new PeriodicPeers(dir,tenant);
    candidate=CsvWorkersPostgresTest.candidate(CsvWorkersPostgresTest.csvBytes());
    var publication=candidate.withObject("/publication");
    publication.putArray("semanticReferenceBindings").addObject().put("semanticId","test").put("semanticVersion","1")
        .put("revisionId",UUID.randomUUID().toString()).put("publicationSetId",UUID.randomUUID().toString());
    publication.put("checksum",h(without(publication,"checksum")));
    var mapping=candidate.withObject("/mapping");
    mapping.withObject("/scope").put("tenant",peers.tenant).put("bundleRef",str(publication,"bundleId")+":"
        +str(publication,"bundleVersion")+":"+str(publication,"checksum"));
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    var evidence=candidate.withObject("/evidence");
    evidence.set("scope",mapping.required("scope"));
    evidence.set("bundleHash",mapping.required("bundleHash"));
    client=peers.identity.onboarding;
    proof=PeriodicPreflight.of(without(MappingExchange.grant(candidate,Instant.now().plusSeconds(3600)
        .truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString()),"events")
        .put("onboardingClient",client).put("gatewayCertificateSha256",peers.identity.certificate));
    source=str(proof.scope(),"sourceId");
    install(gateway,tenant!=null);
    when(repository.receive(peers.proof)).thenReturn(true);
    when(repository.receiveCsv(eq(proof),eq("part-0"),anyLong(),eq(false),any())).thenReturn(true);
    doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0))).when(gateway).candidate(any(),any());
  }

  private void install(PublicationGatewayClient publications,boolean periodic){
    installation=new MappingInstallation(publications,mock(ExecutionGatewayClient.class),dir.toString(),2000000,dir.toString(),CsvWorkersPostgresTest.apiDirectory(dir),
        peers.ingestionFingerprint,"",peers.tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",periodic);
    var context=new org.springframework.mock.web.MockServletContext();
    try{context.setAttribute(it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME,
        CsvRoleTest.readers(peers.tenant,"reader-u","reader-i"));}
    catch(Exception failure){throw new AssertionError(failure);}
    installation.setServletContext(context);
    installation.configureCsv("part-0",CsvWorkersPostgresTest.csvDirectory(dir),"https://exchange.invalid");
    installation.configurePeriodic(peers.profile,repository,peers.identity,mock(PeriodicRunRepository.class),"fetch",periodic,true,true);
    api=new PeriodicIngress(peers,installation);
  }

  private void preflight(int status,Map<String,Object> claims,String... binding)throws Exception{
    api.sendFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,null,status,claims,binding);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"UUID","comune-Trieste","limit"})
  void bothPreflightRoutesPreserveTheAuthenticatedTenant(String value)throws Exception{
    configure(switch(value){
      case "UUID" -> UUID.randomUUID().toString();
      case "limit" -> "a".repeat(256);
      default -> value;
    });
    preflight(200,Map.of(),"OWNER");
    assertEquals(peers.proof.hash(),api.preflight());
    verify(repository).receiveCsv(eq(proof),eq("part-0"),anyLong(),eq(false),any());
    verify(repository).receive(peers.proof);
  }

  @Test void bothPreflightRoutesRejectMalformedOrDifferentTenants()throws Exception{
    configure("comune-Trieste");
    for(var p:List.of(proof,peers.proof)){
      var id=str(p.scope(),"sourceId");
      for(String tenant:List.of("","a b","a\tb"," leading","trailing ","a".repeat(257),"comune-trieste")){
        ObjectNode body=p.body().deepCopy();
        body.withObject("/scope").put("tenant",tenant);
        api.sendFor(id,"lot-preflights",body,h(body),client,MappingAuthority.PREFLIGHT,null,tenant.equals("comune-trieste")?403:400,
            p==proof?Map.of():Map.of("source_id",id),p==proof?new String[]{"OWNER"}:new String[0]);
      }
    }
    verifyNoInteractions(repository,gateway);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void authenticatedApiCollisionBlocksTheOriginalThroughTheController(boolean lookup)throws Exception{
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",peers.source).put("bundleRef",str(peers.scope,"bundleRef"))
        .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt",Instant.now().toString());
    String id=str(event,"eventId"),route="row-model/onboarding/withdrawals",cap="ouf.ingestion.onboarding.withdrawals.write";
    api.sendFor(peers.source,route,event,id,client,cap,null,200);
    var other=event.deepCopy().put("sourceId",source);
    if(!lookup){
      when(repository.csvSource(peers.tenant,source)).thenReturn(true);
      api.sendFor(source,route,other,id,client,cap,null,403,Map.of(),"OWNER");
      api.sendFor(peers.source,route,event,id,client,cap,null,200);
      when(repository.csvSource(peers.tenant,source)).thenReturn(false);
    }
    var body=lookup?obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(other)):other;
    assertAll(
        ()->api.sendFor(source,lookup?route+"/lookup":route,body,id,client,cap,null,409),
        ()->api.sendFor(peers.source,route,event,id,client,cap,null,409),
        ()->assertEquals(2,installation.journal.inbox(s->s.path("conflicts").size()).intValue()));
  }

  @Test void activeSpringContextRequiresSeparateDirectoriesAndExchangeOrigin(){
    var apiDir=CsvWorkersPostgresTest.apiDirectory(dir);
    var csvDir=CsvWorkersPostgresTest.csvDirectory(dir);
    var context=new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        // As SpringApplication does: the settings of the copy are durations.
        .withInitializer(c->c.getBeanFactory().setConversionService(
            org.springframework.boot.convert.ApplicationConversionService.getSharedInstance()))
        .withUserConfiguration(MappingInstallation.class,MappingApi.class,MappingControlApi.class,
            MappingServiceIdentity.class,MappingWorker.class,PeriodicProfile.class,ExecutionGatewayClient.class)
        .withBean(org.springframework.security.oauth2.jwt.JwtDecoder.class,()->PeriodicIngress.DECODER)
        .withBean(PeriodicReservationRepository.class,()->repository)
        .withBean(PeriodicRunRepository.class,()->mock(PeriodicRunRepository.class))
        .withBean(VerticalCursorRepository.class,()->mock(VerticalCursorRepository.class))
        .withBean(PublicationGatewayClient.class,()->gateway)
        .withBean(com.fasterxml.jackson.databind.ObjectMapper.class,()->JSON)
        .withBean(GatewayPacing.class,()->new GatewayPacing(k->null))
        .withBean(FileReadSettings.class,()->FileReadSettings.DEFAULT)
        .withBean(RunExecutionRepository.class,()->mock(RunExecutionRepository.class))
        .withPropertyValues("ouf.ingestion.iam.enabled=true","ouf.ingestion.activation.enabled=true",
            "ouf.ingestion.execution.enabled=true","ouf.ingestion.activation.tenant-id="+peers.tenant,
            "ouf.ingestion.activation.gateway-url=https://internal.invalid","ouf.ingestion.activation.token-file=unused",
            "ouf.ingestion.mapping-bundle.enabled=true","ouf.ingestion.mapping-bundle.controls-enabled=true",
            "ouf.ingestion.mapping-bundle.token-directory="+apiDir,"ouf.ingestion.mapping-bundle.csv-token-directory="+csvDir,
            "ouf.ingestion.mapping-bundle.directory="+dir,"ouf.ingestion.mapping-bundle.authority-directory="+dir,
            "ouf.ingestion.mapping-bundle.client-certificate-sha256="+peers.ingestionFingerprint,
            "ouf.ingestion.mapping-bundle.gateway-certificate-sha256="+peers.identity.certificate,
            "ouf.ingestion.mapping-bundle.onboarding-client=owner","ouf.ingestion.mapping-bundle.authorization-client=auth",
            "ouf.ingestion.mapping-bundle.ingestion-reader=reader-i","ouf.ingestion.mapping-bundle.udp-reader=reader-u",
            "ouf.ingestion.mapping-bundle.onboarding-decision-path=/api/internal/v1/onboarding/ingestion-decision",
            "ouf.ingestion.mapping-bundle.authorization-decision-path=/api/internal/v1/authorization/ingestion-decision");
    for(String url:List.of("","https://internal.invalid","http://exchange.invalid","https://exchange.invalid/path"))
      context.withPropertyValues("ouf.ingestion.mapping-bundle.exchange-gateway-url="+url)
          .run(c->assertNotNull(c.getStartupFailure()));
    var wired=context.withPropertyValues("ouf.ingestion.mapping-bundle.exchange-gateway-url=https://exchange.invalid");
    wired.withPropertyValues("ouf.ingestion.mapping-bundle.csv-token-directory="+apiDir)
        .run(c->assertNotNull(c.getStartupFailure()));
    wired.run(c->{
      assertNull(c.getStartupFailure());
      assertTrue(c.getBean(MappingInstallation.class).csvEnabled());
      assertNotNull(c.getBean(MappingWorker.class));
    });
  }

  @Test void noSourceClaimWithoutExactlyOneTrustedBindingIsNeverCsv()throws Exception{
    preflight(403,Map.of());
    preflight(403,Map.of(),"OWNER","OWNER");
    preflight(403,Map.of(),"owner");
    preflight(403,Map.of("source_id",List.of(source)),"OWNER");
    preflight(403,Map.of("source_id",""),"OWNER");
    preflight(403,Map.of("source_id",source),"OWNER");
    preflight(403,Map.of("source_id",source));
    for(var fault:List.of(PeriodicIngress.Fault.CLIENT,PeriodicIngress.Fault.POLICY,PeriodicIngress.Fault.SCOPE,
        PeriodicIngress.Fault.WRONG_CERTIFICATE,PeriodicIngress.Fault.MISSING_CERTIFICATE))
      api.sendFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,fault,403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void explicitDenyWinsOverTheTemplateMember()throws Exception{
    api.denyCsv=true;
    preflight(403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void rejectedOrUnverifiableConfirmationCannotReserve()throws Exception{
    for(String field:List.of("scope","contract","state","mode","candidateHash","evidenceHash","extra","validUntil")){
      doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0)).put(field,"untrusted"))
          .when(gateway).candidate(any(),any());
      preflight(403,Map.of(),"OWNER");
    }
    for(long until:List.of(0L,System.currentTimeMillis()+90000)){
      doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0)).put("validUntil",until))
          .when(gateway).candidate(any(),any());
      preflight(403,Map.of(),"OWNER");
    }
    doThrow(new RuntimePorts.GatewayFailure("HTTP_403",AdapterSpi.ErrorClass.AUTH_ROUTE))
        .when(gateway).candidate(any(),any());
    preflight(403,Map.of(),"OWNER");
    doThrow(new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofMinutes(1)))
        .when(gateway).candidate(any(),any());
    preflight(503,Map.of(),"OWNER");
    verifyNoInteractions(repository);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"403,503","409,403","500,503","501,503","503,503","599,503"})
  void csvOwnerResponses(int status,int semanticStatus)throws Exception{
    var policy=CsvRoleTest.readers(peers.tenant,"reader-u","reader-i");
    var csv=LotCredentials.csv(dir.resolve("csv"),installation.credentials,peers.tenant,()->policy);
    for(String scope:List.of("ouf.onboarding.lot-candidate.read",LotRuntime.ONBOARDING_WRITE,LotRuntime.UDP_WRITE,
        "ouf.authorization.ingestion-decision.read","ouf.udp.lot.ingestion.head.read",CsvPublication.CONTENT_SCOPE,"datalake.write"))
      Files.writeString(csv.directory().resolve(scope),IngestionIamHttpBoundaryTest.token(
          IngestionIamHttpBoundaryTest.KEY,IngestionIamHttpBoundaryTest.ISSUER,"synthetic",peers.tenant,
          "SERVICE",scope,Instant.now().plusSeconds(300),Map.of("client_id","reader-i")));
    HttpResponse<byte[]> reply=mock(HttpResponse.class);
    when(reply.sslSession()).thenReturn(Optional.of(peers.session));
    when(reply.statusCode()).thenReturn(status);
    when(reply.body()).thenReturn(canonical(obj()));
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Retry-After",List.of("180")),(k,v)->true));
    var owner=new PublicationGatewayClient(JSON,peers.endpoint,"unused",peers.tenant,
        (request,handler)->CompletableFuture.completedFuture(reply));
    var http=mock(HttpClient.class);
    doReturn(CompletableFuture.completedFuture(reply)).when(http).sendAsync(any(),any());
    var execution=new ExecutionGatewayClient(JSON,null,peers.endpoint,"unused");
    org.springframework.test.util.ReflectionTestUtils.setField(execution,"http",http);
    var confirmation=assertOwnerWait(status,()->CsvPublication.confirm(proof,owner,csv));
    var outcome=obj().put("outcomeHash",h(candidate));
    var lot=obj().put("ingestionRunId",UUID.randomUUID().toString()).set("scope",proof.scope());
    var bundle=new ExecutionBundle("file","1",h(candidate),source,"INTERNAL_MANAGED_CSV","object://test/file",
        Map.of("expectedSize",1,"expectedHash",h(candidate)));
    var calls=Map.<String,org.junit.jupiter.api.function.Executable>of(
        "Onboarding outcome",()->execution.postLot(LotRuntime.ONBOARDING,outcome,str(outcome,"outcomeHash"),csv,null),
        "UDP outcome",()->execution.postLot(LotRuntime.UDP,outcome,str(outcome,"outcomeHash"),csv,null),
        "UDP head",()->owner.lotHead(proof.scope(),csv),
        "Authorization",()->owner.mappingDocument(
            "/api/internal/v1/authorization/ingestion-decision?scopeHash="+h(proof.scope()).substring(7),
            csv,"ouf.authorization.ingestion-decision.read"),
        "Object Storage",()->execution.lotCsv(bundle,csv,CsvPublication.CONTENT_SCOPE),
        "Data Lake",()->execution.lotRaw(lot,"type","object",new byte[]{1},"raw:"+"a".repeat(64),csv,"datalake.write"));
    calls.forEach((name,call)->assertAll(name,()->{
      if(name.equals("Onboarding outcome") && status==409){
        var refusal=assertThrows(LotBulkContract.Refused.class,call);
        assertEquals(LotBulkContract.Action.WAIT_RELEASE,refusal.action);
        assertEquals(409,refusal.status);
        assertEquals(Duration.ofSeconds(180),refusal.after);
        assertFalse(LotFailure.of(refusal).definitive());
      }else assertOwnerWait(status,call);
    }));
    verify(http,times(4)).sendAsync(any(),any());
    doThrow(confirmation).when(gateway).candidate(any(),any());
    preflight(503,Map.of(),"OWNER");
    verifyNoInteractions(repository);
    when(repository.csvReserved(proof.scope())).thenReturn(true);
    when(repository.confirmed(proof.scope())).thenReturn(true);
    when(repository.read(proof.scope(),false)).thenReturn(proof);
    api.sendFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,null,503,Map.of(),"OWNER");
    verify(gateway,times(2)).candidate(any(),any());
    assertAll(()->semanticCheck(reply,semanticStatus,false),()->semanticCheck(reply,semanticStatus,true));
    verify(repository,never()).checkedCsv(any(CsvPublication.class),anyLong(),anyBoolean(),any());
    if(status==500){
      var historical=assertThrows(RuntimePorts.GatewayFailure.class,
          ()->owner.lotHead(peers.scope,new LotCredentials(dir,peers.ingestionFingerprint)));
      assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,historical.errorClass());
      assertEquals(503,MappingApi.failureResponse(historical,403,false).build().getStatusCode().value());
    }
  }

  private void semanticCheck(HttpResponse<byte[]> failure,int expected,boolean fallback)throws Exception{
    var token=Files.writeString(dir.resolve("semantic"),"synthetic");
    var query=obj();
    for(String key:List.of("scope","candidateHash","evidenceHash"))query.set(key,proof.body().required(key));
    String confirm="/api/internal/v1/onboarding/lot-candidates/resolve";
    String single="/api/semantic/v1/references:resolve";
    var paths=new ArrayList<String>();
    install(new PublicationGatewayClient(JSON,peers.endpoint,token.toString(),peers.tenant,(request,handler)->{
      var path=request.uri().getPath();
      paths.add(path);
      if(path.equals(fallback?single:ReferenceBatch.PATH))return CompletableFuture.completedFuture(failure);
      HttpResponse<byte[]> reply=mock(HttpResponse.class);
      when(reply.sslSession()).thenReturn(Optional.of(peers.session));
      when(reply.headers()).thenReturn(GatewayPacing.NO_HEADERS);
      when(reply.statusCode()).thenReturn(path.equals(confirm)?200:404);
      if(path.equals(confirm))when(reply.body()).thenReturn(canonical(CsvWorkersPostgresTest.approved(query)));
      return CompletableFuture.completedFuture(reply);
    },new GatewayPacing(k->k.endsWith("references-per-minute")?"60000":null)),false);
    var result=api.exchangeFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,null,
        expected,Map.of(),"OWNER");
    assertEquals(fallback?List.of(confirm,ReferenceBatch.PATH,single):List.of(confirm,ReferenceBatch.PATH),paths);
    var wait=result.getResponse().getHeader("Retry-After");
    if(expected==503)assertTrue(Long.parseLong(wait)>=180);
    else assertNull(wait);
  }

  private static RuntimeException assertOwnerWait(int status,org.junit.jupiter.api.function.Executable call){
    RuntimeException failure;
    if(status==403 || status==409){
      var wait=assertThrows(LotRuntime.Transient.class,call);
      assertEquals(status,wait.status);
      assertEquals(Duration.ofSeconds(180),wait.after);
      assertEquals(status==403?LotFailure.Reason.ACCESS:LotFailure.Reason.CONFIGURATION,LotFailure.of(wait).reason());
      failure=wait;
    }else{
      var gateway=assertThrows(RuntimePorts.GatewayFailure.class,call);
      assertEquals(status,gateway.httpStatus());
      failure=gateway;
    }
    assertFalse(LotFailure.of(failure).definitive());
    var response=MappingApi.failureResponse(failure,403,true).build();
    assertEquals(503,response.getStatusCode().value());
    assertTrue(Long.parseLong(response.getHeaders().getFirst("Retry-After"))>=180);
    return failure;
  }

  @Test void transientOwnerWithoutDelayStillProvidesRetryAfter()throws Exception{
    doThrow(new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE))
        .when(gateway).candidate(any(),any());
    var result=api.exchangeFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,
        null,503,Map.of(),"OWNER");
    assertEquals("5",result.getResponse().getHeader("Retry-After"));
  }

  @Test void checkRequiresReservationAndFreshProofOfTheSameCandidate()throws Exception{
    String route="mapping-compatibility";
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,403,Map.of(),"OWNER");
    when(repository.csvReserved(proof.scope())).thenReturn(true);
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.confirmed(proof.scope())).thenReturn(true);
    when(repository.read(proof.scope(),false)).thenReturn(proof);
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,403);
    var mixed=candidate.deepCopy();
    mixed.withObject("/publication").put("environment","other");
    api.sendFor(source,route,mixed,null,client,MappingAuthority.CHECK,null,403,Map.of(),"OWNER");
    verifyNoInteractions(gateway);
    doThrow(new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE))
        .when(gateway).candidate(any(),any());
    api.sendFor(source,route,candidate,null,client,MappingAuthority.CHECK,null,503,Map.of(),"OWNER");
    verify(repository,never()).checkedCsv(any(CsvPublication.class),anyLong(),anyBoolean(),any());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"57P01,503","55P03,503","53300,503","28P01,500","23505,500","08006,500"})
  void databaseFailureIsNeverAPreflightDenial(String state,int status)throws Exception{
    var error=new org.springframework.transaction.CannotCreateTransactionException("tx",
        new org.springframework.jdbc.CannotGetJdbcConnectionException("db",new java.sql.SQLException("fixture",state)));
    doThrow(error).when(repository).receiveCsv(eq(proof),eq("part-0"),anyLong(),eq(false),any());
    preflight(status,Map.of(),"OWNER");
  }

  @Test void ownerApprovalBeforeReservation()throws Exception{
    preflight(200,Map.of(),"OWNER");
    var order=inOrder(gateway,repository);
    order.verify(gateway).candidate(any(),any());
    order.verify(repository).receiveCsv(eq(proof),eq("part-0"),anyLong(),eq(false),any());
  }

  @Test void apiSourceCannotBeRelabelledCsv()throws Exception{
    api.sendFor(peers.source,"lot-preflights",peers.proof.body(),peers.proof.hash(),client,
        MappingAuthority.PREFLIGHT,null,403,Map.of(),"OWNER");
    verifyNoInteractions(repository,gateway);
  }

  @Test void authorizationDenialBeforePositiveCannotReopenTheLot()throws Exception{
    String ref=str(proof.scope(),"bundleRef");
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",source).put("bundleRef",ref).put("version",UUID.randomUUID().toString())
        .put("sequence",2).put("authorityVersion",2).put("effectiveAt",Instant.now().minusSeconds(1).toString())
        .put("freshUntil",Instant.now().plusSeconds(120).toString()).put("configRevision",1).put("allowed",false)
        .put("producer","AUTHORIZATION").put("operation","MAPPING_READ").put("withdrawalHead",0)
        .put("scope",arr().add("MAPPING_READ").add(ref).add("INGESTION_RUNTIME").toString()).put("decisionRef","test");
    String id=str(event,"eventId"),route="row-model/authorization/decisions",cap="ouf.ingestion.authorization.decisions.write";
    String auth=PeriodicIngress.AUTHORIZATION;
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.control(event,false)).thenReturn(proof);
    api.sendFor(source,route,event,id,client,cap,null,403,Map.of(),"OWNER");
    api.sendFor(source,route,event,id,auth,cap,null,403);
    var unreadable=event.deepCopy().put("extra",true);
    when(repository.control(unreadable,false)).thenReturn(proof);
    api.sendFor(source,route,unreadable,id,client,cap,null,403,Map.of(),"OWNER");
    installation.authority.withdrawals.check(proof.scope(),0);
    api.sendFor(source,route,unreadable,id,auth,cap,null,503,Map.of(),"OWNER");
    assertThrows(MappingWithdrawals.Unreadable.class,()->installation.authority.withdrawals.check(proof.scope(),0));
    when(repository.confirmedSource(peers.tenant,source)).thenReturn(true);
    var question=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(unreadable));
    var absent=api.sendFor(source,route+"/lookup",question,id,auth,cap,null,200,Map.of(),"OWNER");
    assertEquals("ABSENT",str(absent,"status"));
    api.sendFor(source,route,event,id,auth,cap,null,200,Map.of(),"OWNER");
    var positive=event.deepCopy().put("sequence",1).put("authorityVersion",1).put("allowed",true)
        .put("eventId",UUID.randomUUID().toString());
    when(repository.control(positive,true)).thenReturn(proof);
    api.sendFor(source,route,positive,str(positive,"eventId"),auth,cap,null,200,Map.of(),"OWNER");
    assertThrows(IllegalArgumentException.class,()->installation.authority.preventive(proof));
    var lookup=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(event));
    api.sendFor(source,route+"/lookup",lookup,id,auth,cap,null,200,Map.of(),"OWNER");
    var collision=event.deepCopy().put("decisionRef","changed");
    when(repository.control(collision,false)).thenReturn(proof);
    api.sendFor(source,route,collision,id,auth,cap,null,409,Map.of(),"OWNER");
  }

  @Test void newProducerKeepsTheOriginalPreflightAndRechecksBeforeReservation()throws Exception{
    String original=str(proof.body(),"onboardingClient");
    client=UUID.randomUUID().toString();
    doAnswer(call->{
      api.policy.refreshFailure("BUNDLE_LOAD_FAILED");
      return CsvWorkersPostgresTest.approved(call.getArgument(0));
    }).when(gateway).candidate(any(),any());
    var waiting=api.exchangeFor(source,"lot-preflights",proof.body(),proof.hash(),client,MappingAuthority.PREFLIGHT,null,503,
        Map.of(),"OWNER").getResponse();
    assertEquals("5",waiting.getHeader("Retry-After"));
    verifyNoInteractions(repository);
    doAnswer(call->CsvWorkersPostgresTest.approved(call.getArgument(0))).when(gateway).candidate(any(),any());
    preflight(200,Map.of(),"OWNER");
    verify(repository).receiveCsv(eq(proof),eq("part-0"),anyLong(),eq(false),any());
    assertEquals(original,str(proof.body(),"onboardingClient"));
    assertEquals(proof.hash(),h(proof.body()));
  }

  @Test void revokeAfterAuthenticationBeforeInboxWriteThenLookupWithSuccessor()throws Exception{
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",source).put("bundleRef",str(proof.scope(),"bundleRef"))
        .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt",Instant.now().toString());
    String id=str(event,"eventId"),route="row-model/onboarding/withdrawals",cap="ouf.ingestion.onboarding.withdrawals.write";
    var lookup=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(event));
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.confirmedSource(peers.tenant,source)).thenReturn(true);
    when(repository.control(event,false)).thenAnswer(call->{
      var active=api.policy.currentSnapshot().bundle();
      it.comune.trieste.ouf.authorization.TestAuthorization.install(api.policy,
          new it.comune.trieste.ouf.authorization.AuthorizationPolicy.PolicyBundle(
              active.bundleId(),2,Instant.now(),active.capabilities(),List.of()));
      return proof;
    }).thenReturn(proof);
    api.sendFor(source,route,event,id,client,cap,null,403,Map.of(),"OWNER");
    String next=UUID.randomUUID().toString();
    var absent=api.sendFor(source,route+"/lookup",lookup,id,next,cap,null,200,Map.of(),"OWNER");
    assertEquals("ABSENT",str(absent,"status"));
    var ack=api.sendFor(source,route,event,id,next,cap,null,200,Map.of(),"OWNER");
    assertFalse(ack.required("duplicate").asBoolean());
    var found=api.sendFor(source,route+"/lookup",lookup,id,UUID.randomUUID().toString(),cap,null,200,Map.of(),"OWNER");
    assertTrue(found.required("duplicate").asBoolean());
    assertEquals(without(ack,"duplicate"),without(found,"duplicate"));
  }

  @Test void earlyDenialRequiresReservationAndIsDurable()throws Exception{
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant)
        .put("sourceId",source).put("bundleRef",str(proof.scope(),"bundleRef"))
        .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt",Instant.now().toString());
    String id=str(event,"eventId"),route="row-model/onboarding/withdrawals",cap="ouf.ingestion.onboarding.withdrawals.write";
    api.sendFor(source,route,event,id,client,cap,null,403,Map.of(),"OWNER");
    when(repository.csvSource(peers.tenant,source)).thenReturn(true);
    when(repository.control(event,false)).thenReturn(proof);
    api.sendFor(source,route,event,id,client,cap,null,200,Map.of(),"OWNER");
    var lookup=obj().put("eventId",id).put("tenant",peers.tenant).put("sourceId",source).put("bodyHash",h(event));
    api.sendFor(source,route+"/lookup",lookup,id,client,cap,null,200,Map.of(),"OWNER");
    assertThrows(IllegalArgumentException.class,()->installation.authority.preventive(proof));
  }
}
