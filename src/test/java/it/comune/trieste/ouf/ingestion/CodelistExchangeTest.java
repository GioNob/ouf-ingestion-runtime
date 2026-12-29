package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.time.*;
import static it.comune.trieste.ouf.ingestion.CodelistExchange.*;
import it.comune.trieste.ouf.authorization.*;
import org.junit.jupiter.api.Test;

class CodelistExchangeTest {
  @Test void csvCheckAllowsOnlyPairedTrueWithoutChangingBytes(){
    ObjectNode c=fixture("CHECK_I").at("/request/body").deepCopy();
    c.withObject("/mapping").put("openLinksV1",true);
    c.withObject("/evidence/thsApproval").put("openLinksV1",true);
    var original=canonical(c);
    validate("check",c);
    assertArrayEquals(original,canonical(c));
    c.withObject("/evidence/thsApproval").put("openLinksV1",false);
    assertThrows(IllegalArgumentException.class,()->validate("check",c));
  }
  /** Both peers check the mapping again before Onboarding answers. Nobody waits in front of the worker that asks. */
  @Test void theMappingEvidenceHasTimeForANationalList(){
    var credentials=spy(new LotCredentials(Path.of("."),"synthetic",LotRuntime.Dispatch.DIRECT,"tenant",()->null));
    doReturn("synthetic").when(credentials).read(any(),any());
    doNothing().when(credentials).verify(any());
    doNothing().when(credentials).authorize(any(),any());
    var allowed=new java.util.HashMap<String,Long>();
    var client=new PublicationGatewayClient(JSON,"https://gateway","unused","tenant",(request,handler)->{
      allowed.put(request.uri().getPath(),request.timeout().orElseThrow().toSeconds());
      java.net.http.HttpResponse<byte[]> reply=mock(java.net.http.HttpResponse.class);
      when(reply.statusCode()).thenReturn(200);
      when(reply.body()).thenReturn("{}".getBytes());
      when(reply.headers()).thenReturn(java.net.http.HttpHeaders.of(Map.of(),(k,v)->true));
      return java.util.concurrent.CompletableFuture.completedFuture(reply);
    });
    client.mappingDocument("/evidence",credentials,MappingAuthority.EVIDENCE);
    client.mappingDocument("/other",credentials,LotRuntime.READ);
    assertEquals(Map.of("/evidence",40L,"/other",40L),allowed);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "401,TOKEN","408,SERVICE","425,SERVICE","429,SERVICE","507,SERVICE",
      "400,CONFIGURATION","403,ACCESS","404,CONFIGURATION","409,CONFIGURATION","418,CONFIGURATION",
      "413,INVALID","422,INVALID","451,CONFIGURATION","499,CONFIGURATION"})
  void slotPublicationVerdict(int status,LotFailure.Reason reason){
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    var tenant=str(proof.scope(),"tenant");
    var installation=mock(MappingInstallation.class);
    var activation=mock(PublishedActivation.class);
    when(activation.tenantId()).thenReturn(tenant);
    when(installation.exchange(proof.body())).thenReturn(true);
    var credentials=spy(new LotCredentials(Path.of("."),"synthetic",LotRuntime.Dispatch.DIRECT,tenant,()->null));
    doReturn("synthetic").when(credentials).read(any(),any());
    doNothing().when(credentials).verify(any());
    doNothing().when(credentials).authorize(any(),any());
    var client=new PublicationGatewayClient(JSON,"https://gateway","unused",tenant,(request,handler)->{
      java.net.http.HttpResponse<byte[]> reply=mock(java.net.http.HttpResponse.class);
      when(reply.statusCode()).thenReturn(status);
      when(reply.headers()).thenReturn(java.net.http.HttpHeaders.of(Map.of("Retry-After",List.of("90001")),(k,v)->true));
      return java.util.concurrent.CompletableFuture.completedFuture(reply);
    });
    when(installation.verifyPeriodicPublication(activation,proof)).thenAnswer(i->{
      client.mappingDocument("/api/internal/v1/onboarding/publications/source/active",credentials,LotRuntime.READ);
      throw new AssertionError();
    });
    var error=assertThrows(RuntimeException.class,()->client.verifySlot(activation,proof,installation,()->{}));
    verify(credentials).verify(any());
    var db=mock(org.springframework.jdbc.core.simple.JdbcClient.class,RETURNS_DEEP_STUBS);
    var update=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("periodic_retry_at"))).thenReturn(update);
    var claim=new RunStateRepository.ScheduleClaim(UUID.randomUUID(),tenant,"source",60,"worker");
    new PeriodicSlotRepository(db,null,JSON).failed(new PeriodicSlotRepository.Attempt(
        claim,null,1,null,null,null,proof.hash(),128),error);
    assertEquals(reason,LotFailure.of(error).reason());
    boolean retry=reason!=LotFailure.Reason.INVALID;
    verify(update).param("retry",retry);
    verify(update).param("delay",retry?90001L:0L);
    verify(update).param("code",retry?"ING_DEPENDENCY_UNAVAILABLE":"ING_EXECUTION_GATEWAY_"+status);
  }

  @Test void exchangeClassifiesEveryClientStatus(){
    for(int code=400;code<500;code++){
      int status=code;
      if(Set.of(401,403,408,425,429).contains(code))
        assertThrows(LotRuntime.Transient.class,()->status(status,List.of()));
      else assertEquals(code,assertThrows(Refusal.class,()->status(status,List.of()),"HTTP "+code).status);
    }
  }

  @Test void verificationKeepsTheWholeRequestedPause(){
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    var db=mock(org.springframework.jdbc.core.simple.JdbcClient.class,RETURNS_DEEP_STUBS);
    var update=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("verification_retry_at"))).thenReturn(update);
    var schedules=new PeriodicScheduleRepository(db,JSON);
    for(var after:List.of(Duration.ofSeconds(30),Duration.ofHours(30))){
      long expected=after.toSeconds();
      schedules.failed(mock(PublishedActivation.class),proof,
          new PeriodicReservationRepository.Verification(1,1),new LotRuntime.Transient(after));
      verify(update).param("delay",expected);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"STALE_POLICY_BUNDLE,503","NO_POLICY_BUNDLE,503","CAPABILITY_DENIED,403"})
  void policyAvailability(String reason,int expected){
    var denied=new SecurityException(reason);
    var api=new MappingApi(null,null);
    var request=http("PREFLIGHT");
    try(var owner=mockStatic(it.comune.trieste.ouf.authorization.OwnerAuthorization.class)){
      owner.when(()->it.comune.trieste.ouf.authorization.OwnerAuthorization.bind(any())).thenThrow(denied);
      for(boolean recovery:List.of(false,true)){
        var failure=assertThrows(RuntimeException.class,()->new CodelistIngress.Identity().verify(request,obj(),recovery));
        assertEquals(expected,new CodelistIngress.Endpoint(){}.error(failure).getStatusCode().value());
      }
    }
    assertEquals(expected,api.refused(denied,request).getStatusCode().value());
    request.setAttribute("codelistExchange",true);
    assertEquals(expected,api.refused(denied,request).getStatusCode().value());
  }

  @Test void disabledExchangeStillAcceptsExtendedApiPreflight()throws Exception{
    var installation=mock(MappingInstallation.class);
    var identity=mock(MappingServiceIdentity.class);
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    when(installation.periodicEnabled()).thenReturn(true);
    when(identity.verifyPreflight(any(),eq(proof))).thenReturn(MappingServiceIdentity.Profile.API);
    when(installation.receive(proof)).thenReturn(true);
    var result=new MappingApi(installation,identity).preflight(http("PREFLIGHT"));
    assertEquals(200,result.getStatusCode().value());
    assertEquals("no-store",result.getHeaders().getFirst("Cache-Control"));
    assertEquals(fixture("PREFLIGHT").at("/response/body"),result.getBody());
    var nanos=http("PREFLIGHT");
    ObjectNode body=proof.body().deepCopy();
    String until="2026-01-15T09:00:00.123456789Z";
    nanos.setContent(canonical(body.put("expiresAt",until).put("attestationExpiresAt",until)));
    assertEquals(400,new MappingApi(installation,identity).preflight(nanos).getStatusCode().value());
  }
  @Test void expiredLocalSnapshotFailsClosedUntilRefresh()throws Exception{
    var clock=mock(Clock.class);
    var now=Instant.parse("2026-01-15T09:00:00Z");
    when(clock.instant()).thenReturn(now);
    var engine=new LocalAuthorization(clock,Duration.ofMinutes(5));
    var bundle=TestAuthorization.runtime("producer","SERVICE",Set.of(MappingAuthority.PREFLIGHT))
        .currentSnapshot().bundle();
    TestAuthorization.install(engine,bundle);
    engine.refreshFailure("BUNDLE_LOAD_FAILED");
    when(clock.instant()).thenReturn(now.plusSeconds(301));
    var request=http("PREFLIGHT");
    request.setUserPrincipal(TestAuthorization.principal("producer","SERVICE",Set.of(MappingAuthority.PREFLIGHT)));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,engine);
    var installation=mock(MappingInstallation.class);
    when(installation.periodicEnabled()).thenReturn(true);
    var api=new MappingApi(installation,new MappingServiceIdentity(null,"producer","iam","cert","tenant-a"));
    when(installation.exchange(any())).thenReturn(true);
    var stale=assertThrows(SecurityException.class,()->api.preflight(request));
    assertEquals("STALE_POLICY_BUNDLE",stale.getMessage());
    assertEquals(503,api.refused(stale,request).getStatusCode().value());
    verify(installation,never()).receive(any());
    for(boolean recovery:List.of(false,true))
      assertThrows(LotRuntime.Transient.class,()->new CodelistIngress.Identity().verify(request,obj(),recovery));
    TestAuthorization.install(engine,bundle);
    assertNotNull(OwnerAuthorization.bind(request));
  }
  @Test void unprovenFailuresCannotCloseVerification(){
    for(var failure:List.of(new IllegalStateException(),new LotRuntime.Transient(null),
        RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",403,null,null),
        new SecurityException("STALE_POLICY_BUNDLE"))){
      assertFalse(LotFailure.of(failure).definitive());
      assertEquals(900,LotFailure.of(failure).verificationDelay(128,900));
    }
    assertTrue(LotFailure.of(new Refusal(403)).definitive());
    // Refused here, on the evidence of the owner. A 403 of a service on the way says less.
    var service=LotFailure.of(CodelistExchange.failure(403,List.of("90"),"ING_ACTIVATION_GATEWAY_403"));
    assertEquals(LotFailure.Reason.ACCESS,service.reason());
    assertEquals(Duration.ofSeconds(90),service.after());
    assertTrue(LotFailure.of(new IllegalArgumentException("ING_CONTENT_DRIFT")).definitive());
    assertEquals(503,LotFailure.response(new IllegalStateException(),422));
  }
  static final Path ROOT=Path.of("contracts/ouf.codelist-exchange.v1");
  static final JsonNode VECTORS=read("vectors.json");
  static JsonNode fixture(String name){return VECTORS.required(name);}
  static JsonNode read(String name){
    try{return parse(Files.readAllBytes(ROOT.resolve(name)));}
    catch(Exception e){throw new AssertionError(e);}
  }
  static ObjectNode fresh(){
    ObjectNode mandate=fixture("FIRST_LOT").at("/request/body").deepCopy();
    return mandate.put("expiresAt",java.time.Instant.now().plusSeconds(120).toString());
  }
  @Test void ownerManifest()throws Exception{
    for(var file:read("manifest.json").required("files").properties())
      assertEquals(file.getValue().textValue(),digest(Files.readAllBytes(ROOT.resolve(file.getKey()))));
    assertEquals(str(read("routes.json"),"profileManifest"),
        digest(Files.readAllBytes(ROOT.resolveSibling("ouf.codelist.v1").resolve("manifest.json"))));
    assertEquals("sha256:da4d8704c46e654e672a374adfec8951e4d3a9564f8d7960ab66325b33681a03",
        digest(Files.readAllBytes(ROOT.resolve("manifest.json"))));
  }
  @Test void nativeBundleReferenceInCompletion(){
    var v=fixture("RECHECK");
    var done=CodelistRecoveryWorker.completion(v.at("/request/body"),"RESOLVED",v.at("/response/body/value"));
    assertEquals(v.at("/response/body/targetBundleRef"),done.required("targetBundleRef"));
  }
  @Test void readClosedForbidsOriginal(){
    var v=fixture("READ_CLOSED");
    ObjectNode reply=v.at("/response/body").deepCopy();
    reply.put("original","forbidden");
    assertThrows(RuntimeException.class,()->CodelistGateway.check(v.at("/request/body/request"),reply,1));
  }

  @Test void readRejectsDescriptorRevisionDrift(){
    var command=fixture("READ").at("/request/body");
    ObjectNode reply=fixture("READ").at("/response/body").deepCopy();
    CodelistGateway.verify(command,reply);
    reply.withObject("/descriptor").put("revisionId","00000000-0000-4000-8000-000000000003");
    assertThrows(IllegalArgumentException.class,()->CodelistGateway.verify(command,reply));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"507,7200","501,invalid","500,180","599,90001"})
  void candidateFailureDefersPreflightAndCheck(int status,String after)throws Exception{
    var installation=mock(MappingInstallation.class);
    installation.bulk=LotBulkSettings.OFF;
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    var tenant=str(proof.scope(),"tenant");
    var identity=spy(new MappingServiceIdentity(null,str(proof.body(),"onboardingClient"),"authorization",
        str(proof.body(),"gatewayCertificateSha256"),tenant));
    var api=new MappingApi(installation,identity);
    var credentials=spy(new LotCredentials(Path.of("."),"synthetic",LotRuntime.Dispatch.DIRECT,tenant,()->null));
    doReturn("synthetic").when(credentials).read(any(),any());
    doNothing().when(credentials).verify(any());
    doNothing().when(credentials).authorize(any(),any());
    var client=new PublicationGatewayClient(JSON,"https://gateway","unused",tenant,(request,handler)->{
      assertTrue(request.uri().getPath().endsWith("/lot-candidates/resolve"));
      java.net.http.HttpResponse<byte[]> reply=mock(java.net.http.HttpResponse.class);
      when(reply.statusCode()).thenReturn(status);
      when(reply.headers()).thenReturn(java.net.http.HttpHeaders.of(Map.of("Retry-After",List.of(after)),(k,v)->true));
      return java.util.concurrent.CompletableFuture.completedFuture(reply);
    });
    when(installation.exchange(proof.body())).thenReturn(true);
    when(installation.csvEnabled()).thenReturn(true);
    doReturn(MappingServiceIdentity.Profile.CSV).when(identity).verifyPreflight(any(),eq(proof));
    when(installation.receiveCsv(eq(proof),any())).thenAnswer(i->CsvPublication.confirm(proof,client,credentials)>0);
    var request=http("PREFLIGHT");
    var failure=assertThrows(RuntimeException.class,()->api.preflight(request));
    verify(credentials).verify(any());
    var response=api.refused(failure,request);
    assertEquals(503,response.getStatusCode().value());
    assertEquals(after.equals("invalid")?"5":after,response.getHeaders().getFirst("Retry-After"));
    var candidate=fixture("CHECK_I").at("/request/body");
    when(installation.exchange(candidate.required("evidence"))).thenReturn(true);
    doReturn(MappingServiceIdentity.Profile.CSV).when(identity).verify(any(),any(),eq(MappingAuthority.CHECK),any(),eq(false));
    when(installation.csvScope(proof.scope())).thenReturn(true);
    when(installation.preventive(proof.scope())).thenReturn(proof.body());
    when(installation.compatibility(candidate,proof.body())).thenAnswer(i->{
      CsvPublication.confirm(proof,client,credentials);
      throw new AssertionError();
    });
    var check=http("CHECK_I");
    var error=assertThrows(RuntimeException.class,()->api.compatibility(check));
    var deferred=api.refused(error,check);
    verify(credentials,times(2)).verify(any());
    assertEquals(503,deferred.getStatusCode().value());
    assertEquals(response.getHeaders(),deferred.getHeaders());
  }

  @Test void longWaitDoesNotWritePermanentBlock(){
    var db=mock(org.springframework.jdbc.core.simple.JdbcClient.class,RETURNS_DEEP_STUBS);
    var update=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("verification_retry_at"))).thenReturn(update);
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    var schedules=new PeriodicScheduleRepository(db,JSON);
    schedules.failed(mock(PublishedActivation.class),proof,new PeriodicReservationRepository.Verification(3,128),
        RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",429,Duration.ofSeconds(90001),null));
    verify(update).param("delay",90001L);
    verify(update).param("block",null);
  }

  @Test void exchangeVerificationWaitsFifteenMinutesAtExhaustion(){
    var db=mock(org.springframework.jdbc.core.simple.JdbcClient.class,RETURNS_DEEP_STUBS);
    var update=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("verification_retry_at"))).thenReturn(update);
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    new PeriodicScheduleRepository(db,JSON).failed(mock(PublishedActivation.class),proof,
        new PeriodicReservationRepository.Verification(3,128),new LotRuntime.Transient(null));
    verify(update).param("delay",900L);
  }

  @Test void bothSidesOfEveryIngestionExchange(){
    int tested=0;
    for(var entry:ROUTES.properties()){
      var r=entry.getValue();
      if(!"I".equals(str(r,"from")) && !"I".equals(str(r,"to")))continue;
      var name=entry.getKey();
      var v=fixture(name);
      assertDoesNotThrow(()->pair(name,v),name);
      for(var mutation:v.required("reject")){
        var bad=v.deepCopy();
        String path=str(mutation,"path");
        int slash=path.lastIndexOf('/');
        ((ObjectNode)bad.at(path.substring(0,slash))).set(path.substring(slash+1),mutation.required("set"));
        assertThrows(RuntimeException.class,()->pair(name,bad),name+" "+path);
      }
      tested++;
    }
    assertEquals(18,tested);
  }
  static void pair(String name,JsonNode v){
    var r=ROUTES.required(name);
    var q=v.required("request");
    var s=v.required("response");
    same(q,r,"scope","method","path");
    var a=q.required("body");
    var b=s.required("body");
    var headers=s.required("headers");
    require("no-store".equals(str(headers,"Cache-Control")));
    if(name.equals("READY_FIRST_LOT")){
      require(a.isNull() && b.isNull() && s.required("status").intValue()==204);
      same(headers,q.required("headers"),"OUF-Ready-Scope","OUF-Ready-Cause");
      require(str(headers,"OUF-Ready-Epoch").matches("[1-9][0-9]*")
          && CodelistResolver.PROFILE.equals(str(headers,"OUF-Ready-Profile"))
          && CodelistIngress.readyScope("t1","src1").equals(str(headers,"OUF-Ready-Scope")));
      return;
    }
    var key=q.at("/headers/Idempotency-Key");
    request(name,a,key.isMissingNode()?List.of():List.of(key.textValue()));
    response(name,s.required("status").intValue(),b);
    require("application/json".equals(str(headers,"Content-Type")));
    var candidate=fixture("CHECK_I").at("/request/body");
    var mapping=candidate.required("mapping");
    var manifest=fixture("MANIFEST_I").at("/response/body");
    var pin=mapping.at("/include/1/codelist/rule/vocabulary");
    if(a.has("request")){
      boolean probe=a.has("pin");
      String operation=str(a,probe?"operation":"action");
      var original=fixture(a.path("request").has("target")?"RECHECK":"FIRST_LOT").at("/request/body");
      require(CodelistGateway.command(operation,original,a.path("fence").asLong(),null,probe).equals(a));
      CodelistGateway.verify(a,b);
      if(name.equals("SNAPSHOT")){
        var page=CodelistPrepublicationReader.checkpoint(original,b.required("page"),null);
        require(page.required("result").equals(fixture("FIRST_LOT").at("/response/body")));
      }
    }else switch(name){
      case "FIRST_LOT" -> CodelistPrepublicationReader.verify(a,b);
      case "RECHECK" -> {
        recheck(a);
        same(a.required("target"),mapping,"generation");
        same(a.required("target"),mapping.required("scope"),"bundleRef");
        target(a,mapping.at("/include/1/codelist"));
        completion(a,b);
      }
      case "CHECK_I" -> {
        require(h(a).equals(fixture("PREFLIGHT").at("/request/body/candidateHash").textValue()));
        same(b,a.required("evidence"),"extensions","configurationHash","configRevision","bundleHash");
      }
      case "PREFLIGHT" -> require(PeriodicPreflight.of(a).hash().equals(str(b,"preflightHash")));
      case "MANIFEST_I","PAGE_I" -> CodelistSemanticClient.assemble(pin,name.equals("MANIFEST_I")?b:manifest,
          (ordinal,digest)->name.equals("PAGE_I")?b.required("concepts"):fixture("PAGE_I").at("/response/body/concepts"));
      default -> CodelistSemanticClient.content(a,b);
    }
  }

  @Test void candidateAndBothAttestations(@org.junit.jupiter.api.io.TempDir Path directory){
    var grant=fixture("PREFLIGHT").at("/request/body");
    var candidate=fixture("CHECK_I").at("/request/body");
    var archive=MappingAuthority.candidateArchive(candidate,grant);
    var cache=mock(CodelistIndexCache.class);
    var plan=new MappingPlan(candidate.required("mapping"),archive,null,false,cache);
    MappingInstallation.checkNative(candidate.required("publication"),plan);
    var clock=Clock.fixed(Instant.parse("2026-03-02T09:00:00Z"),ZoneOffset.UTC);
    var authority=new MappingAuthority(directory,new LotJournal(directory,20000000),clock,
        str(grant.required("scope"),"tenant"),"i","u",mock(MappingDecisions.Reader.class));
    ExchangeScope.run(true,()->{
      var ack=authority.attest(candidate,grant,true);
      assertEquals(fixture("CHECK_I").at("/response/body"),ack);
      ObjectNode evidence=candidate.required("evidence").deepCopy();
      evidence.putArray("attestations").add(ack).add(fixture("CHECK_U").at("/response/body").deepCopy());
      authority.verifyPeriodicAttestations(evidence,PeriodicPreflight.of(grant));
      ((ObjectNode)evidence.at("/attestations/1")).remove("extensions");
      assertThrows(RuntimeException.class,()->authority.verifyPeriodicAttestations(evidence,PeriodicPreflight.of(grant)));
      return null;
    });
  }
  // A live catalog publishes neither turtle nor maps. The approved rule ties the index to the plan.
  @Test void liveCatalogDoesNotListIndexes(){
    ObjectNode candidate=fixture("CHECK_I").at("/request/body").deepCopy();
    for(var map:candidate.at("/mapping/valueMaps"))assertEquals("INDEX_REF",map.at("/definition/kind").textValue());
    ((ObjectNode)candidate.at("/evidence/manifest")).put("turtle","").putArray("valueMaps");
    candidate=replace(candidate,candidate.at("/evidence/model/catalog/hash"),h(candidate.at("/evidence/manifest")));
    candidate=replace(candidate,candidate.at("/evidence/model/result/binding/basisHash"),
        h(without(candidate.at("/evidence/model"),"result")));
    candidate=replace(candidate,candidate.at("/evidence/bundleHash"),h(without(candidate.required("mapping"),"bundleHash")));
    ObjectNode grant=fixture("PREFLIGHT").at("/request/body").deepCopy();
    for(String key:List.of("scope","generation","bundleHash"))grant.set(key,candidate.at("/evidence/"+key));
    grant.put("evidenceHash",h(candidate.required("evidence")));
    var plan=new MappingPlan(candidate.required("mapping"),MappingAuthority.candidateArchive(candidate,grant),null,false,
        mock(CodelistIndexCache.class));
    MappingInstallation.checkNative(candidate.required("publication"),plan);
  }
  private static ObjectNode replace(ObjectNode document,JsonNode before,String after){
    return (ObjectNode)parse(new String(canonical(document),java.nio.charset.StandardCharsets.UTF_8)
        .replace(before.textValue(),after).getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  @Test void selectorsAreIdenticalAcrossTheMixedPractice(){
    for(String name:List.of("VERIFY","VERIFY_PAGE","VERIFY_FINAL")){
      var base=fixture(name).at("/request/body");
      var mixed=fixture(name+"_MIXED").at("/request/body");
      var definition=str(ROUTES.required(name),"request");
      validate(definition,base);
      validate(definition,mixed);
      for(String k:List.of("practiceRef","batchId","analysisId","expectedRevision")){
        assertFalse(base.has(k));
        assertEquals(fixture("PIN_CSV_MIXED").at("/request/query").required(k),mixed.required(k));
        assertThrows(RuntimeException.class,()->validate(definition,without(mixed,k)));
      }
    }
  }
  @Test void waitsRespectRetryAfter(){
    for(int code:List.of(401,403,408,429,500,502,503,504,507,599,302)){
      var wait=assertThrows(LotRuntime.Transient.class,()->status(code,List.of("7200")));
      assertEquals(Duration.ofHours(2),wait.after);
    }
    for(int code:List.of(400,404,409,410,422))
      assertThrows(Refusal.class,()->status(code,List.of()));
  }

  static org.springframework.mock.web.MockHttpServletRequest http(String name){
    var q=fixture(name).required("request");
    var http=new org.springframework.mock.web.MockHttpServletRequest(str(q,"method"),str(q,"path"));
    for(var entry:q.required("headers").properties())http.addHeader(entry.getKey(),entry.getValue().textValue());
    http.setContent(q.required("body").isNull()?new byte[0]:canonical(q.required("body")));
    return http;
  }
  @Test void firstLotAndRecheckPollWithIdenticalBody()throws Exception{
    var identity=mock(CodelistIngress.Identity.class);
    var reader=mock(CodelistPrepublicationReader.class);
    var worker=mock(CodelistRecoveryWorker.class);
    var db=mock(CodelistRecoveryRepository.class);
    var first=new CodelistIngress.First(identity,reader);
    var recovery=new CodelistIngress.Recovery(identity,worker,db);
    for(String name:List.of("FIRST_LOT","RECHECK")){
      var v=fixture(name);
      var request=v.at("/request/body");
      var answer=v.at("/response/body");
      var bad=http(name);
      bad.addHeader("Idempotency-Key","wrong");
      boolean lot="FIRST_LOT".equals(name);
      assertThrows(IllegalArgumentException.class,()->{if(lot)first.post(bad);else recovery.post(bad);});
      verifyNoInteractions(reader,worker,db);
      if(lot){
        when(reader.accept(request)).thenReturn(true);
        when(reader.result(request)).thenReturn(Optional.empty()).thenReturn(Optional.of(answer));
      }else{
        when(worker.accept(request)).thenReturn(true);
        when(db.result(request)).thenReturn(Optional.empty()).thenReturn(Optional.of(answer));
      }
      var waiting=lot?first.post(http(name)):recovery.post(http(name));
      assertEquals(202,waiting.getStatusCode().value());
      assertNull(waiting.getBody());
      assertEquals("15",waiting.getHeaders().getFirst("Retry-After"));
      var complete=lot?first.post(http(name)):recovery.post(http(name));
      assertEquals(200,complete.getStatusCode().value());
      assertEquals(answer,complete.getBody());
      assertEquals("no-store",complete.getHeaders().getFirst("Cache-Control"));
      verify(identity,times(2)).verify(any(),eq(request),eq(!lot));
      clearInvocations(reader,worker,db);
    }
    when(db.capacity(anyString(),anyString(),eq("RECOVERY"))).thenReturn(true);
    assertEquals(fixture("PROBE_RECHECK").at("/response/body"),recovery.probe(http("PROBE_RECHECK")).getBody());
    verify(worker,never()).accept(any());
    verify(db,never()).enqueue(anyString(),anyString(),anyString(),any());
  }
  @Test void readyChecksCapacityAndEchoesCause()throws Exception{
    var identity=mock(CodelistIngress.Identity.class);
    var reader=mock(CodelistPrepublicationReader.class);
    var first=new CodelistIngress.First(identity,reader);
    when(identity.readySource(any(),anyString())).thenReturn("src1");
    when(reader.capacity(any(),eq("src1"))).thenReturn(false,true);
    when(reader.epoch()).thenReturn(1L,2L);
    var head=http("READY_FIRST_LOT");
    assertEquals(429,first.ready(head).getStatusCode().value());
    var ready=first.ready(head);
    assertEquals(204,ready.getStatusCode().value());
    for(var entry:fixture("READY_FIRST_LOT").at("/response/headers").properties())
      assertEquals(entry.getValue().textValue(),ready.getHeaders().getFirst(entry.getKey()));
    var pressure=http("READY_FIRST_LOT");
    pressure.removeHeader("OUF-Ready-Cause");
    pressure.addHeader("OUF-Ready-Cause","SOURCE_RATE_LIMITED");
    var second=first.ready(pressure);
    assertEquals("2",second.getHeaders().getFirst("OUF-Ready-Epoch"));
    assertEquals("SOURCE_RATE_LIMITED",second.getHeaders().getFirst("OUF-Ready-Cause"));
    verify(reader,never()).accept(any());
  }
  @Test void uuidMandateUsesTheSameOperationAcrossRestart(){
    var current=fresh();
    var old=current.deepCopy().put("operationId",UUID.randomUUID().toString());
    assertEquals(current,CodelistExchange.upgrade(old));
    var claim=new CodelistRecoveryRepository.Claim(str(old,"tenant"),str(old,"sourceId"),
        h(arr().add(old.required("lotRef")).add(old.required("generation"))),7,old,null,null,false,2);
    var store=mock(CodelistRecoveryRepository.class);
    var peer=mock(CodelistPrepublicationReader.Source.class);
    when(store.operation(claim)).thenReturn("MANDATE");
    when(peer.probeMandate(current,7)).thenReturn(CodelistRecoveryRuntimeTest.mandateProbe(current,7,"CURRENT"));
    when(peer.authorized(current)).thenReturn(true);
    var page=fixture("SNAPSHOT").at("/response/body/page");
    when(peer.authorizedSnapshot(current,null,7)).thenReturn(page);
    new CodelistPrepublicationReader(store,peer).read(claim);
    verify(store).page(eq(claim),eq(page),any(),eq(true));
    verify(store,never()).pause(any(),any());
    verify(peer).authorizedSnapshot(current,null,7);
    assertThrows(RuntimeException.class,()->CodelistExchange.validate("firstLot",old));
  }
  @Test void exhaustedSnapshotProbesOnlyBoundCursor(){
    var mandate=fresh();
    var db=mock(CodelistRecoveryRepository.class);
    var source=mock(CodelistPrepublicationReader.Source.class);
    var reader=new CodelistPrepublicationReader(db,source);
    var claim=new CodelistRecoveryRepository.Claim("t1","src1",str(mandate,"operationId"),129,mandate,
        obj().put("next","c1"),null,true,129);
    when(db.operation(claim)).thenReturn("SNAPSHOT");
    when(source.probeMandate(mandate,129)).thenReturn(CodelistRecoveryRuntimeTest.mandateProbe(mandate,129,"CURRENT"));
    when(source.probe("SNAPSHOT",mandate,"c1",129)).thenReturn("proof");
    reader.read(claim);
    verify(db).resume(claim,"proof");
    verify(source,never()).authorized(any());
    verify(source,never()).authorizedSnapshot(any(),any(),anyLong());
  }
  @Test void opaqueCursorStillRequiresContinuityAndARealSuccessor(){
    var request=fresh();
    ObjectNode page=fixture("SNAPSHOT").at("/response/body/page").deepCopy();
    var complete=CodelistPrepublicationReader.checkpoint(request,page,null);
    page.put("hasMore",true).put("snapshotComplete",false);
    for(String invalid:List.of("","a".repeat(4097))){
      page.put("next",invalid);
      assertThrows(IllegalArgumentException.class,()->CodelistPrepublicationReader.checkpoint(request,page,null));
    }
    page.put("next","pagina:2");
    var first=CodelistPrepublicationReader.checkpoint(request,page,null);
    for(var prior:List.of(first,complete))
      assertThrows(IllegalArgumentException.class,()->CodelistPrepublicationReader.checkpoint(request,page,prior));
    page.put("snapshotComplete",true);
    assertThrows(IllegalArgumentException.class,()->CodelistPrepublicationReader.checkpoint(request,page,null));
  }
  @Test void snapshotDriftBlocksEvenOnLastPage(){
    var mandate=fresh();
    ObjectNode page=fixture("SNAPSHOT").at("/response/body/page").deepCopy();
    var first=CodelistPrepublicationReader.checkpoint(mandate,
        page.deepCopy().put("next","c1").put("hasMore",true).put("snapshotComplete",false),null);
    page.put("inputHash",h(arr()));
    assertThrows(IllegalArgumentException.class,()->CodelistPrepublicationReader.checkpoint(mandate,page,first));
  }

  @Test void disabledMasterLeavesNoHandlersOrWorkers(){
    new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withPropertyValues("ouf.ingestion.iam.enabled=true","ouf.ingestion.codelist-first-lot-enabled=true",
            "ouf.ingestion.codelist-recovery-enabled=true","ouf.ingestion.codelist-semantic-enabled=true")
        .withUserConfiguration(CodelistIngress.Identity.class,CodelistIngress.First.class,CodelistIngress.Recovery.class,
            CodelistPrepublicationReader.class,CodelistRecoveryWorker.class,CodelistSemanticClient.class,CodelistGateway.class)
        .run(context->{
          assertNull(context.getStartupFailure());
          for(var type:List.of(CodelistIngress.Identity.class,CodelistIngress.First.class,CodelistIngress.Recovery.class,
              CodelistPrepublicationReader.class,CodelistRecoveryWorker.class,CodelistSemanticClient.class,CodelistGateway.class))
            assertTrue(context.getBeansOfType(type).isEmpty());
        });
  }
  @Test void preflightControllerReturnsExactAck()throws Exception{
    var installation=mock(MappingInstallation.class);
    var identity=mock(MappingServiceIdentity.class);
    var api=new MappingApi(installation,identity);
    var proof=PeriodicPreflight.of(fixture("PREFLIGHT").at("/request/body"));
    when(installation.exchange(proof.body())).thenReturn(true);
    when(installation.csvEnabled()).thenReturn(true);
    when(identity.verifyPreflight(any(),eq(proof))).thenReturn(MappingServiceIdentity.Profile.CSV);
    when(installation.receiveCsv(eq(proof),any())).thenReturn(true);
    var response=api.preflight(http("PREFLIGHT"));
    assertEquals(200,response.getStatusCode().value());
    assertEquals("no-store",response.getHeaders().getFirst("Cache-Control"));
    assertEquals(fixture("PREFLIGHT").at("/response/body"),response.getBody());
  }
  @Test void inverseCapabilitiesProduceTheOwnersCommands(){
    for(String name:List.of("MANDATE","SNAPSHOT","READ","READ_CLOSED","PROBE_READ","PROBE_MANDATE","PROBE_SNAPSHOT")){
      var v=fixture(name);
      var command=v.at("/request/body");
      var request=command.required("request");
      var env=new org.springframework.mock.env.MockEnvironment()
          .withProperty("ouf.ingestion.activation.tenant-id",str(request,"tenant"));
      var client=spy(new CodelistGateway(env));
      String route=name.equals("READ_CLOSED")?"READ":name;
      doReturn(v.at("/response/body")).when(client).post(eq(route),eq(command));
      switch(route){
        case "MANDATE" -> assertTrue(client.authorized(request));
        case "PROBE_MANDATE" -> assertEquals(v.at("/response/body"),client.probeMandate(request,1));
        case "SNAPSHOT" -> assertEquals(v.at("/response/body/page"),client.authorizedSnapshot(request,null,1));
        case "READ" -> assertEquals(v.at("/response/body"),client.read(request,1));
        default -> assertEquals(h(v.at("/response/body")),client.probe(str(command,"operation"),request,null,1));
      }
      verify(client).post(route,command);
    }
  }
}
