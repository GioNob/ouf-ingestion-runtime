package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.*;

class ServiceWaitTest {
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={500,501,502,504})
  void committedGrantIsRecoveredWithIdenticalBytesAndKey(int status,
      @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.setup();
    csv.grantStatus=status;
    csv.worker(0).poll();
    var original=csv.committed;
    assertNotNull(original);
    assertTrue(csv.admission().path("reconciling").asBoolean());
    csv.worker(179).poll();
    assertEquals(1,csv.posts);
    csv.worker(240).poll();
    // The owner fixture verifies the header against H(body) and compares the bytes on replay.
    assertEquals(2,csv.posts);
    assertSame(original,csv.committed);
    assertTrue(csv.admission().has("done"));
  }

  @Test void onlyAnOmittedPublicationWaits(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var token=java.nio.file.Files.writeString(dir.resolve("token"),"synthetic");
    var envelope=PublishedActivationTest.envelope("test-source",false,1);
    @SuppressWarnings("unchecked")
    java.net.http.HttpResponse<byte[]> response=mock(java.net.http.HttpResponse.class);
    when(response.headers()).thenReturn(GatewayPacing.NO_HEADERS);
    var client=new PublicationGatewayClient(PublishedActivationTest.JSON,"https://gateway.invalid",token.toString(),
        "tenant-a",(request,handler)->java.util.concurrent.CompletableFuture.completedFuture(response));
    var active=client.decode(envelope);
    var claim=new RunStateRepository.ScheduleClaim(java.util.UUID.randomUUID(),"tenant-a","test-source",60,"worker",
        active.publicationId(),active.execution().checksum(),OffsetDateTime.now(),1);
    for(int status:List.of(403,404)){
      when(response.statusCode()).thenReturn(status);
      var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->client.loadAndVerify(claim));
      assertEquals(status==403,RunCoordinator.classify(failure).errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    }
    when(response.statusCode()).thenReturn(200);
    for(String field:List.of("sourceStatus","publicationId")){
      var changed=new java.util.LinkedHashMap<String,Object>(envelope);
      changed.put(field,field.equals("sourceStatus")?"DISABLED":java.util.UUID.randomUUID().toString());
      when(response.body()).thenReturn(PublishedActivationTest.JSON.writeValueAsBytes(changed));
      assertEquals("ING_ACTIVE_PUBLICATION_CHANGED",assertThrows(IllegalArgumentException.class,
          ()->client.loadAndVerify(claim)).getMessage());
    }
  }

  @Test void ownerRefusalsAndDeadlines(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var token=java.nio.file.Files.writeString(dir.resolve("token"),"synthetic");
    var client=new ExecutionGatewayClient(LotJson.JSON,null,"https://gateway.invalid",token.toString());
    var http=mock(java.net.http.HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(client,"sourceHttp",http);
    @SuppressWarnings("unchecked")
    java.net.http.HttpResponse<byte[]> response=mock(java.net.http.HttpResponse.class);
    doReturn(java.util.concurrent.CompletableFuture.completedFuture(response)).when(http).sendAsync(any(),any());
    when(response.headers()).thenReturn(GatewayPacing.NO_HEADERS);
    org.junit.jupiter.api.function.Executable fetch=()->client.fetchPage("gateway://sources/fixture",
        java.util.Map.of(),"corr",Duration.ofSeconds(5));
    for(boolean exchange:List.of(false,true)){
      for(String code:List.of("SOURCE_ADMISSION_DENIED","SOURCE_BINDING_NOT_ALLOWED")){
        when(response.statusCode()).thenReturn(403);
        when(response.body()).thenReturn(LotJson.canonical(LotJson.obj().put("code",code)));
        var refusal=ExchangeScope.run(exchange,()->assertThrows(RuntimePorts.SourceFailure.class,fetch));
        assertEquals(AdapterSpi.ErrorClass.AUTH_ROUTE,refusal.errorClass());
        assertTrue(LotFailure.of(refusal).periodic(refusal).definitive());
        when(response.statusCode()).thenReturn(503);
        assertFalse(LotFailure.of(ExchangeScope.run(exchange,()->assertThrows(RuntimeException.class,fetch))).definitive());
      }
    }
    when(response.statusCode()).thenReturn(429);
    when(response.body()).thenReturn(LotJson.canonical(LotJson.obj().put("code","SOURCE_RATE_LIMITED")
        .put("retryAfter","100000000000000000000")));
    assertTrue(assertThrows(RuntimePorts.SourceFailure.class,fetch).retryAfter().isEmpty());
    String future=java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now(ZoneOffset.UTC).plusHours(2));
    when(response.headers()).thenReturn(java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",List.of(future)),(k,v)->true));
    assertEquals(119,assertThrows(RuntimePorts.SourceFailure.class,fetch).retryAfter().orElseThrow().toMinutes());
  }

  @Test void onlyServiceBlocksCanReopen(){
    for(String closed:List.of("ING_PERIODIC_PUBLICATION_DISABLED","ING_ACTIVE_PUBLICATION_CHANGED",
        "ING_ACTIVATION_GATEWAY_404","ING_CSV_OWNER_DENIED","ING_ACTIVATION_GATEWAY_403_REVOKED"))
      assertFalse(closed.matches(PeriodicReservationRepository.RETRYABLE_BLOCK));
    for(var reason:LotFailure.Reason.values())if(reason.definitive){
      var job=LotJson.obj();
      LotRetry.close(job,reason,1);
      assertFalse(LotRetry.reopen(job,100000));
      assertEquals(LotRetry.State.CLOSED,LotRetry.state(job,100000));
    }
  }

  @Test void ambiguousAttestationRequiresANewRead(){
    var fixture=new OnboardingReadinessTest();
    fixture.frozen();
    var gateway=fixture.gateway;
    when(gateway.compatibility("source",fixture.version,fixture.hash))
        .thenReturn(java.util.Map.of("status","ABSENT"))
        .thenThrow(RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",503,null,null))
        .thenReturn(java.util.Map.of("compatible",true,"attestation",fixture.attestation()));
    when(fixture.objects.read(anyString(),anyLong(),anyString())).thenReturn(
        "\ufeffid;name\r\n1;Town Hall\r\n2;Library\r\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    when(gateway.attestCompatibility("source",fixture.version,fixture.hash,2))
        .thenThrow(RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",504,null,null));
    try{
      for(int status:List.of(504,503))
        assertEquals(status,assertThrows(RuntimePorts.GatewayFailure.class,
            ()->fixture.service.attempt("source",fixture.version,fixture.hash,()->{})).httpStatus());
      assertEquals(true,fixture.service.attempt("source",fixture.version,fixture.hash,()->{}).get("reconciled"));
      verify(gateway,times(3)).compatibility("source",fixture.version,fixture.hash);
      verify(gateway).attestCompatibility("source",fixture.version,fixture.hash,2);
    }finally{fixture.close();}
  }

  @Test void serviceResponses() {
    for(int status=400;status<600;status++){
      boolean wait=status>=500 || List.of(401,403,408,425,429).contains(status);
      var failure=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,null,null);
      assertEquals(wait,failure.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE,"HTTP "+status);
      assertEquals(wait,("ING_ACTIVATION_GATEWAY_"+status).matches(PeriodicReservationRepository.RETRYABLE_BLOCK));
      assertEquals(wait,CodelistExchange.failure(status,List.of("broken"),"test") instanceof LotRuntime.Transient);
    }
  }

  @Test void managedObjectResumesWithTheSameReference(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var token=java.nio.file.Files.writeString(dir.resolve("token"),"synthetic");
    var client=new ExecutionGatewayClient(LotJson.JSON,null,"https://gateway.invalid",token.toString());
    var http=mock(java.net.http.HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(client,"http",http);
    @SuppressWarnings("unchecked")
    java.net.http.HttpResponse<byte[]> response=mock(java.net.http.HttpResponse.class);
    when(response.headers()).thenReturn(java.net.http.HttpHeaders.of(
        java.util.Map.of("Retry-After",List.of("broken")),(k,v)->true));
    var data=new byte[]{42};
    when(response.body()).thenReturn(data);
    var completed=java.util.concurrent.CompletableFuture.completedFuture(response);
    doReturn(completed).when(http).sendAsync(any(),any());
    var ref="object://staging/file";
    var hash=ExecutionGatewayClient.hash(data);
    for(int status:List.of(401,403,408,425,429,500,501,599)){
      when(response.statusCode()).thenReturn(status);
      var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->client.read(ref,1,hash));
      assertEquals(status,failure.httpStatus());
      assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,failure.errorClass());
      assertFalse(LotFailure.of(failure).definitive());
    }
    when(response.statusCode()).thenReturn(404);
    assertEquals(AdapterSpi.ErrorClass.CONFIGURATION,
        assertThrows(RuntimePorts.GatewayFailure.class,()->client.read(ref,1,hash)).errorClass());
    when(response.statusCode()).thenReturn(200);
    assertArrayEquals(data,client.read(ref,1,hash));
    assertThrows(IllegalArgumentException.class,()->client.read(ref,1,"sha256:"+"0".repeat(64)));
  }

  @Test void tokenRotation(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var file=dir.resolve("token");
    var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->WorkloadTokenFile.read(file,ms->{}));
    assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,failure.errorClass());
    java.nio.file.Files.writeString(file,"rotated");
    assertEquals("rotated",WorkloadTokenFile.read(file,ms->fail()));
  }

  @Test void invalidDelayFallsBackAndValidDelayWins(){
    var now=Instant.parse("2026-12-27T00:00:00Z");
    for(String invalid:List.of("bad","-1","9".repeat(80),"Sun, 27 Dec 2026 99:00:00 GMT")){
      var after=RetryPolicy.retryAfter(List.of(invalid),now);
      assertNull(after);
      long delay=RetryPolicy.delay(1,0,after);
      assertTrue(delay>=5 && delay<=6);
    }
    var headers=java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",List.of("90001")),(k,v)->true);
    assertEquals(Duration.ofSeconds(90001),new GatewayPacing(k->null).retryDelay(null,headers));
    assertEquals(1200,RetryPolicy.delay(130,0,RetryPolicy.retryAfter(List.of("1200"),now)));
  }

  @Test void discoveryRecoversWithoutBearerOrRestart(){
    var clock=mock(Clock.class);
    var attempts=new AtomicInteger();
    var jwt=mock(Jwt.class);
    var decoder=new IamDiscovery(clock,Runnable::run,()->{
      if(attempts.incrementAndGet()<=130)throw new IllegalStateException();
      return token->jwt;
    });
    var health=new IngestionReadinessHealthIndicator(mock(javax.sql.DataSource.class));
    health.bindDecoder(decoder);
    assertEquals("INGESTION_IAM_UNAVAILABLE",health.health().getDetails().get("reason"));
    assertFalse(decoder.ready());
    assertThrows(JwtException.class,()->decoder.decode("token"));
    assertEquals(0,attempts.get());
    for(int i=1;i<=130;i++){
      when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(i*901L));
      decoder.probe();
      decoder.probe();
      assertEquals(i,attempts.get());
      assertFalse(decoder.ready());
    }
    when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(131*901L));
    decoder.probe();
    assertTrue(decoder.ready());
    assertSame(jwt,decoder.decode("token"));
    decoder.probe();
    assertEquals(131,attempts.get());
  }
}
