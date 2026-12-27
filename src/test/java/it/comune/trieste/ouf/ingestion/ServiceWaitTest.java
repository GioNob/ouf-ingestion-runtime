package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.*;

class ServiceWaitTest {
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
      when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(i*900L));
      decoder.probe();
      decoder.probe();
      assertEquals(i,attempts.get());
      assertFalse(decoder.ready());
    }
    when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(131*900L));
    decoder.probe();
    assertTrue(decoder.ready());
    assertSame(jwt,decoder.decode("token"));
    decoder.probe();
    assertEquals(131,attempts.get());
  }
}
