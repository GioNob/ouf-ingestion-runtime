package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.JSON;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.net.http.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Same authenticated CHECK and wire expectations as sprint-05/task-109-ingestion-csv-v2. */
class PeriodicCheckRetryAfterTest {
  @ParameterizedTest @ValueSource(strings={"unreadable","503","500","database"})
  void historicalApiOmitsRetryAfter(String fault,@TempDir Path dir)throws Exception{
    var peers=new PeriodicPeers(dir);
    var token=dir.resolve("semantic");
    if(!fault.equals("unreadable"))Files.writeString(token,"synthetic");
    var client=new PublicationGatewayClient(JSON,peers.endpoint,token.toString(),peers.tenant,(request,handler)->{
      assertEquals(ReferenceBatch.PATH,request.uri().getPath());
      HttpResponse<byte[]> reply=mock(HttpResponse.class);
      when(reply.statusCode()).thenReturn(Integer.parseInt(fault));
      when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Retry-After",List.of("180")),(k,v)->true));
      return CompletableFuture.completedFuture(reply);
    });
    var repository=mock(PeriodicReservationRepository.class);
    when(repository.read(peers.scope,false)).thenReturn(peers.proof);
    var installation=new MappingInstallation(client,mock(ExecutionGatewayClient.class),dir.toString(),2000000,
        dir.toString(),dir.toString(),peers.ingestionFingerprint,"",peers.tenant,"reader-i","reader-u",
        "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    installation.configurePeriodic(peers.profile,repository,peers.identity,mock(PeriodicRunRepository.class),"fetch",true,true,true);
    var api=new PeriodicIngress(peers,installation);
    if(fault.equals("database")){
      when(repository.receive(peers.proof)).thenThrow(new org.springframework.dao.TransientDataAccessResourceException(
          "db",new java.sql.SQLException("fixture","53300")));
      var result=api.exchangeFor(peers.source,"lot-preflights",peers.proof.body(),peers.proof.hash(),
          peers.identity.onboarding,MappingAuthority.PREFLIGHT,null,503,Map.of("source_id",peers.source));
      verify(repository).receive(peers.proof);
      assertNull(result.getResponse().getHeader("Retry-After"));
      return;
    }
    var result=api.exchangeFor(peers.source,"mapping-compatibility",peers.candidate,
        null,peers.identity.onboarding,MappingAuthority.CHECK,null,fault.equals("500")?403:503,Map.of("source_id",peers.source));
    var failure=assertInstanceOf(RuntimePorts.GatewayFailure.class,result.getResolvedException());
    assertEquals(fault.equals("unreadable")?"ING_WORKLOAD_TOKEN_UNREADABLE":"ING_ACTIVATION_GATEWAY_"+fault,failure.safeCode());
    assertNull(result.getResponse().getHeader("Retry-After"));
  }
}
