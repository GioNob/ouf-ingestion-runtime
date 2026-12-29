package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

/** What stays the same with the codelist exchange disabled. */
class DisabledExchangeTest {
  private final JdbcClient db=mock(JdbcClient.class,RETURNS_DEEP_STUBS);
  private final PeriodicPreflight proof=PeriodicPreflight.of(CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body"));
  private final RunStateRepository.ScheduleClaim claim=new RunStateRepository.ScheduleClaim(
      UUID.randomUUID(),str(proof.scope(),"tenant"),str(proof.scope(),"sourceId"),60,"worker",
      UUID.randomUUID(),proof.checksum(),OffsetDateTime.now(),1);
  private final PeriodicSlotRepository.Attempt attempt=new PeriodicSlotRepository.Attempt(
      claim,null,1,null,Instant.now(),null,proof.hash(),128);

  @Test void samePrecisionAtIngressAndAtRestart(){
    var body=proof.body().<com.fasterxml.jackson.databind.node.ObjectNode>deepCopy();
    String nanos="2026-03-02T10:00:00.123456789Z";
    body.put("expiresAt",nanos).put("attestationExpiresAt",nanos);
    assertThrows(IllegalArgumentException.class,()->PeriodicPreflight.parseWire(canonical(body)));
    assertEquals(body,PeriodicPreflight.parseWire(canonical(body),true).body());
  }

  @Test void spentJournalWithoutProbesKeepsQuarterHour(){
    var job=obj().put("codelistV1",true).put("attempts",128).put("start",1);
    LotRetry.claim(job,"worker",2,90,false);
    // The local deadline survives a crash even without an external PROBE route.
    var restarted=parse(canonical(job)).<com.fasterxml.jackson.databind.node.ObjectNode>deepCopy();
    assertEquals(LotRetry.State.RUNNING,LotRetry.state(restarted,91));
    assertEquals(LotRetry.State.WAITING,LotRetry.state(restarted,92));
    assertEquals(902,LotRetry.wake(restarted,92));
    assertEquals(LotRetry.State.READY,LotRetry.state(restarted,902));
    LotRetry.pause(job,LotFailure.of(null),3);
    assertEquals(903,job.path("due").asLong());
  }

  /** The periodic clocks no longer depend on the exchange: a probe every 15 minutes, without a block, also when it is off. */
  @Test void slotWaitsWithoutABlockAndKeepsTheRequestedPause(){
    var slots=new PeriodicSlotRepository(db,null,JSON);
    var update=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("periodic_retry_at"))).thenReturn(update);
    slots.failed(attempt,RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",507,null,null));
    verify(update).param("retry",true);
    verify(update).param("delay",900L);
    slots.failed(attempt,new LotRuntime.Transient(Duration.ofHours(30)));
    verify(update).param("delay",108000L);
    slots.failed(attempt,new IllegalArgumentException("ING_CONTENT_DRIFT"));
    verify(update).param("retry",false);
    verify(update).param("delay",0L);
    verify(update).param("code","ING_CONTENT_DRIFT");
  }
}
