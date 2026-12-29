package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.client.RestClientResponseException;

class AutomaticRetryTest {
  @Test void missingRowRouteRetriesTheSameHandoffButANegativeReadStillStops(){
    var db=mock(DurablePipelineRepository.class);
    var handoff=new DurablePipelineRepository.ClaimedHandoff(UUID.randomUUID(),Map.of(),"row-key",1);
    when(db.claim(anyString(),any(),eq(true))).thenReturn(Optional.of(handoff));
    var wait=Duration.ofMinutes(5);
    for(int status:List.of(404,405)){
      var missing=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,wait,null);
      var dispatcher=new OutboxDispatcher(db,(id,payload,key)->{
        assertEquals(handoff.handoffId(),id);
        assertEquals(handoff.idempotencyKey(),key);
        throw missing;
      },mock(IngestionMetrics.class),true);
      assertTrue(dispatcher.dispatchOne("worker"));
      verify(db).retry(eq(handoff.handoffId()),anyString(),eq(missing.safeCode()),eq(wait),eq(false));
    }
    verify(db,never()).acknowledge(any(),anyString(),anyString());
    var negative=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",404,null,null);
    assertEquals(AdapterSpi.ErrorClass.CONFIGURATION,RunCoordinator.classify(negative).errorClass());
    var withdrawn=RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",404,wait,null);
    assertEquals(AdapterSpi.ErrorClass.CONFIGURATION,RunCoordinator.classify(withdrawn).errorClass());
  }

  @Test void noPermanentStopWithoutEvidence(){
    for(var failure:List.of(new IllegalStateException("ING_ACK_NOT_DURABLE"),
        new RuntimeException(),new SecurityException("STALE_POLICY_BUNDLE"),
        new RuntimePorts.GatewayFailure("ING_EXECUTION_TLS_FAILED",AdapterSpi.ErrorClass.CONFIGURATION),
        new RuntimePorts.GatewayFailure("ING_GATEWAY_403",AdapterSpi.ErrorClass.AUTH_ROUTE),
        new org.springframework.dao.DataAccessResourceFailureException("db"))){
      assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,RunCoordinator.classify(failure).errorClass());
    }
  }

  @Test void explicitRefusalWinsOverAWait(){
    for(var refusal:List.of(new IllegalArgumentException("ING_ACTIVE_PUBLICATION_CHANGED"),
        RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",422,Duration.ofMinutes(5),null),
        new RuntimePorts.SourceFailure(403,RuntimePorts.SourceCode.SOURCE_ADMISSION_DENIED,null,null,null,null,
            AdapterSpi.ErrorClass.AUTH_ROUTE,null),
        new IllegalStateException("ING_LAKE_RECONCILE_REQUIRED"))){
      assertNotEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,RunCoordinator.classify(refusal).errorClass());
    }
  }

  @Test void rejectedIamSubmissionWaitsBeforeResubmission(){
    var count=new AtomicInteger();
    var decoder=new IamDiscovery(Clock.fixed(Instant.EPOCH,ZoneOffset.UTC),task->{
      count.incrementAndGet();
      throw new java.util.concurrent.RejectedExecutionException();
    },()->null);
    decoder.probe();
    decoder.probe();
    assertEquals(1,count.get());
  }

  @Test void iamKeepsTheWholeRequestedDelay(){
    var clock=mock(Clock.class);
    when(clock.instant()).thenReturn(Instant.EPOCH);
    var count=new AtomicInteger();
    var headers=new HttpHeaders();
    headers.set("Retry-After","7200");
    var decoder=new IamDiscovery(clock,Runnable::run,()->{
      if(count.incrementAndGet()==1)throw new RestClientResponseException("busy",429,"busy",headers,null,null);
      return token->null;
    });
    decoder.probe();
    when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(7199));
    decoder.probe();
    assertEquals(1,count.get());
    when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(7200));
    decoder.probe();
    assertTrue(decoder.ready());
  }

  @Test void independentDispatchSurvivesFailedDiscovery(){
    var gateway=mock(PublicationGatewayClient.class);
    when(gateway.discover("")).thenThrow(new RuntimeException());
    var coordinator=mock(RunCoordinator.class);
    var slots=mock(PeriodicSlotDispatcher.class);
    var loop=new ActivationLoop(gateway,mock(ActivationRepository.class),coordinator);
    loop.configureSlots(slots);
    loop.tick();
    verify(coordinator).dispatchOne(anyString());
    verify(slots).dispatch(anyString());
  }

  @Test void malformedCalendarDateAndDuplicateHeadersAreIgnored(){
    var now=Instant.parse("2026-01-01T00:00:00Z");
    for(var values:List.of(List.of("31 Feb 2027 12:00:00 GMT"),List.of("2","3"),List.of("9".repeat(100))))
      assertNull(RetryPolicy.retryAfter(values,now));
  }

  @Test void replayKeepsTheOriginalKeyAndLongWait(){
    var repository=mock(ReplayRepository.class);
    var replay=UUID.randomUUID();
    var claim=new ReplayRepository.Claim(replay,UUID.randomUUID(),"REPRODUCE",UUID.randomUUID(),
        "original","target","raw",UUID.randomUUID(),"corr",129,"worker");
    when(repository.claim(anyString(),any())).thenReturn(Optional.of(claim));
    var worker=new ReplayWorker(repository,(id,q,bundle,c)->{
      assertEquals(replay,id);
      throw new LotRuntime.Transient(Duration.ofHours(30));
    },mock(IngestionMetrics.class));
    worker.executeOne("worker");
    verify(repository).failed(eq(claim),anyString(),eq(Duration.ofHours(30)));
  }

  @Test void optionalQueuesHaveAutomaticPollers(){
    for(var type:List.of(OnboardingReviewDispatcher.class,ReplayWorker.class))
      assertTrue(Arrays.stream(type.getDeclaredMethods()).anyMatch(m->
          m.isAnnotationPresent(org.springframework.scheduling.annotation.Scheduled.class)),type.getSimpleName());
  }

  @Test void unreadableProbeCannotCloseTheEntireMandate(){
    var body=CodelistGateway.command("SNAPSHOT",LotJson.obj().put("generation","v1"),1,"c1",true);
    assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(body,LotJson.obj()));
  }

  @Test void serviceRefusalDropsOnlyAFreshIntentAndKeepsTheOriginalFailure(){
    for(var failure:List.of(new IllegalStateException("ING_EXECUTION_GATEWAY_404"),
        new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_401",AdapterSpi.ErrorClass.AUTH_ROUTE),
        new RuntimePorts.GatewayFailure("ING_EXECUTION_GATEWAY_403",AdapterSpi.ErrorClass.AUTH_ROUTE))){
      var durable=mock(DurablePipelineRepository.class);
      var claim=mock(RunExecutionRepository.Claim.class);
      var command=new CanonicalRecordPipeline.Command(UUID.randomUUID(),"part",7,1,"adapter",mock(ExecutionBundle.class),
          new AdapterSpi.SourceRecord("id",7,Map.of(),Map.of()),"corr",Map.of(),Map.of(),claim);
      when(durable.beginLakeWrite(eq(command),eq("rejected-raw"),anyString())).thenAnswer(call->
          new DurablePipelineRepository.LakeIntent(true,call.getArgument(2),null,false)).thenAnswer(call->
          new DurablePipelineRepository.LakeIntent(false,call.getArgument(2),null,false));
      var pipeline=new CanonicalRecordPipeline(LotJson.JSON,null,durable,null,(zone,r,o,bytes,hash,key)->{throw failure;});
      for(int attempt=0;attempt<2;attempt++){
        var result=assertThrows(RuntimeException.class,()->pipeline.reject(command,"ING_INVALID_ROW"));
        assertSame(failure,result);
        assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,RunCoordinator.classify(result).errorClass());
      }
      verify(durable).finishLakeWrite(eq(command),eq("rejected-raw"),anyString(),isNull());
      verify(durable).recordLakeFailure(claim,7,"rejected-raw",failure.getMessage(),false,false);
    }
  }

  @Test void unknownLakeResultReconcilesFromThePinnedIntent(){
    var durable=mock(DurablePipelineRepository.class);
    var lake=mock(RuntimePorts.DataLakePort.class);
    var pipeline=new CanonicalRecordPipeline(LotJson.JSON,null,durable,null,lake);
    var claim=mock(RunExecutionRepository.Claim.class);
    UUID run=UUID.randomUUID();
    var command=new CanonicalRecordPipeline.Command(run,"part",7,1,"adapter",mock(ExecutionBundle.class),
        new AdapterSpi.SourceRecord("id",7,Map.of(),Map.of()),"corr",Map.of(),Map.of(),claim);
    when(durable.beginLakeWrite(eq(command),eq("rejected-raw"),anyString())).thenAnswer(call->
        new DurablePipelineRepository.LakeIntent(true,call.getArgument(2),null,false));
    when(lake.persist(any(),eq(run),eq("id"),any(),anyString(),eq(run+":part:7:rejected-raw")))
        .thenThrow(new IllegalStateException());
    var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->pipeline.reject(command,"ING_INVALID_ROW"));
    assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,RunCoordinator.classify(failure).errorClass());
    verify(durable).recordLakeFailure(claim,7,"rejected-raw","ING_LAKE_OUTCOME_UNKNOWN",false,false);
  }

  @Test void longWaitSurvivesLegacyReopening(){
    var job=LotJson.obj().put("stop","EXHAUSTED").put("reason","NETWORK")
        .put("attempts",128).put("due",10000L);
    assertTrue(LotRetry.reopen(job,1000L));
    assertEquals(LotRetry.State.WAITING,LotRetry.state(job,9999));
    assertEquals(LotRetry.State.READY,LotRetry.state(job,10000));
  }

  @Test void oneFailedWithdrawalCannotBlockAnotherOrTheExpirySweep(){
    var cursors=mock(VerticalCursorRepository.class);
    var broken=UUID.randomUUID();
    var next=UUID.randomUUID();
    when(cursors.withdrawnCopies()).thenReturn(List.of(broken,next));
    doThrow(new IllegalStateException()).when(cursors).withdrawCopies(broken);
    new VerticalCopyCleaner(cursors).clean();
    verify(cursors).withdrawCopies(next);
    verify(cursors).expireCopies();
  }

  @Test void damagedStoredRequestIsDeferredWithItsOwnFence()throws Exception{
    var db=mock(org.springframework.jdbc.core.JdbcTemplate.class);
    var row=mock(java.sql.ResultSet.class);
    when(row.getString(1)).thenReturn("tenant");
    when(row.getString(2)).thenReturn("source");
    when(row.getString(3)).thenReturn("key");
    when(row.getLong(4)).thenReturn(17L);
    when(row.getBytes(5)).thenReturn(new byte[]{'{'});
    when(db.query(anyString(),org.mockito.ArgumentMatchers.<org.springframework.jdbc.core.RowMapper<Object>>any(),
        eq("RECOVERY"))).thenAnswer(call->{
          org.springframework.jdbc.core.RowMapper<?> mapper=call.getArgument(1);
          return List.of(mapper.mapRow(row,0));
        });
    when(db.update(anyString(),any(Object[].class))).thenReturn(1);
    var store=new CodelistRecoveryRepository(db,null,2);
    assertTrue(store.claim("RECOVERY").isEmpty());
    verify(db).update(contains("incident_open=true"),eq("tenant"),eq("source"),eq("key"),eq(17L));
  }

  @Test void databaseLossDoesNotEscapeScheduledCodelistPasses(){
    var queue=mock(CodelistRecoveryRepository.class);
    when(queue.claim(anyString())).thenThrow(new org.springframework.dao.DataAccessResourceFailureException("db"))
        .thenReturn(Optional.empty());
    var worker=new CodelistRecoveryWorker(queue,null,Optional.empty());
    assertDoesNotThrow(worker::tick);
    assertDoesNotThrow(worker::tick);
    verify(queue,times(2)).claim("RECOVERY");
  }

  @Test void aProbeWithAStaleCursorOrFenceOnlyDefers(){
    var sample=CodelistExchangeTest.fixture("PROBE_SNAPSHOT");
    var original=sample.at("/request/body/request");
    var request=CodelistGateway.command("SNAPSHOT",original,7,"saved",true);
    var response=sample.at("/response/body").<com.fasterxml.jackson.databind.node.ObjectNode>deepCopy();
    response.put("fence",7);
    assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(request,response));
    response.withObject("/pin").put("cursor","saved");
    assertSame(response,CodelistGateway.verify(request,response));
    response.put("fence",6);
    assertThrows(LotRuntime.Transient.class,()->CodelistGateway.verify(request,response));
  }
}
