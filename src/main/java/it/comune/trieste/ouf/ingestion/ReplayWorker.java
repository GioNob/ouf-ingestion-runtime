package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.stereotype.Service;

@Service @ConditionalOnBean(RuntimePorts.ReplayExecutionPort.class)
public class ReplayWorker {
  private static final Logger LOG=LoggerFactory.getLogger(ReplayWorker.class);
  private final ReplayRepository repository;private final RuntimePorts.ReplayExecutionPort executor;private final IngestionMetrics metrics;
  public ReplayWorker(ReplayRepository repository,RuntimePorts.ReplayExecutionPort executor,IngestionMetrics metrics){this.repository=repository;this.executor=executor;this.metrics=metrics;}
  @org.springframework.scheduling.annotation.Scheduled(fixedDelayString="${ouf.ingestion.execution.poll-delay-ms:1000}")
  void tick(){
    try{executeOne("replay");}
    catch(RuntimeException unavailable){LOG.warn("ING_REPLAY_QUEUE_UNAVAILABLE");}
  }

  public boolean executeOne(String worker){
    var found=repository.claim(worker,Duration.ofMinutes(5));
    if(found.isEmpty())return false;
    var c=found.get();
    RuntimePorts.ReplayExecutionPort.Receipt receipt;
    try{
      receipt=executor.execute(new RuntimePorts.ReplayExecutionPort.ReplayPlan(c.replayId(),c.quarantineId(),
          c.replayMode(),c.originalRunId(),c.originalBundleRef(),c.targetBundleRef(),c.rawObjectRef(),
          c.parentAttemptId(),c.correlationId()));
      if(receipt==null || !receipt.durable() || receipt.processingAttemptId()==null
          || receipt.downstreamReceiptRef()==null || receipt.downstreamReceiptRef().isBlank())
        throw new IllegalStateException("ING_REPLAY_OUTCOME_NOT_DURABLE");
    }catch(RuntimeException failure){
      var result=RunCoordinator.classify(failure);
      boolean retry=result.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      String code="ING_PREFLIGHT_FAILED".equals(result.code())?"ING_REPLAY_EXECUTION_FAILED":result.code();
      if(retry)repository.failed(c,code,Duration.ofSeconds(RetryPolicy.delay(c.attemptNo(),0,result.retryAfter())));
      else repository.refused(c,code);
      metrics.replay(retry?"retry":"refused");
      LOG.atWarn().addKeyValue("event",retry?"REPLAY_RETRY":"REPLAY_REFUSED")
          .addKeyValue("replayId",c.replayId()).addKeyValue("errorCode",code).log("Ingestion replay incomplete");
      return true;
    }
    // A lost local commit is ambiguous. Only the next fenced claim may reconcile it.
    repository.succeeded(c,receipt);
    metrics.replay("succeeded");
    LOG.atInfo().addKeyValue("event","REPLAY_SUCCEEDED").addKeyValue("replayId",c.replayId()).log("Ingestion replay completed");
    return true;
  }
}
