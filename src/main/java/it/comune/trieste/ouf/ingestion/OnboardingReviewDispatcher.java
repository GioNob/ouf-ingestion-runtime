package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service @ConditionalOnBean(RuntimePorts.OnboardingReviewPort.class)
public class OnboardingReviewDispatcher {
  private final OnboardingReviewRepository queue;
  private final RuntimePorts.OnboardingReviewPort onboarding;
  public OnboardingReviewDispatcher(OnboardingReviewRepository queue,RuntimePorts.OnboardingReviewPort onboarding){
    this.queue=queue;
    this.onboarding=onboarding;
  }

  @Scheduled(fixedDelayString="${ouf.ingestion.execution.poll-delay-ms:1000}")
  void tick(){
    try{dispatchOne("review");}
    catch(RuntimeException unavailable){org.slf4j.LoggerFactory.getLogger(getClass()).warn("ING_REVIEW_QUEUE_UNAVAILABLE");}
  }

  public Optional<UUID> dispatchOne(String worker){
    var claimed=queue.claim(worker,Duration.ofMinutes(2));
    if(claimed.isEmpty())return Optional.empty();
    var c=claimed.get();
    RuntimePorts.OnboardingReviewPort.Receipt receipt;
    try{
      receipt=onboarding.request(c.issueId(),c.sourceId(),c.evidenceRef(),c.correlationId(),c.idempotencyKey());
      if(!receipt.durable() || receipt.reviewRef()==null || receipt.reviewRef().isBlank())
        throw new IllegalStateException("ING_ONBOARDING_REVIEW_NOT_DURABLE");
    }catch(RuntimeException failure){
      var result=RunCoordinator.classify(failure);
      queue.fail(c,"ING_PREFLIGHT_FAILED".equals(result.code())?"ING_ONBOARDING_REVIEW_FAILED":result.code(),
          result.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE,result.retryAfter());
      return Optional.of(c.requestId());
    }
    queue.acknowledge(c,receipt.reviewRef());
    return Optional.of(c.requestId());
  }
}
