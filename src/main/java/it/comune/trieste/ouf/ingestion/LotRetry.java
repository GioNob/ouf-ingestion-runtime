package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;

/** Journal-only state. Call under the same lock as the claim or its fenced result. */
final class LotRetry {
  private static final String STREAK="consecutiveFailures";
  private LotRetry(){}

  // Before incrementing attempts (or renewing a session), preserve the old ladder.
  // Old command controls retained the token even while paused. Without a streak
  // we cannot distinguish those failures from other claims, so migrate conservatively.
  static void initialize(ObjectNode job){
    if(!job.has(STREAK))job.put(STREAK,job.path("attempts").asInt());
  }

  static void progress(ObjectNode job){
    job.put(STREAK,0);
  }

  static long failure(ObjectNode job,Duration after){
    int streak=Math.incrementExact(job.required(STREAK).intValue());
    job.put(STREAK,streak);
    return RetryPolicy.delay(streak,0,after);
  }
}
