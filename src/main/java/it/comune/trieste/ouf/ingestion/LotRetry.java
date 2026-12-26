package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Journal-only life cycle of one operation. Call under the same lock as the claim or its fenced result.
 * READY -> RUNNING -> DONE | WAITING | CLOSED, WAITING -> READY when due, CLOSED is final.
 * A budget spent without an answer never closes: it opens a new window and leaves an alert.
 *
 * WAITING has two paces. When the source answers that it is not ready yet, the first step of the ladder is divided into
 * EARLY.length short ones: WAITING(1) -> ... -> WAITING(4) -> second step. They are given once, and again only after
 * progress: in a long outage every operation soon returns to the ladder, with three requests more than without them.
 * They leave the attempts of the window as they are.
 */
final class LotRetry {
  enum State { READY, RUNNING, WAITING, CLOSED, DONE }
  static final String EXHAUSTED="EXHAUSTED";
  private static final String STREAK="consecutiveFailures",STOP="INTERVENTION_REQUIRED";
  private static final long MAX_WAIT=CodelistExchange.PROBE_SECONDS;
  private static final long[] EARLY={1,2,4,8};
  private static final String SOON="earlyWaits";
  private LotRetry(){}

  static State state(ObjectNode job,long now){
    if(job.has("receipt") || job.has("done"))return State.DONE;
    if(job.has("stop"))return State.CLOSED;
    if(job.path("due").asLong()>now)return job.has("token")?State.RUNNING:State.WAITING;
    if(job.path("probeAfter").asLong()>now)return State.WAITING;
    return job.path("notBefore").asLong()>now?State.WAITING:State.READY;
  }

  /** The time at which this operation can move by itself. Long.MAX_VALUE: never. */
  static long wake(ObjectNode job,long now){
    return switch(state(job,now)){
      case READY -> now;
      case RUNNING -> job.path("due").asLong();
      case WAITING -> Math.max(job.path("due").asLong(),
          Math.max(job.path("probeAfter").asLong(),job.path("notBefore").asLong()));
      case CLOSED,DONE -> Long.MAX_VALUE;
    };
  }

  // Before incrementing attempts (or renewing a session), preserve the old ladder.
  // Old command controls retained the token even while paused. Without a streak
  // we cannot distinguish those failures from other claims, so migrate conservatively.
  static void initialize(ObjectNode job){
    if(!job.has(STREAK))job.put(STREAK,job.path("attempts").asInt());
  }

  // Both transitions run under the journal fence. The durable alert lasts until progress.
  static void claimLot(String operation,ObjectNode job,String token,long now,long lease,boolean probe){
    boolean alerted=spent(job);
    claim(job,token,now,lease,probe);
    if(!alerted && spent(job))warn(operation,job);
  }
  static void pauseLot(String operation,ObjectNode job,LotFailure failure,long now){
    boolean alerted=spent(job);
    pause(job,failure,now);
    if(!alerted && spent(job))warn(operation,job);
  }
  private static void warn(String operation,ObjectNode job){
    org.slf4j.LoggerFactory.getLogger(LotRuntime.class).atWarn()
        .addKeyValue("event","LOT_STILL_WAITING").addKeyValue("operation",operation)
        .addKeyValue("reason",job.path("reason").asText("PENDING")).log("Ingestion lot keeps retrying");
  }

  /** READY -> RUNNING. True when the previous window ended without an answer. */
  static boolean claim(ObjectNode job,String token,long now,long lease){
    return claim(job,token,now,lease,true);
  }
  static boolean claim(ObjectNode job,String token,long now,long lease,boolean probe){
    initialize(job);
    int attempts=job.path("attempts").asInt();
    long start=job.path("start").asLong(now);
    boolean spent=spent(job,now);
    if(spent && oneWindow(job)){
      // No new window. A crash during this probe also leaves the slow cadence in force.
      boolean first=!job.has("alert");
      job.put("alert",EXHAUSTED).put("token",token).put("attempts",attempts+1)
          .put("due",now+lease).put("probeAfter",now+MAX_WAIT);
      return first;
    }
    if(spent && (job.path("codelistV1").asBoolean() || mismatch(job))){
      boolean first=!job.has("alert");
      job.put("alert",EXHAUSTED).put("token",token).put("attempts",attempts+1).put("due",now+lease);
      if(mismatch(job) || probe || job.path("codelistV2").asBoolean())job.put("probeAfter",now+MAX_WAIT);
      return first;
    }
    if(spent){
      // Keep one attempt: the next one is still a replay and asks the owner before repeating an effect.
      int closed=Math.max(0,attempts-1);
      job.put("cumulative",job.path("cumulative").asLong()+closed).put("alert",EXHAUSTED);
      job.remove(List.of("maxAttempts","seconds"));
      attempts-=closed;
      start=now;
    }
    job.put("token",token).put("start",start).put("attempts",attempts+1).put("due",now+lease);
    return spent;
  }

  // Periodic runs and versioned lists never open a second window: once spent, one slow probe at a time.
  private static boolean oneWindow(ObjectNode job){
    return job.path("periodic").asBoolean() || job.path("csvVersion").asBoolean();
  }

  private static boolean mismatch(ObjectNode job){
    return LotFailure.Reason.CSV_APPROVAL_MISMATCH.name().equals(job.path("reason").textValue());
  }

  private static boolean spent(ObjectNode job,long now){
    return job.path("attempts").asLong()>=job.path("maxAttempts").asLong(RetryPolicy.ATTEMPTS)
        || now-job.path("start").asLong(now)>=job.path("seconds").asLong(RetryPolicy.SECONDS);
  }

  static void progress(ObjectNode job){
    job.put(STREAK,0);
    job.remove(List.of("reason","since","alert","probeAfter",SOON));
  }

  /** The peer answered that the result is not ready yet: no failure, but the wait keeps its beginning. */
  static void announced(ObjectNode job){
    job.put(STREAK,0);
    if(!LotFailure.Reason.PENDING.name().equals(job.path("reason").textValue()))job.remove(List.of("reason","since"));
  }

  static boolean failing(com.fasterxml.jackson.databind.JsonNode job){return job.path(STREAK).asInt()>0;}

  /** The next operation begins from the object that stopped the previous block. A refusal does not wait: it is judged at once. */
  static void stopped(ObjectNode job,LotFailure failure,long now){
    initialize(job);
    if(failure.definitive())job.put(STREAK,1);
    else pause(job,failure,now);
  }

  /** RUNNING -> WAITING, with the reason and its beginning readable until the operation moves again. */
  static void pause(ObjectNode job,LotFailure failure,long now){
    if(!oneWindow(job) && early(job,failure,now)){
      int step=job.path(SOON).asInt();
      long base=EARLY[step],delay=base+ThreadLocalRandom.current().nextLong((base+1)/2+1);
      // Keep one attempt: the next one is still a replay and asks the owner before repeating an effect.
      job.put(SOON,step+1).put(STREAK,1).put("attempts",Math.max(1,job.path("attempts").asInt()-1));
      if(failure.after()!=null)delay=Math.max(delay,seconds(failure.after()));
      pause(job,failure.reason(),now,delay,failure.after());
      return;
    }
    int streak=Math.incrementExact(job.required(STREAK).intValue());
    job.put(STREAK,streak);
    pause(job,failure.reason(),now,delay(streak,failure.after()),failure.after());
  }

  // Only from the first failure, one after the other. A source that asks for more time has its own pace.
  private static boolean early(ObjectNode job,LotFailure failure,long now){
    int step=job.path(SOON).asInt(),streak=job.required(STREAK).intValue();
    return failure.soon() && step<EARLY.length && (streak==0 || streak==1 && step>0) && !spent(job,now)
        && (failure.after()==null || seconds(failure.after())<=EARLY[EARLY.length-1]);
  }

  static void pause(ObjectNode job,LotFailure.Reason reason,long now,long delay,Duration after){
    job.remove("token");
    if(!job.has("since"))job.put("since",now);
    delay=Math.min(delay,MAX_WAIT);
    if((oneWindow(job) || job.path("codelistV1").asBoolean() || reason==LotFailure.Reason.CSV_APPROVAL_MISMATCH) && spent(job,now)){
      job.put("alert",EXHAUSTED);
      delay=MAX_WAIT;
    }
    if(after!=null){
      long requested=Math.min(Long.MAX_VALUE-now,RetryPolicy.seconds(after));
      job.put("notBefore",now+requested);
      delay=Math.max(delay,requested);
    }
    job.put("reason",reason.name()).put("due",now+delay);
  }

  static long delay(int streak,Duration after){
    long delay=RetryPolicy.delay(streak,0,null);
    // The random part must not push the last step beyond the maximum wait.
    if(delay>MAX_WAIT)delay=2*MAX_WAIT-delay;
    return after==null?delay:Math.max(delay,seconds(after));
  }

  static long seconds(Duration after){return Math.min(RetryPolicy.SECONDS,RetryPolicy.seconds(after));}

  /** The stop stays readable to the previous version. The reason distinguishes a verdict of this one. */
  static void close(ObjectNode job,LotFailure.Reason reason,long now){
    job.remove("token");
    job.put("stop",STOP).put("reason",reason.name()).put("since",now);
  }

  /** A person may grant a new session while the automatic attempts continue. */
  static boolean spent(ObjectNode job){
    return EXHAUSTED.equals(job.path("alert").textValue()) || EXHAUSTED.equals(job.path("stop").textValue());
  }

  // This version stops only with a definitive reason. After a rollback the previous one adds its stop
  // beside the reason of a wait, which it does not know.
  static boolean stoppedByPredecessor(ObjectNode job){
    return job.has("stop") && !LotFailure.verdict(job.get("reason")) && !job.has("receipt") && !job.has("done");
  }

  /** The previous version also stopped for passing causes, without recording which. Ask once more. */
  static boolean reopen(ObjectNode job,long now){
    if(!stoppedByPredecessor(job))return false;
    job.remove(List.of("stop","token","errorCode","errorLine","reason","since"));
    job.put("due",now);
    return true;
  }
}
