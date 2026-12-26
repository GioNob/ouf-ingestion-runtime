package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Optional;

/**
 * The state a person must see, carried to Onboarding on the decision it is already asked for.
 * WAITING and RUNNING travel with the next check. After a CLOSED no check follows, so it is repeated
 * while the mandate can still be valid: after that Onboarding closes the run from its own facts.
 */
final class LotNotice {
  static final String HEADER="X-OUF-Lot-State";
  private static final long VALIDITY=86400;
  private LotNotice(){}
  private static JsonNode key(JsonNode scope){return arr().add("lot-state").add(scope);}

  static ObjectNode of(JsonNode state){
    // Keep the existing wire vocabulary. The journal distinguishes VETO from revocation.
    if(state.has("hold")){
      ObjectNode held=state.required("hold").deepCopy();
      if("VETO".equals(str(held,"reason")))held.put("reason","REVOKED");
      return notice(LotRetry.State.CLOSED,held);
    }
    JsonNode waiting=null;
    for(var job:state.path("jobs")){
      if(job.has("receipt"))continue;
      if(job.has("stop"))return notice(LotRetry.State.CLOSED,job);
      boolean announced=CsvDelivery.ANNOUNCED.name().equals(job.path("delivery").textValue())
          && LotFailure.Reason.PENDING.name().equals(job.path("reason").textValue());
      if(job.has("reason") && !announced
          && (waiting==null || job.path("since").asLong()<waiting.path("since").asLong()))waiting=job;
    }
    return waiting==null?notice(LotRetry.State.RUNNING,obj()):notice(LotRetry.State.WAITING,waiting);
  }

  static ObjectNode notice(LotRetry.State state,JsonNode job){
    var notice=obj().put("state",state.name());
    if(state==LotRetry.State.RUNNING)return notice;
    notice.put("reason",job.path("reason").asText(LotFailure.Reason.INTERNAL.name()))
        .put("since",Instant.ofEpochSecond(job.path("since").asLong()).toString());
    if("CSV_APPROVAL_MISMATCH".equals(notice.path("reason").textValue()))notice.put("reason","CONFIGURATION");
    if(state==LotRetry.State.WAITING)
      notice.put("nextAttemptAt",Instant.ofEpochSecond(
          Math.max(job.path("due").asLong(),job.path("notBefore").asLong())).toString());
    return notice;
  }

  static void save(LotJournal journal,JsonNode scope,JsonNode lotId,ObjectNode notice,long now){
    if(lotId!=null)notice.set("lotId",lotId);
    journal.control(key(scope),s->{
      boolean running=LotRetry.State.RUNNING.name().equals(str(notice,"state"));
      if(notice.equals(s.path("notice")) || running && !s.has("notice"))return null;
      s.set("notice",notice);
      s.remove("repeat");
      // A closed lot has no more live checks to carry its notice.
      if(LotRetry.State.CLOSED.name().equals(str(notice,"state"))
          && (lotId!=null || LotFailure.Reason.INVALID.name().equals(notice.path("reason").textValue())))
        LotRetry.initialize(s.putObject("repeat").put("start",now).put("due",now));
      return null;
    });
  }

  static Optional<String> header(LotJournal journal,JsonNode scope){
    return journal.control(key(scope),s->s.has("notice")
        ?Optional.of(new String(canonical(s.get("notice")),java.nio.charset.StandardCharsets.US_ASCII)):Optional.empty());
  }

  /** Sends a wait that no check carries, until it is received once. The next attempt of the same wait is not news. */
  static void tell(LotJournal journal,JsonNode scope,Runnable send){
    var wait=journal.control(key(scope),s->{
      var current=obj().put("reason",s.path("notice").path("reason").asText()).put("since",s.path("notice").path("since").asText());
      return current.equals(s.path("told"))?null:current;
    });
    if(wait==null)return;
    send.run();
    journal.control(key(scope),s->{
      s.set("told",wait);
      return null;
    });
  }

  /** When the notice of a closed lot is due again. Long.MAX_VALUE: never. */
  static long repeats(LotJournal journal,JsonNode scope){
    return journal.control(key(scope),s->s.get("repeat") instanceof ObjectNode repeat?repeat.path("due").asLong():Long.MAX_VALUE);
  }

  /** Charge the repetition before sending it, so that a restart keeps the cadence. */
  static boolean repeat(LotJournal journal,JsonNode scope,long now){
    return journal.control(key(scope),s->{
      if(!(s.get("repeat") instanceof ObjectNode repeat))return false;
      if(now-repeat.path("start").asLong()>=VALIDITY){
        s.remove("repeat");
        return false;
      }
      if(repeat.path("due").asLong()>now)return false;
      LotRetry.pause(repeat,LotFailure.of(null),now);
      return true;
    });
  }
}
