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
    boolean periodic=state.path("periodic").asBoolean();
    if(periodic && state.path("revoked").asBoolean())
      return notice(LotRetry.State.CLOSED,obj().put("reason","REVOKED").put("since",state.path("blockedAt").asLong()));
    if(periodic && state.has("reconciliationRequired"))
      return notice(LotRetry.State.CLOSED,obj().put("reason","JOURNAL_MISMATCH").put("since",state.path("blockedAt").asLong()));
    if(periodic && "BLOCKED".equals(state.at("/outcome/status").textValue()))
      return notice(LotRetry.State.CLOSED,obj().put("reason",state.at("/outcome/blocks/0/code").asText("QUALITY_FAILED"))
          .put("since",state.path("blockedAt").asLong()));
    JsonNode waiting=null;
    for(var job:state.path("jobs")){
      if(job.has("receipt") || job.has("done"))continue;
      if(job.has("stop"))return notice(LotRetry.State.CLOSED,job);
      boolean announced=!job.has("alert") && CsvDelivery.ANNOUNCED.name().equals(job.path("delivery").textValue())
          && LotFailure.Reason.PENDING.name().equals(job.path("reason").textValue());
      if(job.has("reason") && !announced && (waiting==null || preferred(job,waiting,periodic)))
        waiting=job;
    }
    var result=waiting==null?notice(LotRetry.State.RUNNING,obj()):notice(LotRetry.State.WAITING,waiting);
    if(periodic && result.has("alert"))result.put("incidentKey","periodic:"+str(state.required("lot"),"ingestionRunId"));
    if(periodic && state.has("uncertainDelete"))result.put("rowWarning","UNCERTAIN_DELETE");
    return result;
  }

  private static boolean preferred(JsonNode job,JsonNode waiting,boolean periodic){
    if(periodic && job.has("alert")!=waiting.has("alert"))return job.has("alert");
    if(!periodic && administrative(job)!=administrative(waiting))return administrative(job);
    return job.path("since").asLong()<waiting.path("since").asLong();
  }
  private static boolean administrative(JsonNode job){
    for(var reason:LotFailure.Reason.values())if(reason.name().equals(job.path("reason").textValue()))return reason.administrative();
    return false;
  }

  static ObjectNode notice(LotRetry.State state,JsonNode job){
    var notice=obj().put("state",state.name());
    if(state==LotRetry.State.RUNNING)return notice;
    notice.put("reason",job.path("reason").asText(LotFailure.Reason.INTERNAL.name()))
        .put("since",Instant.ofEpochSecond(job.path("since").asLong()).toString());
    if(job.path("periodic").asBoolean()){
      if(state==LotRetry.State.WAITING && job.has("detail"))notice.set("reason",job.required("detail"));
      if(state==LotRetry.State.WAITING && job.has("alert"))notice.put("alert",LotRetry.EXHAUSTED);
    }
    if(state==LotRetry.State.WAITING)
      notice.put("nextAttemptAt",Instant.ofEpochSecond(
          Math.min(Instant.MAX.getEpochSecond(),Math.max(job.path("due").asLong(),job.path("notBefore").asLong()))).toString());
    return notice;
  }

  static void save(LotJournal journal,JsonNode scope,JsonNode lotId,ObjectNode notice,long now){
    if(lotId!=null)notice.set("lotId",lotId);
    journal.control(key(scope),s->{
      boolean running=LotRetry.State.RUNNING.name().equals(str(notice,"state"));
      // Only one open incident per stalled lot. Further spent probes update its next attempt.
      if(notice.has("alert") && lotId!=null){
        String key=notice.path("incidentKey").asText("periodic:"+h(arr().add(scope).add(lotId)));
        notice.put("incidentKey",key);
        if(!key.equals(s.at("/incident/key").textValue()) || !"OPEN".equals(s.at("/incident/state").textValue())){
          long version=key.equals(s.at("/incident/key").textValue())?s.at("/incident/version").asLong():0;
          var incident=s.putObject("incident").put("key",key).put("state","OPEN").put("opened",now)
              .put("version",version+1);
          incident.set("lotId",lotId);
          enqueue(s,incident);
        }
      }else if("OPEN".equals(s.at("/incident/state").textValue()) && s.at("/incident/lotId").equals(lotId)
          && (running || "CLOSED".equals(notice.path("state").textValue()))){
        var incident=s.withObject("/incident").put("state","RESOLVED").put("ended",now);
        incident.put("version",incident.required("version").longValue()+1);
        enqueue(s,incident);
      }
      if(notice.equals(s.path("notice")) || running && !notice.has("rowWarning") && !s.has("notice"))return null;
      s.set("notice",notice);
      s.remove("repeat");
      // A closed lot has no more live checks to carry its notice.
      if(LotRetry.State.CLOSED.name().equals(str(notice,"state")))
        LotRetry.initialize(s.putObject("repeat").put("start",now).put("due",now));
      return null;
    });
  }

  /** A CSV lot has no run. The publications with something to write are listed here, for the pass that writes it. */
  private static final JsonNode ISSUES=arr().add("csv-issues");
  static boolean exhausted(JsonNode state){
    for(var job:state.path("jobs"))if(job.has("alert") && !job.has("receipt") && !job.has("done") && !job.has("stop"))return true;
    return false;
  }
  /**
   * One incident from the first spent window of a publication until it moves again or closes: CHECK, admission and lot
   * follow one another. The attempts go on meanwhile, and a restart finds it open.
   */
  static void csvIncident(LotJournal journal,JsonNode scope,JsonNode notice,boolean spent,long now){
    boolean waiting=LotRetry.State.WAITING.name().equals(str(notice,"state"));
    if(spent || !waiting)csvIncident(journal,scope,waiting,now);
  }
  static void csvIncident(LotJournal journal,JsonNode scope,boolean open,long now){
    journal.control(key(scope),s->{
      var known=s.path("incident");
      if("OPEN".equals(known.path("state").textValue())==open)return null;
      long version=known.path("version").asLong()+1;
      var incident=open?s.putObject("incident").put("key","csv:"+h(scope).substring(7)).put("state","OPEN").put("opened",now)
          :s.withObject("/incident").put("state","RESOLVED").put("ended",now);
      incident.put("version",version);
      // Listed before it is queued: a stop between the two leaves an entry with nothing to do.
      journal.control(ISSUES,index->{
        index.withObject("/scopes").set(h(scope),scope);
        return null;
      });
      enqueue(s,incident);
      return null;
    });
  }
  static java.util.List<JsonNode> waitingIssues(LotJournal journal){
    if(journal.stamp(ISSUES)==null)return java.util.List.of();
    return journal.control(ISSUES,index->java.util.List.copyOf(index.path("scopes").deepCopy().valueStream().toList()));
  }
  static void issuesDelivered(LotJournal journal,JsonNode scope){
    journal.control(key(scope),s->{
      if(s.path("issueDelivery").isEmpty())journal.control(ISSUES,index->{
        index.withObject("/scopes").remove(h(scope));
        return null;
      });
      return null;
    });
  }

  private static void enqueue(ObjectNode state,ObjectNode incident){
    var entry=state.withArray("issueDelivery").addObject().put("periodic",true);
    entry.set("event",incident.deepCopy());
  }

  /** Replay ordered transitions into the existing issue registry, outside the journal lock. */
  static void deliverIssue(LotJournal journal,JsonNode scope,java.time.Clock clock,
                           java.util.function.Consumer<JsonNode> publish){
    String token=java.util.UUID.randomUUID().toString();
    JsonNode event=journal.control(key(scope),s->{
      var head=s.at("/issueDelivery/0");
      long now=clock.instant().getEpochSecond();
      if(!(head instanceof ObjectNode job) || LotRetry.state(job,now)!=LotRetry.State.READY)return null;
      LotRetry.claim(job,token,now,90);
      return job.required("event").deepCopy();
    });
    if(event==null)return;
    try{publish.accept(event);}
    catch(RuntimeException failure){
      journal.control(key(scope),s->{
        if(token.equals(s.at("/issueDelivery/0/token").textValue()))
          LotRetry.pause(s.withObject("/issueDelivery/0"),new LotFailure(LotFailure.Reason.DATABASE,null),
              clock.instant().getEpochSecond());
        return null;
      });
      return;
    }
    journal.control(key(scope),s->{
      if(token.equals(s.at("/issueDelivery/0/token").textValue()))s.withArray("issueDelivery").remove(0);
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
