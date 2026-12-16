package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.util.UUID;
import java.util.function.Consumer;

/** One journal control per scope, including the first SQL read. See docs/CSV_ADMISSION.md. */
record CsvAdmission(LotJournal journal,JsonNode scope,Clock clock,String token) {
  enum Event { FOUND, READ, ABSENT, PUBLISHED, ACTIVE, CONFIRMED, COMPLETE, FAILURE }
  private enum State { FOUND, READ, ACTIVE, SQL_CONFIRMED, PAUSED, INTERVENTION_REQUIRED, COMPLETED }

  CsvAdmission(LotJournal journal,JsonNode scope,Clock clock){
    this(journal,scope,clock,UUID.randomUUID().toString());
  }

  private static JsonNode key(JsonNode scope){return arr().add("csv-admission").add(scope);}

  // Also accepts pre-upgrade done records. The old writer set done only after activated() returned.
  static boolean completed(LotJournal journal,JsonNode lot){
    var scope=lot.required("scope");
    return journal.control(key(scope),s->{
      if(!s.has("done") || s.has("stop"))return false;
      return journal.control(CsvPublication.commandKey(scope),command->{
        var request=command.required("request");
        return CsvPublication.Stage.ACTIVE.name().equals(str(command,"stage"))
            && lot.equals(request.required("lot")) && h(request).equals(str(command,"requestHash"))
            && h(command.required("intent")).equals(str(s,"done"))
            && (!s.has("state") || State.COMPLETED.name().equals(str(s,"state"))
                && h(request).equals(str(s,"requestHash")) && !s.has("token"));
      });
    });
  }

  private long now(){return clock.instant().getEpochSecond();}

  private void check(ObjectNode s){
    require(token.equals(s.path("token").asText()) && !s.has("stop") && !s.has("done"));
    if(now()>=LotFeed.position(s.required("due")))throw new LotRuntime.Transient(null);
  }

  void commit(Consumer<Runnable> action){
    journal.control(key(scope),s->{
      check(s);
      action.accept(()->check(s));
      return null;
    });
  }

  boolean apply(Event event){return apply(event,null,null);}
  boolean apply(Event event,JsonNode evidence){return apply(event,evidence,null);}
  void failed(RuntimeException failure){apply(Event.FAILURE,null,failure);}

  private boolean apply(Event event,JsonNode evidence,RuntimeException failure){
    return journal.control(key(scope),s->{
      long at=now();
      if(s.has("stop") || s.has("done")){
        if(event==Event.FOUND || event==Event.FAILURE)return false;
        throw new LotRuntime.Transient(null);
      }
      long start=s.path("start").asLong(at);
      int attempts=s.path("attempts").asInt();
      long end=start+RetryPolicy.SECONDS;
      if(event!=Event.FOUND){
        if(!token.equals(s.path("token").asText())){
          if(event==Event.FAILURE)return false;
          throw new LotRuntime.Transient(null);
        }
        if(event!=Event.FAILURE)check(s);
      }
      State next=switch(event){
        case FOUND -> {
          if(s.path("due").asLong()>at)yield null;
          if(at>=end || attempts>=RetryPolicy.ATTEMPTS){
            s.put("stop","EXHAUSTED").remove("token");
            yield State.INTERVENTION_REQUIRED;
          }
          LotRetry.initialize(s);
          s.put("start",start).put("attempts",attempts+1).put("token",token).put("due",Math.min(end,at+90));
          yield State.FOUND;
        }
        case READ -> {
          require(State.FOUND.name().equals(str(s,"state")));
          String binding=h(evidence);
          require(!s.has("binding") || binding.equals(str(s,"binding")));
          s.put("binding",binding);
          yield State.READ;
        }
        case ABSENT -> {
          require(State.READ.name().equals(str(s,"state")) && !s.has("intent"));
          s.remove("token");
          s.remove("due");
          if(attempts==1)s.remove("start");
          s.put("attempts",attempts-1);
          yield State.READ;
        }
        case PUBLISHED -> {
          require(State.READ.name().equals(str(s,"state")));
          require(!s.has("intent") || evidence.equals(s.required("intent")));
          if(!s.has("intent"))LotRetry.progress(s);
          s.set("intent",evidence);
          yield State.READ;
        }
        case ACTIVE -> {
          require(State.READ.name().equals(str(s,"state")) && s.has("intent"));
          require(!s.has("requestHash") || h(evidence).equals(str(s,"requestHash")));
          if(!s.has("requestHash"))LotRetry.progress(s);
          s.put("requestHash",h(evidence));
          yield State.ACTIVE;
        }
        case CONFIRMED -> {
          require(State.ACTIVE.name().equals(str(s,"state")));
          if(!s.path("confirmed").booleanValue())LotRetry.progress(s);
          s.put("confirmed",true);
          yield State.SQL_CONFIRMED;
        }
        case COMPLETE -> {
          require(State.SQL_CONFIRMED.name().equals(str(s,"state")));
          s.put("done",h(s.required("intent"))).remove("reconciling");
          s.remove("token");
          s.remove("due");
          yield State.COMPLETED;
        }
        case FAILURE -> {
          if(failure instanceof MappingDecisions.CsvDenial denial){
            if(at>=s.path("due").asLong())yield null;
            denial.record(journal,scope);
          }
          s.remove("token");
          boolean sql=DatabaseFailure.transientDatabase(failure);
          if(!sql && !(failure instanceof LotRuntime.Transient)){
            s.put("stop","INTERVENTION_REQUIRED");
            yield State.INTERVENTION_REQUIRED;
          }
          if(sql || s.has("intent"))s.put("reconciling",true);
          long delay=LotRetry.failure(s,failure instanceof LotRuntime.Transient retry?retry.after:null);
          if(delay>=end-at || attempts>=RetryPolicy.ATTEMPTS){
            s.put("stop","EXHAUSTED");
            yield State.INTERVENTION_REQUIRED;
          }
          s.put("due",at+delay);
          yield State.PAUSED;
        }
      };
      if(next==null)return false;
      s.put("state",next.name());
      return next!=State.INTERVENTION_REQUIRED;
    });
  }
}
