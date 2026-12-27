package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** One journal control per scope, including the first SQL read. See docs/CSV_ADMISSION.md. */
record CsvAdmission(LotJournal journal,JsonNode scope,Clock clock,String token) {
  enum Event { FOUND, READ, ABSENT, PUBLISHED, REQUESTED, ACTIVE, CONFIRMED, COMPLETE, FAILURE }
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

  /** When this admission has something to do, and whether its last attempt failed. */
  record Turn(long at,boolean failing){}
  static Turn turn(LotJournal journal,JsonNode scope,long now){
    return journal.control(key(scope),s->{
      long at=LotRetry.stoppedByPredecessor(s)?now:LotRetry.wake(s,now);
      // A closed one still repeats its state.
      return new Turn(at==Long.MAX_VALUE?LotNotice.repeats(journal,scope):at,LotRetry.failing(s));
    });
  }

  private void report(ObjectNode s,LotRetry.State state){
    var notice=LotNotice.notice(state,s);
    if(state==LotRetry.State.CLOSED && "CSV_BASE_CHANGED".equals(s.path("errorCode").textValue()))
      notice.put("reason","CSV_BASE_CHANGED");
    LotNotice.save(journal,scope,null,notice,now());
    LotNotice.csvIncident(journal,scope,notice,s.has("alert"),now());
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

  boolean apply(Event event){return apply(event,null);}
  boolean apply(Event event,JsonNode evidence){return apply(event,evidence,null,null);}
  void failed(RuntimeException failure,Supplier<LotFailure.Reason> closure){
    apply(Event.FAILURE,null,failure,LotFailure.of(failure,closure));
  }

  private boolean apply(Event event,JsonNode evidence,RuntimeException failure,LotFailure verdict){
    return journal.control(key(scope),s->{
      long at=now();
      if(event==Event.FOUND){
        // A predecessor stop without a scheduled attempt may carry a stale floor from an earlier pause.
        // Never clear a live Retry-After, a probe deadline or a terminal owner's decision.
        boolean unscheduled=State.INTERVENTION_REQUIRED.name().equals(s.path("state").textValue()) && !s.has("due");
        if(LotRetry.reopen(s,at)){
          if(unscheduled)s.remove("notBefore");
          MappingDecisions.CsvDenial.reopen(journal,scope);
        }
      }
      if(s.has("stop") || s.has("done")){
        if(event==Event.FOUND || event==Event.FAILURE)return false;
        throw new LotRuntime.Transient(null);
      }
      int attempts=s.path("attempts").asInt();
      if(event!=Event.FOUND){
        if(!token.equals(s.path("token").asText())){
          if(event==Event.FAILURE)return false;
          throw new LotRuntime.Transient(null);
        }
        if(event!=Event.FAILURE)check(s);
      }
      State next=switch(event){
        case FOUND -> {
          if(LotRetry.state(s,at)!=LotRetry.State.READY)yield null;
          LotRetry.claim(s,token,at,90);
          yield State.FOUND;
        }
        case READ -> {
          require(State.FOUND.name().equals(str(s,"state")));
          if(evidence.path(2).has("csvVersion"))s.put("csvVersion",true);
          if(ExchangeScope.active())s.put("codelistV1",true);
          String binding=h(evidence);
          require(!s.has("binding") || binding.equals(str(s,"binding")));
          s.put("binding",binding);
          yield State.READ;
        }
        case ABSENT -> {
          require(State.READ.name().equals(str(s,"state")) && !s.has("intent"));
          s.remove("token");
          s.remove("due");
          s.remove(List.of("reason","since"));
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
        case REQUESTED -> {
          // The command is durable: what follows is another operation, with another owner.
          require(State.READ.name().equals(str(s,"state")) && s.has("intent"));
          LotRetry.progress(s);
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
          LotRetry.progress(s);
          report(s,LotRetry.State.RUNNING);
          s.remove("token");
          s.remove("due");
          yield State.COMPLETED;
        }
        case FAILURE -> {
          if(failure instanceof MappingDecisions.CsvDenial denial){
            if(at>=s.path("due").asLong())yield null;
            denial.record(journal,scope);
          }
          if(failure instanceof CsvVersion.Refused refused)s.put("errorCode",refused.code);
          if(verdict.definitive()){
            LotRetry.close(s,verdict.reason(),at);
            report(s,LotRetry.State.CLOSED);
            yield State.INTERVENTION_REQUIRED;
          }
          if(verdict.reason()==LotFailure.Reason.DATABASE || s.has("intent"))s.put("reconciling",true);
          LotRetry.pause(s,verdict,at);
          report(s,LotRetry.State.WAITING);
          yield State.PAUSED;
        }
      };
      if(next==null)return false;
      s.put("state",next.name());
      return next!=State.INTERVENTION_REQUIRED;
    });
  }
}
