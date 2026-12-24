package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/**
 * Which partitions a pass may skip, kept in memory only. ACTIVE -> WAITING(until) | CLOSED.
 * Any commit changes the head of the partition and makes it ACTIVE again, so does the time of a wait.
 * A closed lot never leaves the directory: without this the cost of a pass grows with every published file.
 */
final class LotRest {
  private static final long CLOSED=Long.MAX_VALUE;
  /** The scope is present when a closed lot must still repeat its notice. */
  private record Rest(String head,long until,JsonNode notice){}
  private final Map<String,Rest> rests=new HashMap<>();

  /** The head is the one observed before reading the state: a later commit is never hidden. */
  boolean resting(String id,String head,long now){
    var rest=rests.get(id);
    if(rest!=null && rest.head.equals(head) && now<rest.until)return true;
    rests.remove(id);
    return false;
  }
  Optional<JsonNode> notice(String id){return Optional.ofNullable(rests.get(id)).map(Rest::notice);}

  /** After a step that found nothing to do. True when only a new commit can move the lot. */
  boolean idle(String id,String head,JsonNode state,boolean admitted,long now){
    if(head==null)return false;
    boolean closed=closed(state);
    long until=closed?CLOSED:admitted?wake(state,now):now;
    if(until<=now)return false;
    boolean notice=state.has("csvGrantHash")
        && LotRetry.State.CLOSED.name().equals(LotNotice.of(state).path("state").textValue());
    rests.put(id,new Rest(head,until,notice?state.at("/lot/scope").deepCopy():null));
    return closed;
  }
  static boolean closed(JsonNode state){
    return state.path("finished").asBoolean() || state.has("revoked") || state.has("hold")
        || state.has("reconciliationRequired");
  }
  // The nearest time at which an operation can move. A ready one waits for something outside the journal.
  private static long wake(JsonNode state,long now){
    long wake=CLOSED;
    for(var job:state.path("jobs"))switch(LotRetry.state((ObjectNode)job,now)){
      case READY -> {return now;}
      case RUNNING -> wake=Math.min(wake,job.path("due").asLong());
      case WAITING -> wake=Math.min(wake,Math.max(job.path("due").asLong(),
          Math.max(job.path("probeAfter").asLong(),job.path("notBefore").asLong())));
      case CLOSED,DONE -> {}
    }
    return wake;
  }
}
