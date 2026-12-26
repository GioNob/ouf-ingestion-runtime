package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/**
 * Lots with a whole reading found at rest, whatever stopped them: no failure can tell them that the owners withdrew.
 * WATCHED(due) -> WATCHED(due+interval) while nobody withdrew or nobody can say it | forgotten.
 * Kept in memory only: after a restart the first pass finds them again.
 */
final class LotWatch {
  record Watch(JsonNode lot,boolean periodic,long due){}
  private final Map<String,Watch> lots=new HashMap<>();
  private final long millis;
  LotWatch(long millis){
    LotJson.require(millis>0);
    this.millis=millis;
  }
  /** The lot has nothing to do now. The time already counted for it is kept. */
  void idle(String id,JsonNode state,long now){
    var known=lots.get(id);
    if(!LotRuntime.withdrawable(state))lots.remove(id);
    else if(known==null || !known.lot.equals(state.path("lot")))
      lots.put(id,new Watch(state.required("lot").deepCopy(),state.path("periodic").asBoolean(),now+millis));
  }
  /** The one that has waited longest, if its time has come. It waits a whole interval again, whatever the answer. */
  Optional<Watch> next(long now){
    var next=lots.entrySet().stream().min(Comparator.comparingLong(e->e.getValue().due)).orElse(null);
    if(next==null || next.getValue().due>now)return Optional.empty();
    var one=next.getValue();
    next.setValue(new Watch(one.lot,one.periodic,now+millis));
    return Optional.of(one);
  }
}
