package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.require;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;

/** Journal-only delivery state for the handoffs of an admitted CSV lot. */
enum CsvDelivery {
  PENDING, ANNOUNCED, RECEIVED;

  void save(ObjectNode item){
    item.put("delivery",name());
  }

  // Canonical JSON sorts field names lexically. Use the actual handoff order in both passes.
  static void order(ObjectNode state,List<String> order,long now){
    var jobs=state.withObject("/jobs");
    var repeats=new ArrayList<String>();
    boolean oldReceipt=false;
    for(int i=0;i<state.required("handoffs").size();i++){
      String name="item-"+i;
      var item=(ObjectNode)jobs.required(name);
      // A predecessor may have added the receipt without knowing this field: the receipt wins.
      if(!item.has("delivery") || item.has("receipt") && !RECEIVED.name().equals(item.path("delivery").textValue())){
        // A legacy claim proves neither acceptance nor failure. Defer it behind untouched
        // rows even in a mixed journal, but keep replaying it until a real receipt arrives.
        if(item.has("receipt")){
          RECEIVED.save(item);
          oldReceipt=true;
        }else if(item.path("attempts").asInt()>0){
          ANNOUNCED.save(item);
          item.put("announcements",item.path("consecutiveFailures").asInt(item.path("attempts").asInt()));
        }else PENDING.save(item);
      }
      var delivery=valueOf(item.required("delivery").textValue());
      require((delivery==RECEIVED)==item.has("receipt"));
      if(delivery==PENDING)order.add(name);
      if(delivery==ANNOUNCED)repeats.add(name);
    }
    if(oldReceipt)release(jobs,now);
    order.addAll(repeats);
  }

  static void received(ObjectNode jobs,ObjectNode item,long now){
    RECEIVED.save(item);
    item.put("announcements",0);
    for(var other:jobs)
      if(other!=item && RECEIVED.name().equals(other.path("delivery").textValue()))return;
    release(jobs,now);
  }

  private static void release(ObjectNode jobs,long now){
    for(var node:jobs){
      if(!ANNOUNCED.name().equals(node.path("delivery").textValue()) || node.has("stop") || node.has("token"))continue;
      var item=(ObjectNode)node;
      item.put("due",Math.max(now,item.path("notBefore").asLong())).put("announcements",0);
      LotRetry.progress(item);
    }
  }
}
