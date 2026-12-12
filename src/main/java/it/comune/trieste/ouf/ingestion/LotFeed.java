package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** A feed position belongs to the authenticated run. Only journaled IDs belong to this lot. */
final class LotFeed {
  private LotFeed(){}
  private static final Set<String> OUTCOMES=Set.of("APPLIED","DUPLICATE","DUPLICATE_REPUBLISHED",
      "CONFLICT","SUPERSEDED","RETIRED","REACTIVATED","SEEN","REVISION_ADVANCED");
  static long position(JsonNode n){
    require(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>=0);
    return n.longValue();
  }
  static Map<Integer,ObjectNode> decode(JsonNode state,JsonNode page){
    long last=position(state.path("after"));
    var items=page.required("items");
    require(page.size()==4 && "ouf.udp-handoff-outcomes.v1".equals(str(page,"schema"))
        && items.isArray() && items.size()<=100 && page.path("hasMore").isBoolean()
        && (!items.isEmpty() || !page.path("hasMore").booleanValue()));
    var indices=new HashMap<String,Integer>();
    int index=0;
    for(var msg:state.required("handoffs")){
      require(msg.required("lot").equals(state.required("lot")));
      indices.put(str(msg.required("item"),"handoffId"),index++);
    }
    var matched=new LinkedHashMap<Integer,ObjectNode>();
    for(var entry:items){
      long p=position(entry.required("position"));
      require(entry.size()==6 && p>last && OUTCOMES.contains(str(entry,"outcome")));
      last=p;
      String id=str(entry,"handoffId"),object=str(entry,"sourceObjectId"),revision=str(entry,"sourceRevision");
      require(revision.matches("[1-9][0-9]*"));
      if(entry.required("urbanObjectId").isNull())require("RETIRED".equals(str(entry,"outcome")));
      else {
        String uuid=str(entry,"urbanObjectId");
        require(UUID.fromString(uuid).toString().equalsIgnoreCase(uuid));
      }
      Integer i=indices.get(id);
      if(i==null)continue;
      var msg=state.path("handoffs").get(i);
      var identity=msg.at("/payload/sourceIdentity");
      require(id.equals(msg.at("/payload/handoffId").textValue()) && object.equals(str(identity,"sourceObjectId"))
          && revision.equals(str(identity,"sourceRevision")) && !state.at("/jobs/item-"+i).has("definitive")
          && matched.put(i,entry.deepCopy())==null);
    }
    require(last==position(page.required("nextAfter")));
    return matched;
  }

  /** Conflict conclusions are governed independently. A retry grant never closes an occurrence. */
  static boolean terminal(JsonNode state,int i,ObjectNode entry,JsonNode status){
    var lot=state.required("lot");
    var item=state.path("handoffs").get(i);
    require(str(entry,"handoffId").equals(str(status,"handoff_id"))
        && str(lot,"ingestionRunId").equals(str(status,"ingestion_run_id"))
        && str(lot.path("scope"),"sourceId").equals(str(status,"source_id"))
        && status.required("conclusions").isArray());
    String ref=str(state.at("/jobs/item-"+i),"occurrenceRef");
    String digest=str(item.at("/payload/apiObservation"),"itemSha256");
    require(digest.matches("[0-9a-f]{64}") && ref.matches("api-page:[a-f0-9-]{36}/[0-9]+/[0-9]+"));
    JsonNode terminal=null;
    for(var c:status.path("conclusions")){
      String disposition=str(c,"disposition");
      require(c.isObject() && c.size()==4 && str(c,"decisionRef").length()<=512 && Set.of("TERMINAL_DISCARD","APPLIED","RETRY_AUTHORIZED").contains(disposition));
      if(!ref.equals(str(c,"occurrenceRef")))continue;
      require(digest.equals(str(c,"itemSha256")) && terminal==null);
      if(!"RETRY_AUTHORIZED".equals(disposition))terminal=c;
    }
    if(terminal==null)return false;
    entry.set("conclusion",terminal);
    return true;
  }
}
