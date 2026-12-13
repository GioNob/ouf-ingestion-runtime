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
      require(indices.put(str(msg.required("item"),"handoffId"),index++)==null);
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
      if(i==null){require(!state.path("periodic").booleanValue());continue;}
      var msg=state.path("handoffs").get(i);
      var identity=msg.at("/payload/sourceIdentity");
      require(id.equals(msg.at("/payload/handoffId").textValue()) && object.equals(str(identity,"sourceObjectId"))
          && revision.equals(str(identity,"sourceRevision")) && !state.at("/jobs/item-"+i).has("definitive")
          && matched.put(i,entry.deepCopy())==null);
    }
    require(last==position(page.required("nextAfter")));
    return matched;
  }

  static JsonNode conclusion(JsonNode state,int i,JsonNode status){
    var lot=state.required("lot");
    var item=state.required("handoffs").required(i);
    var job=state.at("/jobs/item-"+i);
    var payload=item.required("payload");
    var identity=payload.required("sourceIdentity");
    require(str(item.required("item"),"handoffId").equals(str(status,"handoff_id"))
        && str(lot,"ingestionRunId").equals(str(status,"ingestion_run_id"))
        && str(lot.path("scope"),"sourceId").equals(str(status,"source_id"))
        && str(job,"receipt").equals(str(status,"receipt_ref"))
        && str(payload,"ingestionId").equals(str(status,"ingestion_id"))
        && str(identity,"typeCode").equals(str(status,"type_code"))
        && str(identity,"sourceObjectId").equals(str(status,"source_object_id"))
        && str(payload,"contentHash").equals(str(status,"content_hash"))
        && status.required("conclusions").isArray());
    String ref=str(job,"occurrenceRef");
    String digest=str(payload.required("apiObservation"),"itemSha256");
    require(digest.matches("[0-9a-f]{64}") && ref.matches("api-page:[a-f0-9-]{36}/[1-9][0-9]*/[0-9]+"));
    JsonNode last=null;
    var ids=new HashSet<String>();
    for(var c:status.required("conclusions")){
      String disposition=str(c,"disposition");
      require(c.isObject() && c.size()==4 && str(c,"decisionRef").length()<=512 && ids.add(str(c,"decisionRef"))
          && Set.of("TERMINAL_DISCARD","APPLIED","RETRY_AUTHORIZED").contains(disposition)
          && ref.equals(str(c,"occurrenceRef")) && digest.equals(str(c,"itemSha256"))
          && (last==null || "RETRY_AUTHORIZED".equals(str(last,"disposition"))));
      last=c;
    }
    if(last!=null){
      String disposition=str(last,"disposition");
      if("APPLIED".equals(disposition)){
        require("PROCESSED".equals(str(status,"state")) && OUTCOMES.contains(str(status,"outcome"))
            && !"CONFLICT".equals(str(status,"outcome")) && status.path("failure_code").isNull());
      }
      if(job.has("conclusion") && !"RETRY_AUTHORIZED".equals(job.at("/conclusion/disposition").textValue()))
        require(job.required("conclusion").equals(last));
    }
    return last;
  }
  static boolean terminal(JsonNode state,int i,ObjectNode entry,JsonNode status){
    require(str(entry,"handoffId").equals(str(status,"handoff_id")));
    var terminal=conclusion(state,i,status);
    boolean conflict="CONFLICT".equals(str(entry,"outcome"));
    if(terminal==null){
      if(conflict || state.at("/jobs/item-"+i).has("conclusion"))return false;
      require("PROCESSED".equals(str(status,"state")) && status.path("failure_code").isNull()
          && str(entry,"outcome").equals(str(status,"outcome")));
      return true;
    }
    if("RETRY_AUTHORIZED".equals(str(terminal,"disposition")))return false;
    require(conflict=="TERMINAL_DISCARD".equals(str(terminal,"disposition")));
    if(!conflict)require(str(entry,"outcome").equals(str(status,"outcome")));
    else if(!"PROCESSED".equals(str(status,"state")))return false;
    entry.set("conclusion",terminal);
    return true;
  }
  static Map<String,JsonNode> history(JsonNode state){
    var entries=new HashMap<String,JsonNode>();
    long after=0;
    for(var saved:state.path("feedPages")){
      require(position(saved.required("after"))==after);
      var page=saved.required("page");
      require("ouf.udp-handoff-outcomes.v1".equals(str(page,"schema")) && page.path("items").isArray());
      for(var entry:page.required("items")){
        long p=position(entry.required("position"));
        require(p>after && entries.put(str(entry,"handoffId"),entry)==null);
        after=p;
      }
      require(position(page.required("nextAfter"))==after);
    }
    require(position(state.required("after"))==after);
    return entries;
  }
  static void prove(JsonNode state,Map<String,JsonNode> history,JsonNode row,JsonNode message,JsonNode job,JsonNode decision){
    var payload=message.required("payload");
    var identity=payload.required("sourceIdentity");
    var lot=state.required("lot");
    String id=str(decision,"handoffId");
    long p=position(decision.required("position"));
    require(!job.has("discard") && message.required("lot").equals(lot)
        && str(lot,"ingestionRunId").equals(str(payload,"ingestionRunId"))
        && str(lot.required("scope"),"sourceId").equals(str(identity,"sourceId"))
        && str(message.required("item"),"payloadHash").equals(h(payload))
        && id.equals(str(job,"key")) && id.equals(str(payload,"handoffId"))
        && id.equals(str(message.required("item"),"handoffId"))
        && str(identity,"sourceObjectId").equals(str(decision,"sourceObjectId"))
        && str(identity,"sourceRevision").equals(str(decision,"sourceRevision"))
        && OUTCOMES.contains(str(decision,"outcome")) && p>0 && p<=position(state.required("after")));
    var page=state.required("pages").required(row.required("page").intValue());
    long base=state.path("periodic").booleanValue()?position(state.required("basePage")):0;
    long absolute=Math.addExact(base,position(row.required("page"))+1);
    var ref="api-page:"+str(page.at("/position/snapshot"),"scopeId")+"/"+absolute+"/"+row.path("offset").intValue();
    var raw=Base64.getDecoder().decode(str(row,"raw"));
    require(digest(raw).equals(str(row,"rawHash")) && ref.equals(str(job,"occurrenceRef"))
        && VerticalSourceAdapter.itemDigest(LotSource.tree(raw)).equals(str(payload.required("apiObservation"),"itemSha256")));
    require(without(decision,"conclusion").equals(history.get(id)));
    if(job.has("conclusion") || decision.has("conclusion")){
      var c=decision.required("conclusion");
      require(ref.equals(str(c,"occurrenceRef")) && str(c,"itemSha256").equals(str(payload.required("apiObservation"),"itemSha256"))
          && ("CONFLICT".equals(str(decision,"outcome"))?"TERMINAL_DISCARD":"APPLIED").equals(str(c,"disposition")));
      str(c,"decisionRef");
    }
  }
}
