package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** C3. K orders promotions, scopeId orders snapshots, and the journal counts pages within one lot. */
record PeriodicGeneration(UUID scopeId, long generation, long basePage) {
  PeriodicGeneration {
    require(generation > 0 && generation <= PeriodicSlot.MAX && basePage >= 0 && basePage < PeriodicSlot.MAX);
  }

  static void successor(JsonNode grant, PeriodicSlot.Checkpoint prior) {
    var lot = grant.required("lot");
    var base = prior.base(lot.required("scope"));
    require(PeriodicSlot.PARTITION.equals(str(lot,"partitionKey"))
        && prior.scopeId().equals(id(grant,"scopeId"))
        && LotFeed.position(grant.required("snapshotGeneration")) == prior.generation()+1
        && LotFeed.position(lot.required("sequenceNo")) == prior.sequence()+1
        && h(base).equals(h(grant.required("base")))
        && base.required("visibleHash").equals(lot.required("baseVisibleHash"))
        && !id(lot,"lotId").equals(prior.lot()) && !id(lot,"ingestionRunId").equals(prior.run()));
  }

  // Recheck the journal under the partition lock before consuming the next command.
  static PeriodicGeneration next(JsonNode grant, JsonNode previous) {
    var scope = id(grant,"scopeId");
    if (previous.isEmpty()) {
      successor(grant,new PeriodicSlot.Checkpoint(scope,0,0,null,null,null));
      return new PeriodicGeneration(scope,1,0);
    }
    require(previous.path("finished").booleanValue() && !previous.has("revoked")
        && previous.path("periodic").booleanValue()
        && LotRuntime.checkpointProof(previous).equals(str(previous.at("/jobs/checkpoint"),"receipt")));
    var lot = previous.required("lot");
    var header = previous.at("/pages/0/position/snapshot");
    journal(previous);
    require(lot.required("scope").equals(grant.at("/lot/scope"))
        && lot.required("partitionKey").equals(grant.at("/lot/partitionKey")));
    var prior = new PeriodicSlot.Checkpoint(id(header,"scopeId"),LotFeed.position(header.required("generation")),
        LotFeed.position(lot.required("sequenceNo")),id(lot,"lotId"),id(lot,"ingestionRunId"),
        str(previous.required("outcome"),"outcomeHash"));
    successor(grant,prior);
    return new PeriodicGeneration(scope,prior.generation()+1,
        page(LotFeed.position(previous.required("basePage")),previous.required("pages").size()-1));
  }

  static PeriodicGeneration saved(JsonNode state) {
    return new PeriodicGeneration(id(state,"scopeId"),LotFeed.position(state.required("snapshotGeneration")),
        LotFeed.position(state.required("basePage")));
  }

  // Check also on restart, before the next operation, even when verify already has a receipt.
  static PeriodicGeneration journal(JsonNode state) {
    var assigned=saved(state);
    var lot=state.required("lot");
    require(state.path("periodic").booleanValue() && !state.has("revoked") && !state.has("reconciliationRequired")
        && str(state,"grantHash").matches("sha256:[0-9a-f]{64}")
        && PeriodicSlot.PARTITION.equals(str(lot,"partitionKey")));
    long sequence=LotFeed.position(lot.required("sequenceNo"));
    if(sequence==1){
      require(assigned.generation==1 && assigned.basePage==0 && !state.has("priorSnapshot")
          && lot.required("baseVisibleHash").isNull());
    }else{
      require(sequence>1 && assigned.generation>1 && assigned.basePage>0);
      str(state,"priorSnapshot");
      str(lot,"baseVisibleHash");
    }
    var pages=state.required("pages");
    require(pages.isArray() && state.required("rows").isArray() && state.required("handoffs").isArray());
    if(!state.at("/jobs/verify").has("receipt")){
      require(state.required("jobs").size()==1 && pages.isEmpty() && state.required("rows").isEmpty()
          && state.required("handoffs").isEmpty() && !state.has("bundle"));
      return assigned;
    }
    var bundle=state.required("bundle");
    require(state.path("vertical").booleanValue() && str(lot,"ingestionRunId").equals(str(state,"run"))
        && str(lot,"bundleHash").equals(str(state.at("/jobs/verify"),"receipt"))
        && bundle.required("bundleHash").equals(lot.required("bundleHash"))
        && bundle.required("scope").equals(lot.required("scope"))
        && bundle.at("/model/revision").equals(lot.required("revision")));
    int end=0;
    String cursor=null;
    boolean closed=false;
    // All periodic pages must compete for the same identities before preparation.
    for(int i=0;i<pages.size();i++){
      var page=pages.required(i);
      var snapshot=page.at("/position/snapshot");
      assigned.header(snapshot);
      boolean prepared=page.path("prepared").booleanValue();
      boolean last=i==pages.size()-1;
      require(page.required("closed").isBoolean() && page.required("blocked").isBoolean()
          && (last || !page.path("closed").booleanValue()));
      if(!page.path("closed").booleanValue()){
        var nextCursor=str(page,"next");
        cursor=nextCursor;
      }else{
        require(page.path("blocked").booleanValue() || page.required("next").isNull());
        closed=prepared;
      }
      require(str(state,"acquiredAt").equals(str(page.required("position"),"acquiredAt"))
          && snapshot.equals(pages.at("/0/position/snapshot"))
          && !str(snapshot,"snapshotId").equals(state.path("priorSnapshot").textValue()));
      page(assigned.basePage,i);
      int next=Math.toIntExact(LotFeed.position(page.required("end")));
      require(next>=end && next<=state.required("rows").size());
      for(int n=end;n<next;n++){
        var row=state.required("rows").required(n);
        if(row.isIntegralNumber()){
          require(row.longValue()==i && state.path("rowBlocks").has(Integer.toString(i)));
          continue;
        }
        require(LotFeed.position(row.required("ordinal"))==n && LotFeed.position(row.required("page"))==i
            && LotFeed.position(row.required("offset"))==n-end);
      }
      end=next;
    }
    require(end==state.required("rows").size() && closed==state.path("closed").booleanValue()
        && Objects.equals(cursor,state.path("cursor").textValue()));
    return assigned;
  }

  void bind(JsonNode state,JsonNode grant) {
    require(state.required("lot").equals(grant.required("lot")) && scopeId.equals(id(grant,"scopeId"))
        && generation==LotFeed.position(grant.required("snapshotGeneration"))
        && h(grant).equals(str(state,"grantHash")));
  }

  JsonNode receipt(JsonNode state,String proof) {
    var lot=state.required("lot");
    var head=PeriodicAssent.result(lot,str(state.required("outcome"),"outcomeHash"));
    return obj().put("schema","ouf.delta-position.v1").put("proof",proof)
        .put("scopeId",scopeId.toString()).put("page",page(basePage,state.required("pages").size()-1))
        .put("lotHash",h(lot)).put("grantHash",str(state,"grantHash")).put("basePage",basePage)
        .put("snapshotGeneration",generation).set("head",head);
  }

  void header(JsonNode snapshot) {
    require(scopeId.equals(id(snapshot,"scopeId")) && generation==LotFeed.position(snapshot.required("generation")));
    str(snapshot,"snapshotId");
  }

  static void verifyExclusions(JsonNode state,MappingPlan plan){
    for(var row:state.required("rows"))if(row.has("excluded")){
      // Replay the actual parser and group selection against the authenticated plan.
      var raw=Base64.getDecoder().decode(str(row,"raw"));
      var mapped=new LotCells(plan,Map.of()).read(raw,true);
      require(str(mapped,"excluded").equals(str(row,"excluded")) && str(mapped,"group").equals(str(row,"group"))
          && mapped.required("original").equals(row.required("original")));
    }
  }

  // Bind an empty position to the unique EXCLUDE rule and its source bytes, never to a fabricated event.
  static JsonNode exclusion(JsonNode state,JsonNode row) {
    require(state.path("periodic").booleanValue() && !row.has("block")
        && row.required("items").isArray() && row.required("items").isEmpty() && !row.has("contributions"));
    var raw=Base64.getDecoder().decode(str(row,"raw"));
    require(digest(raw).equals(str(row,"rawHash")));
    var item=LotSource.tree(raw);
    require("UPSERT".equals(str(item,"op")) && str(item,"id").equals(str(row,"rootId")));
    var original=row.required("original");
    JsonNode matched=null;
    for(var group:state.required("bundle").required("groups")){
      boolean matches=true;
      for(var test:group.required("when"))
        matches &= has(test.required("in"),original.at(str(test,"field")));
      if(matches){require(matched==null);matched=group;}
    }
    require(matched!=null && "EXCLUDE".equals(str(matched,"action"))
        && str(matched,"id").equals(str(row,"group")) && str(matched,"reason").equals(str(row,"excluded")));
    int relative=Math.toIntExact(LotFeed.position(row.required("page")));
    long offset=LotFeed.position(row.required("offset"));
    var pages=state.required("pages");
    long first=relative==0?0:LotFeed.position(pages.required(relative-1).required("end"));
    long ordinal=LotFeed.position(row.required("ordinal"));
    require(ordinal>=first && ordinal-first==offset && ordinal<LotFeed.position(pages.required(relative).required("end")));
    return obj().put("page",page(LotFeed.position(state.required("basePage")),relative)).put("offset",offset)
        .put("group",str(row,"group")).put("excluded",str(row,"excluded")).put("rawHash",str(row,"rawHash"));
  }

  static long page(long base, long relative) {
    require(base>=0 && relative>=0 && relative<PeriodicSlot.MAX-base);
    return base+relative+1;
  }

  static long delivery(long page,int index) {
    require(page>0 && page<=PeriodicSlot.MAX && index>=0 && index<1000);
    return Math.addExact(Math.multiplyExact(page,1024L),index);
  }
}
