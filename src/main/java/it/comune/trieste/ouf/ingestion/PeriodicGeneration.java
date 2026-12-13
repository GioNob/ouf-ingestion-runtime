package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;

import com.fasterxml.jackson.databind.JsonNode;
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
    saved(previous).header(header);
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

  static long page(long base, long relative) {
    require(base>=0 && relative>=0 && relative<PeriodicSlot.MAX-base);
    return base+relative+1;
  }

  static long delivery(long page,int index) {
    require(page>0 && page<=PeriodicSlot.MAX && index>=0 && index<1000);
    return Math.addExact(Math.multiplyExact(page,1024L),index);
  }
}
