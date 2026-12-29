package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.ingestion.AcquisitionEvidenceService.Evidence;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.Semaphore;

/** Read the committed journal only. CSV runs have no ing_run, BULK retains groups instead of envelopes. */
final class AcquisitionLotEvidence {
  private record Key(String tenant,String source,String run){}
  private record Location(LotLog.Stamp stamp,Key key){}
  private final Path directory;
  private final long limit;
  private final Semaphore reader=new Semaphore(1);
  private LotJournal journal;
  // Only locations, never rows or decisions. A changed head invalidates its location.
  private final Map<Path,Location> locations=new HashMap<>();

  AcquisitionLotEvidence(Path directory,long limit){
    this.directory=directory;
    this.limit=limit;
  }

  Evidence read(AcquisitionEvidenceApi.Query q,String tenant,Evidence db){
    if(!reader.tryAcquire())throw new LotRuntime.Transient(null);
    try{
      if(journal==null)journal=new LotJournal(directory,limit);
      Key key=new Key(tenant,q.sourceId(),q.runId().toString());
      long until=System.nanoTime()+3_000_000_000L;
      boolean unavailable=false;
      String partition=db==null?journal.csvPartition(tenant,q.sourceId()):null;
      if(db!=null && db.run().get("lot_id")!=null)
        partition=h(arr().add(tenant).add(q.sourceId()).add((String)db.run().get("_type"))
            .add((String)db.run().get("_partition"))).substring(7);
      String pattern=partition==null?"*.{lot,history}":partition+"{.lot,-*.history}";
      try(var files=Files.newDirectoryStream(directory,pattern)){
        for(Path file:files){
          if(System.nanoTime()>until)throw new LotRuntime.Transient(null);
          String name=file.getFileName().toString();
          if(!name.matches("[0-9a-f]{64}([.]lot|-[0-9a-f]{64}[.]history)"))continue;
          try{
            var stamp=LotLog.stamp(file);
            var known=locations.get(file);
            if(known!=null && stamp.equals(known.stamp) && !key.equals(known.key))continue;
            var state=journal.snapshot(file,until);
            if(!stamp.equals(LotLog.stamp(file)))throw new IOException();
            if(state.isEmpty())continue;
            var lot=state.required("lot");
            var scope=lot.required("scope");
            var found=new Key(str(scope,"tenant"),str(scope,"sourceId"),str(lot,"ingestionRunId"));
            locations.put(file,new Location(stamp,found));
            if(!found.equals(key))continue;
            if(db!=null && db.run().get("lot_id")!=null)
              require(str(lot,"lotId").equals(db.run().get("lot_id").toString()));
            return project(q,state,db);
          }catch(LotRuntime.Transient paused){throw paused;}
          catch(IOException|RuntimeException damaged){unavailable=true;}
        }
      }
      if(unavailable || partition!=null && Files.notExists(directory.resolve(partition+".lot"))
          && Files.exists(directory.resolve(partition+".lot.log")))throw new LotRuntime.Transient(null);
      return db;
    }catch(IOException|RuntimeException unavailable){
      throw new LotRuntime.Transient(null);
    }finally{reader.release();}
  }

  private static Evidence project(AcquisitionEvidenceApi.Query q,ObjectNode state,Evidence db){
    var lot=state.required("lot");
    var outcome=state.path("outcome");
    var run=db==null?new LinkedHashMap<String,Object>():new LinkedHashMap<>(db.run());
    var counts=db==null?new LinkedHashMap<String,Object>():new LinkedHashMap<>(db.counts());
    var notice=LotNotice.of(state);
    boolean bulk=LotBulkRuntime.TRANSPORT.equals(state.path("transport").textValue());
    boolean withdrawn=LotLog.withdrawn(state);
    String status=withdrawn?"WITHDRAWN":state.path("revoked").asBoolean()?"REVOKED":
        state.has("csvStopped")?"STOPPED":state.has("hold")?"HELD":
        state.has("reconciliationRequired")?"RECONCILIATION_REQUIRED":
        "BLOCKED".equals(outcome.path("status").textValue())?"BLOCKED":
        state.path("finished").asBoolean()?"FINISHED":str(notice,"state");
    run.put("run_id",q.runId());
    run.put("source_id",q.sourceId());
    run.put("lot_id",UUID.fromString(str(lot,"lotId")));
    run.put("lot_state",status);
    run.putIfAbsent("state",status);
    run.putIfAbsent("mode",bulk?"CSV_BULK":state.path("vertical").asBoolean()?"VERTICAL":"CSV");
    run.put("read_only_snapshot",true);
    run.put("checkpoint_prefix",state.path("prefix").asLong());
    run.put("uncertain_delete",state.has("uncertainDelete"));
    boolean v3=state.at("/bundle/include").valueStream().anyMatch(leaf->CodelistV2.third(leaf.path("codelist")));
    run.put("codelist_version",v3?3:state.path("codelistV2").asBoolean()?2:state.path("journalVersion").asInt()==2?1:0);
    counts.put("blocked_rows",state.path("rows").valueStream().filter(r->r.has("block")).count());
    if(notice.has("nextAttemptAt"))run.put("next_attempt_at",str(notice,"nextAttemptAt"));
    if(notice.has("reason"))for(var reason:LotFailure.Reason.values())
      if(reason.name().equals(notice.path("reason").textValue()))run.put("lot_reason",reason.name());
    hash(run,"lot_bundle_hash",lot.path("bundleHash"));
    hash(run,"lot_outcome_hash",outcome.path("outcomeHash"));
    hash(run,"managed_content_hash",state.at(bulk?"/fileProof/fileHash":"/pages/0/position/fileProof/fileHash"));
    for(String name:List.of("rows","represented","duplicateRows","handoffCount"))
      if(outcome.has(name))counts.put(name,outcome.path(name).asLong());
    if(state.has("csvRelations"))counts.put("held_relations",LotFeed.position(state.at("/csvRelations/held")));
    boolean csv=bulk || state.has("csvRelations") || "CSV".equals(state.at("/bundle/source/mode").textValue());
    var labels=state.at(bulk?"/csvLabels":"/pages/0/position/labels");
    if(csv && outcome.has("excluded")){
      long held=0;
      for(var category:outcome.required("excluded"))
        if(CsvKeys.held(str(category,"reason")))held+=LotFeed.position(category.required("count"));
      counts.put("held_rows",held);
    }
    if(v3 && outcome.has("measures"))for(String name:List.of("positive","negative","doubt","missing")){
      long total=outcome.path("measures").valueStream().mapToLong(m->m.at("/summary/rows/"+name).asLong()).sum();
      counts.put("codelist_"+name,total);
    }
    if(outcome.has("pendingSummary")){
      counts.put("pending_codes",outcome.at("/pendingSummary/codes").asLong());
      counts.put("pending_occurrences",outcome.at("/pendingSummary/occurrences").asLong());
    }
    if(outcome.has("heldRows")){
      counts.put("held_rows",outcome.at("/heldRows/rows").asLong());
      counts.put("held_without_id",outcome.at("/heldRows/withoutId").asLong());
      run.put("held_index_complete",outcome.at("/heldRows/complete").asBoolean());
    }
    if(state.has("readCount") && state.path("vertical").asBoolean()){
      var rows=LotRows.count(state);
      counts.put("rows_read",rows.read());
      counts.put("rows_concluded",rows.concluded());
      counts.put("rows_quarantined",rows.quarantined());
      counts.put("rows_excluded",rows.excluded());
      counts.put("rows_pending",rows.pending());
      counts.put("rows_interrupted",rows.interrupted());
    }
    var parts=db==null?new ArrayList<Map<String,Object>>():new ArrayList<>(db.partitions());
    boolean truncated=db!=null && db.truncated();
    if(bulk){
      long received=0,rejected=0;
      // Old journals have only the included columns. Keep their partition
      // projection, but do not use that weaker evidence for file-wide counts.
      var partitionLabels=labels;
      if(labels.isMissingNode()){
        var columns=arr();
        for(var leaf:state.at("/bundle/include"))columns.addObject().set("labelId",leaf.path("dataAccessLabel"));
        partitionLabels=columns;
      }
      for(var group:state.path("groups")){
        boolean promoted="PROMOTED".equals(group.path("receipt").textValue());
        if(group.has("receipt")&&!promoted)received++;
        rejected+=group.path("rejected").asLong();
        if(parts.size()==100){truncated=true;continue;}
        var part=new LinkedHashMap<String,Object>();
        part.put("_labels",partitionLabels);
        part.put("elements",group.path("elements").asLong());
        part.put("rejected",group.path("rejected").asLong());
        part.put("promotion_observed",promoted);
        hash(part,"items_hash",group.path("itemsHash"));
        AcquisitionEvidenceService.receipt(part,promoted?null:group.path("receipt").textValue());
        parts.add(part);
      }
      counts.put("groups",state.path("groups").size());
      counts.put("groups_received",received);
      counts.put("elements_rejected",rejected);
    }
    var messages=state.path("handoffs");
    counts.put("lot_handoffs",messages.size());
    counts.put("tombstones",messages.valueStream().filter(msg->"TOMBSTONE".equals(msg.at("/payload/operation").textValue())).count());
    if(!state.path("vertical").asBoolean() && !bulk){
      counts.put("rows_read",state.path("rows").size());
      counts.put("rows_pending",Math.max(0,state.path("rows").size()-state.path("prefix").asInt()));
    }
    if(db==null){
      counts.put("lineage_records",messages.size());
      counts.put("handoffs",outcome.path("handoffCount").asInt(messages.size()));
    }
    // UUID.compareTo is signed. Canonical strings have the same ordering as PostgreSQL uuid.
    var page=new TreeMap<String,Integer>();
    for(int i=0;i<messages.size();i++){
      String id=str(messages.get(i).required("item"),"lineageId");
      if(q.afterLineageId()!=null && id.compareTo(q.afterLineageId().toString())<=0)continue;
      require(page.put(id,i)==null);
      if(page.size()>q.limit()+1)page.pollLastEntry();
    }
    var items=new ArrayList<Map<String,Object>>();
    for(int i:page.values())items.add(item(state,i));
    return new Evidence(run,counts,items,parts,truncated,csv?labels:null);
  }

  private static void hash(Map<String,Object> result,String field,JsonNode value){
    if(value.isTextual() && value.textValue().matches("sha256:[0-9a-f]{64}"))result.put(field,value.textValue());
  }

  private static Map<String,Object> item(JsonNode state,int i){
    var message=state.path("handoffs").required(i);
    var payload=message.required("payload");
    var item=message.required("item");
    var job=state.path("jobs").required("item-"+i);
    var lot=state.required("lot");
    require(lot.equals(message.get("lot")) && str(item,"payloadHash").equals(h(payload))
        && str(lot,"ingestionRunId").equals(str(payload,"ingestionRunId"))
        && lot.at("/scope/sourceId").equals(payload.at("/sourceIdentity/sourceId"))
        && str(item,"lineageId").equals(str(payload,"lineageId"))
        && str(item,"handoffId").equals(str(payload,"handoffId")));
    var row=new LinkedHashMap<String,Object>();
    row.put("_labels",payload.get("dataAccessLabels"));
    row.put("lineage_id",UUID.fromString(str(item,"lineageId")));
    row.put("handoff_id",str(item,"handoffId"));
    row.put("payload_run_matches",true);
    row.put("payload_handoff_matches",true);
    row.put("payload_lineage_matches",true);
    row.put("payload_source_matches",true);
    String operation=payload.path("operation").asText("");
    if(Set.of("UPSERT","TOMBSTONE").contains(operation))row.put("operation",operation);
    row.put("handoff_state",job.has("receipt")?"ACKED":job.has("stop")?"STOPPED":
        "ANNOUNCED".equals(job.path("delivery").textValue())?"ANNOUNCED":job.has("reason")?"WAITING":"PENDING");
    row.put("downstream_receipt_ref",job.path("receipt").textValue());
    if(job.has("ackMs"))row.put("acked_at",java.time.Instant.ofEpochMilli(job.path("ackMs").asLong()).toString());
    hash(row,"raw_hash",state.path("rows").path(payload.at("/lotOccurrence/ordinal").asInt(-1)).path("rawHash"));
    hash(row,"output_hash",payload.path("contentHash"));
    row.put("code_resolutions",payload.path("codeResolutions").size());
    String decision=job.at("/definitive/outcome").asText("");
    if(Set.of("APPLIED","DUPLICATE","DUPLICATE_REPUBLISHED","SUPERSEDED","RETIRED","REACTIVATED","SEEN",
        "CONFLICT","REVISION_ADVANCED").contains(decision))row.put("delivery_outcome",decision);
    var properties=payload.path("canonicalPayload").properties().stream().sorted(Map.Entry.comparingByKey()).limit(201)
        .map(p->Map.of("propertyIri",p.getKey(),"valueState",valueState(p.getValue()))).toList();
    row.put("_properties",properties);
    return row;
  }

  private static String valueState(JsonNode value){
    if(value.isNull())return "NULL";
    if(value.isTextual() && value.textValue().isBlank())return value.textValue().isEmpty()?"EMPTY_STRING":"WHITESPACE_ONLY";
    return "VALUE";
  }
}
