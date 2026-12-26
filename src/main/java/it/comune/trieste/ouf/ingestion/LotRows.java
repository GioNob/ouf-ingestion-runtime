package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.time.DateTimeException;
import java.util.*;

/** Private API journal. One source position, irrespective of how many UDP contributions it generates. */
final class LotRows {
  private LotRows(){}
  static final String PREFIX="QUARANTINE_";
  private static final Set<String> INVALID_VALUES=Set.of("TYPE","ENUM","FORMAT","REQUIRED");

  static ObjectNode receive(JsonNode state,LotRuntime.Page page){
    var position=page.position();
    var saved=obj().put("page",state.required("pages").size()).put("start",state.required("rows").size())
        .put("next",page.next()).put("closed",page.closed()).put("actual",page.records().size())
        .put("declared",position.path("declared").asLong(page.records().size()));
    saved.set("position",position);
    var inputs=saved.putArray("inputs");
    var hashes=arr();
    for(var input:page.records()){
      var raw=input.original();
      String hash=digest(raw);
      hashes.add(hash);
      var entry=inputs.addObject().put("raw",Base64.getEncoder().encodeToString(raw)).put("rawHash",hash)
          .put("baseVerified",input.baseVerified()).put("schemaHash",input.schemaHash());
      if(!input.listChanges().isEmpty())entry.set("listChanges",JSON.valueToTree(input.listChanges()));
    }
    return saved.put("fingerprint",fingerprint(saved,hashes));
  }

  private static String fingerprint(JsonNode page,ArrayNode hashes){
    return h(arr().add(page.required("position")).add(page.required("page")).add(page.required("start"))
        .add(page.required("declared")).add(page.required("actual")).add(page.required("closed"))
        .add(page.required("next")).add(hashes));
  }

  static void register(ObjectNode state,ObjectNode page){
    state.set("incoming",page);
    state.put("readCount",Math.addExact(state.path("readCount").asLong(),page.required("actual").intValue()));
  }

  /** A rejected answer never becomes a page of the snapshot. Keep only non-content evidence on withdrawal. */
  static void interrupt(ObjectNode state,String reason,boolean restart){
    var pending=state.remove("incoming");
    // A revocation during a wait must not replace the only page evidence by an empty receipt.
    if(pending==null && state.path("pages").isEmpty())return;
    var history=state.withObject("/interrupted");
    long count=history.path("rows").asLong();
    var receipt=obj().put("reason",reason);
    var pages=receipt.putArray("pages");
    if(restart)for(var page:state.path("pages"))pages.add(summary(page));
    if(pending!=null)pages.add(summary(pending));
    for(var page:pages)count=Math.addExact(count,page.required("actual").longValue());
    if(pending!=null && pending.at("/position/unknownCount").asBoolean())
      history.put("unknownCounts",Math.incrementExact(history.path("unknownCounts").asLong()));
    history.put("rows",count).put("readings",Math.incrementExact(history.path("readings").asLong()));
    // Bounded metadata even during a prolonged outage. The journal binds the entire sequence.
    history.put("chain",h(arr().add(history.path("chain").asText("")).add(receipt)));
    history.set("last",receipt);
    if(restart){
      state.putArray("rows");
      state.putArray("pages");
      state.remove(List.of("cursor","seen","uncertainDelete"));
    }
  }

  private static JsonNode summary(JsonNode page){
    var receipt=obj();
    for(String name:List.of("page","start","fingerprint","declared","actual"))receipt.set(name,page.required(name));
    if(page.at("/position/sourceHash").isTextual())receipt.set("sourceHash",page.at("/position/sourceHash"));
    return receipt;
  }

  record Classification(ArrayNode rows,ObjectNode seen,String common){}
  static Classification classify(JsonNode state,MappingPlan plan){
    var page=state.required("incoming");
    int number=state.required("pages").size(),start=state.required("rows").size();
    require(page.required("page").intValue()==number && page.required("start").intValue()==start
        && page.required("inputs").size()==page.required("actual").intValue());
    var hashes=arr();
    var rows=arr();
    var seen=obj();
    var causes=new HashSet<String>();
    for(var input:page.required("inputs")){
      hashes.add(str(input,"rawHash"));
      var row=map(plan,page.required("position"),input);
      String reason=row.path("block").textValue();
      if(reason==null && !row.has("excluded")){
        // A proven withdrawal and a presence have distinct native identities.
        String root=(row.has("tombstone")?"delete:":"presence:")+h(row.required("rootId"));
        String key=row.path("keyHash").textValue();
        if(seen.has(root) || state.path("seen").has(root))reason="DUPLICATE_OBJECT";
        else if(key!=null && (seen.has(key) || state.path("seen").has(key)))reason="DUPLICATE_KEY";
        else{
          seen.put(root,true);
          if(key!=null)seen.put(key,true);
        }
      }
      if(reason!=null){
        row=obj().put("quarantine",reason);
        row.set("raw",input.required("raw"));
        row.set("rawHash",input.required("rawHash"));
      }
      causes.add(reason);
      rows.add(LotRuntime.stageRow(state.required("lot"),row,number,start,rows.size()));
    }
    require(fingerprint(page,hashes).equals(str(page,"fingerprint")));
    return new Classification(rows,seen,causes.size()==1?causes.iterator().next():null);
  }

  private static ObjectNode map(MappingPlan plan,JsonNode position,JsonNode input){
    byte[] raw=Base64.getDecoder().decode(input.required("raw").textValue());
    require(digest(raw).equals(str(input,"rawHash")));
    if(!input.required("baseVerified").booleanValue() || !str(plan.source,"schemaHash").equals(input.path("schemaHash").textValue()))
      return LotCells.blocked("INCOMPATIBLE_DRIFT");
    try{
      var item=LotSource.tree(raw);
      if(item==null || !item.isObject())return LotCells.blocked("MALFORMED_ROW");
      boolean delete="DELETE".equals(item.path("op").textValue());
      if(delete && !position.path("explicitDeletes").asBoolean())return LotCells.blocked("UNCERTAIN_DELETE");
      if(!LotSource.usableId(item))return LotCells.blocked(delete?"UNCERTAIN_DELETE":"UNUSABLE_IDENTITY");
      try{LotSource.validate(item,position.at("/snapshot/revisionFromTime").asBoolean());}
      catch(IllegalArgumentException|DateTimeException|ArithmeticException bad){
        return LotCells.blocked(delete?"UNCERTAIN_DELETE":"MALFORMED_ROW");
      }
    }catch(IllegalArgumentException malformed){return LotCells.blocked("MALFORMED_ROW");}
    var changes=new HashMap<String,String>();
    input.path("listChanges").fields().forEachRemaining(e->changes.put(e.getKey(),e.getValue().textValue()));
    var row=new LotCells(plan,changes).read(raw,true,position.path("acquiredAt").textValue());
    if(row.has("block") || row.has("excluded"))return row;
    if(!row.path("cardinality").asBoolean(true))return LotCells.blocked("INVALID_CARDINALITY");
    for(var cell:row.path("cells"))for(var warning:cell.path("warnings")){
      // A governed pending code is a valid observation under VALUE_MAP_V2.
      if("ENUM".equals(warning.asText()) && cell.has("review"))continue;
      if(INVALID_VALUES.contains(warning.asText()))return LotCells.blocked("INVALID_"+warning.asText());
    }
    return row;
  }

  /** Do not infer completion from an ACK or count multiple handoffs as multiple rows. */
  static String result(JsonNode state,JsonNode row){
    if(row.has("quarantine"))return "QUARANTINED";
    if(row.has("excluded"))return "EXCLUDED";
    if(row.path("items").isEmpty() || row.path("items").size()!=row.path("contributions").size())return "PENDING";
    String result="CONCLUDED";
    for(var index:row.required("items")){
      var decision=state.path("jobs").path("item-"+index.intValue()).path("definitive");
      if(!decision.has("outcome"))return "PENDING";
      String outcome=str(decision,"outcome");
      if("CONFLICT".equals(outcome) || "SUPERSEDED".equals(outcome) && !"CONFLICT".equals(result))result=outcome;
    }
    return result;
  }

  record Count(long read,long concluded,long excluded,long quarantined,long pending,long interrupted){}
  static Count count(JsonNode state){
    long read=state.path("readCount").asLong(),interrupted=state.at("/interrupted/rows").asLong();
    long concluded=0,excluded=0,quarantined=0,pending=state.at("/incoming/actual").asLong();
    for(var row:state.path("rows"))switch(result(state,row)){
      case "EXCLUDED" -> excluded++;
      case "QUARANTINED","CONFLICT" -> quarantined++;
      case "PENDING" -> pending++;
      default -> concluded++;
    }
    require(read==concluded+excluded+quarantined+pending+interrupted);
    return new Count(read,concluded,excluded,quarantined,pending,interrupted);
  }

  static String classification(JsonNode rows,int start,int end){
    var positions=arr();
    for(int i=start;i<end;i++){
      var row=rows.required(i);
      if(row.has("quarantine") || row.has("excluded"))
        positions.add(arr().add(row.required("ordinal")).add(row.required("rawHash"))
            .add(row.get("quarantine")).add(row.get("excluded")));
    }
    return h(positions);
  }

  /** Bind the ordered input digests, including positions without a handoff, to the checkpoint. */
  static JsonNode prove(JsonNode state){
    var count=count(state);
    require(!state.has("incoming") && count.pending()==0);
    int ordinal=0,number=0;
    var reasons=new TreeMap<String,Integer>();
    for(var page:state.required("pages")){
      int start=ordinal;
      require(page.required("page").intValue()==number && page.required("start").intValue()==start
          && page.required("declared").longValue()==page.required("actual").intValue()
          && page.required("end").intValue()-start==page.required("actual").intValue());
      var hashes=arr();
      for(;ordinal<page.required("end").intValue();ordinal++){
        var row=state.required("rows").required(ordinal);
        require(row.required("page").intValue()==number && row.required("offset").intValue()==ordinal-start);
        hashes.add(str(row,"rawHash"));
        if(row.has("quarantine")){
          require(!row.has("excluded") && row.required("items").isEmpty() && !row.has("contributions")
              && digest(Base64.getDecoder().decode(row.required("raw").textValue())).equals(str(row,"rawHash")));
          reasons.merge(PREFIX+str(row,"quarantine"),1,Integer::sum);
        }else if(row.has("excluded"))reasons.merge(str(row,"excluded"),1,Integer::sum);
      }
      require(fingerprint(page,hashes).equals(str(page,"fingerprint"))
          && classification(state.required("rows"),start,ordinal).equals(str(page,"classification")));
      number++;
    }
    var outcome=state.required("outcome");
    require(ordinal==state.required("rows").size() && ordinal==outcome.required("rows").intValue()
        && ordinal==outcome.required("represented").intValue()+reasons.values().stream().mapToInt(Integer::intValue).sum());
    for(var entry:outcome.required("excluded"))
      require(Objects.equals(reasons.remove(str(entry,"reason")),entry.required("count").intValue()));
    require(reasons.isEmpty());
    JsonNode counts=JSON.valueToTree(count);
    return arr().add(counts).add(state.get("interrupted"));
  }
}
