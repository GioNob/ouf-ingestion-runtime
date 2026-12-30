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
    if(state.path("periodic").asBoolean() && inputs.size()>=16)saved.set("inputs",LotRowBlocks.pack(inputs));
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
    if(pending!=null || !state.path("pages").isEmpty())record(state,pending,reason,restart);
    if(restart){
      state.putArray("rows");
      state.remove("rowBlocks");
      state.putArray("pages");
      state.remove(List.of("cursor","uncertainDelete"));
    }
  }

  private static void record(ObjectNode state,JsonNode pending,String reason,boolean restart){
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
  }

  private static JsonNode summary(JsonNode page){
    var receipt=obj();
    for(String name:List.of("page","start","fingerprint","declared","actual"))receipt.set(name,page.required(name));
    if(page.at("/position/sourceHash").isTextual())receipt.set("sourceHash",page.at("/position/sourceHash"));
    return receipt;
  }

  /** @param earlier rows of the pages already received that this page has put in doubt
   * @param common a common fault or an unusable snapshot, to be read again
   * @param content what the page brought, whatever the time of the reading */
  record Classification(ArrayNode rows,Map<Integer,ObjectNode> earlier,String common,String content){}
  static Classification classify(JsonNode state,MappingPlan plan){
    var page=state.required("incoming");
    var inputs=LotRowBlocks.unpack(page.required("inputs"));
    int number=state.required("pages").size(),start=state.required("rows").size();
    require(page.required("page").intValue()==number && page.required("start").intValue()==start
        && inputs.size()==page.required("actual").intValue());
    var hashes=arr();
    var rows=arr();
    for(var input:inputs){
      hashes.add(str(input,"rawHash"));
      var row=map(plan,page.required("position"),input);
      if(row.has("block")){
        row=obj().put("quarantine",str(row,"block"));
        row.set("raw",input.required("raw"));
        row.set("rawHash",input.required("rawHash"));
      }
      rows.add(LotRuntime.stageRow(state.required("lot"),row,number,start,rows.size()));
    }
    require(fingerprint(page,hashes).equals(str(page,"fingerprint")));
    var earlier=new Repeats(state,rows,start,page.at("/position/snapshot/revisionFromTime").asBoolean(),
        page.required("closed").booleanValue()).settle();
    var causes=new HashSet<String>();
    for(var row:rows)causes.add(row.path("quarantine").textValue());
    String common=causes.size()==1?causes.iterator().next():null;
    // Different faults can also leave the entire snapshot without a single usable row.
    if(common==null && page.path("closed").asBoolean() && !causes.contains(null) && start+rows.size()>0
        && !usable(state,earlier))common="UNUSABLE";
    return new Classification(rows,earlier,common,h(hashes));
  }

  /** A usable row of the lot shows that the source answers as agreed. */
  static boolean usable(JsonNode state,Map<Integer,ObjectNode> earlier){
    for(var row:state.required("rows"))
      if(row.isObject() && !row.has("quarantine") && !earlier.containsKey(row.required("ordinal").intValue()))return true;
    return false;
  }

  /**
   * The same object more than once in a reading. The highest revision of the source is the current one, as in UDP.
   * Equal contents are one row. Different contents of the same revision, or two objects with one key, have no
   * right answer here: none of them is used, whatever their order. A withdrawal has nothing to choose from.
   */
  private static final class Repeats {
    private static final String KEY="key:",RIVALS="rivals";
    private final JsonNode state;
    private final ArrayNode rows;
    private final int start;
    private final boolean fromTime,periodic,closed;
    private final Map<Integer,ObjectNode> earlier=new TreeMap<>();
    Repeats(JsonNode state,ArrayNode rows,int start,boolean fromTime,boolean closed){
      this.state=state;this.rows=rows;this.start=start;this.fromTime=fromTime;this.closed=closed;
      periodic=state.path("periodic").asBoolean();
    }

    Map<Integer,ObjectNode> settle(){
      objects();
      // A later page can still withdraw or replace an object that has the same key: only the end can tell the rivals.
      if(periodic && closed)keys();
      return earlier;
    }
    private void objects(){
      var groups=new LinkedHashMap<String,List<Integer>>();
      for(var row:rows)for(String name:names(row))groups.putIfAbsent(name,new ArrayList<>());
      if(groups.isEmpty())return;
      // Every page looks at all the rows before it: most of them are passed over without building a name.
      var wanted=new HashSet<String>();
      for(String name:groups.keySet())wanted.add(name.substring(name.indexOf(':')+1));
      for(var row:state.required("rows"))
        if(row.has(RIVALS) || wanted.contains(row.path("rootId").textValue()) || wanted.contains(row.path("keyHash").textValue()))
          collect(groups,row);
      for(var row:rows)collect(groups,row);
      groups.forEach((name,all)->{if(all.size()>1 && !name.startsWith(KEY))object(name,all);});
      groups.forEach((name,all)->{if(all.size()>1 && name.startsWith(KEY))key(name,all);});
    }
    /** Every object has one live row by now, so two live rows with one key are two objects. */
    private void keys(){
      var owners=new HashMap<String,List<Integer>>();
      int end=start+rows.size();
      for(int i=0;i<end;i++){
        var row=row(i);
        if(row.has("keyHash") && !row.has("quarantine") && !row.has("excluded"))
          owners.computeIfAbsent(str(row,"keyHash"),name->new ArrayList<>(1)).add(i);
      }
      for(var all:owners.values())if(all.size()>1)
        for(int i:all)isolate(i,"DUPLICATE_KEY",List.of("object:"+str(row(i),"rootId"),KEY+str(row(i),"keyHash")));
    }
    private void collect(Map<String,List<Integer>> groups,JsonNode row){
      for(String name:names(row)){
        var all=groups.get(name);
        if(all!=null)all.add(row.required("ordinal").intValue());
      }
    }
    /** The object first, then its key. A row set aside for a repetition still counts for the next ones. */
    private List<String> names(JsonNode row){
      if(row.has(RIVALS)){
        var names=new ArrayList<String>();
        for(var name:row.path(RIVALS))names.add(name.textValue());
        return names;
      }
      if(row.has("quarantine") || row.has("excluded"))return List.of();
      String object=(periodic?"object:":row.has("tombstone")?"delete:":"presence:")+str(row,"rootId");
      return row.has("keyHash") && !periodic?List.of(object,KEY+str(row,"keyHash")):List.of(object);
    }
    private JsonNode row(int ordinal){
      if(ordinal>=start)return rows.required(ordinal-start);
      var changed=earlier.get(ordinal);
      return changed!=null?changed:state.required("rows").required(ordinal);
    }
    private boolean live(int ordinal){return !row(ordinal).has("quarantine");}
    /** Without a whole copy the previous pages have already left for the lake. */
    private boolean sent(int ordinal){
      return ordinal<start && state.required("pages").required(row(ordinal).required("page").intValue()).path("prepared").asBoolean();
    }

    private void object(String name,List<Integer> all){
      var sent=all.stream().filter(i->live(i) && sent(i)).findFirst();
      var versions=new HashMap<Integer,String>();
      long latest=0;
      var current=new ArrayList<Integer>();
      for(int i:all){
        var item=LotSource.tree(Base64.getDecoder().decode(str(row(i),"raw")));
        long revision=LotSource.revision(item,fromTime);
        versions.put(i,VerticalSourceAdapter.itemDigest(item));
        if(revision>latest){latest=revision;current.clear();}
        if(revision==latest)current.add(i);
      }
      boolean withdrawal=current.stream().allMatch(i->"DELETE".equals(Held.original(row(i)).path("op").asText()));
      boolean same=withdrawal || current.stream().map(versions::get).distinct().count()==1;
      Integer kept=sent.orElse(!same?null:current.stream().filter(this::live).findFirst().orElse(null));
      for(int i:all){
        if(!live(i) || Objects.equals(i,kept))continue;
        // A withdrawal already sent and another one say the same thing. A doubt would keep the object for ever.
        String reason=kept!=null && (versions.get(i).equals(versions.get(kept)) || withdrawal && !sent.isEmpty())?"DUPLICATE_OBJECT"
            :sent.isEmpty() && !current.contains(i)?"OLDER_OBJECT":same && sent.isEmpty()?"DUPLICATE_OBJECT":"CONFLICTING_OBJECT";
        isolate(i,reason,List.of(name));
      }
    }

    private void key(String name,List<Integer> all){
      var named=all.stream().filter(i->names(row(i)).contains(name)).toList();
      if(named.stream().map(i->names(row(i)).getFirst()).distinct().count()<2)return;
      for(int i:named)if(live(i) && !sent(i))isolate(i,"DUPLICATE_KEY",names(row(i)));
    }

    private void isolate(int ordinal,String reason,List<String> names){
      var row=row(ordinal);
      var aside=obj().put("quarantine",reason);
      for(String field:List.of("raw","rawHash","ordinal","page","offset","traceId","items"))aside.set(field,row.required(field));
      aside.set(RIVALS,JSON.valueToTree(names));
      if(ordinal<start)earlier.put(ordinal,aside);
      else rows.set(ordinal-start,aside);
    }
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
    if(row.isIntegralNumber() || row.has("quarantine"))return "QUARANTINED";
    if(row.has("excluded"))return "EXCLUDED";
    if(row.path("items").isEmpty() || row.path("items").size()!=row.path("contributions").size())return "PENDING";
    String result="CONCLUDED";
    for(var index:row.required("items")){
      var decision=state.path("jobs").path("item-"+index.intValue()).path("definitive");
      if(!decision.has("outcome"))return "PENDING";
      String outcome=str(decision,"outcome");
      if("CONFLICT".equals(outcome) || LotFeed.undecided(decision))result="CONFLICT";
      else if("SUPERSEDED".equals(outcome) && !"CONFLICT".equals(result))result=outcome;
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

  /** Resolve the deliverable identities first. Ordinary holds need only a bounded sorted prefix. */
  static final class Held {
    private static final int MAX_IDS=10_000;
    private final JsonNode scope;
    private final boolean fromTime;
    private enum Decision { UNRESOLVED, EXCLUDED, PRESENT, DELETED, WITHDRAWN }
    private static final class Identity {
      Decision decision=Decision.UNRESOLVED;
      boolean olderPresence;
      long deletion,hold;
      void older(){
        olderPresence=true;
        if(decision==Decision.DELETED)decision=Decision.WITHDRAWN;
      }
      void delete(long revision){
        deletion=Math.max(deletion,revision);
        // A valid older presence and the winning tombstone settle the order even if a later row is bad.
        decision=olderPresence?Decision.WITHDRAWN:Decision.DELETED;
      }
    }
    private final Map<String,Identity> decisions=new HashMap<>();
    private final TreeMap<String,Long> others=new TreeMap<>();
    private boolean indexed;
    private int rows,withoutId;

    Held(JsonNode scope,boolean fromTime){this.scope=scope;this.fromTime=fromTime;}

    void index(JsonNode positions){
      for(var row:positions)if(row.isObject())decide(row);
      indexed=true;
    }

    private void decide(JsonNode row){
      if(row.has("quarantine")){
        if("OLDER_OBJECT".equals(str(row,"quarantine"))){
          var item=original(row);
          if("UPSERT".equals(str(item,"op")))decisions.computeIfAbsent(str(item,"id"),k->new Identity()).older();
        }
        return;
      }
      String id=row.path("rootId").textValue();
      if(id==null)return;
      var identity=decisions.computeIfAbsent(id,k->new Identity());
      if(!others.isEmpty()){
        Long prior=others.remove(fingerprint(id));
        if(prior!=null)identity.hold=Math.max(identity.hold,prior);
      }
      if(row.has("tombstone"))identity.delete(LotSource.revision(original(row),fromTime));
      else if(!row.has("excluded"))identity.decision=Decision.PRESENT;
      else if(identity.decision==Decision.UNRESOLVED)identity.decision=Decision.EXCLUDED;
    }

    void add(JsonNode row){
      if(!indexed)decide(row);
      if(!row.has("quarantine"))return;
      String reason=str(row,"quarantine");
      if("DUPLICATE_OBJECT".equals(reason) || "OLDER_OBJECT".equals(reason))return;
      rows++;
      JsonNode item;
      try{item=original(row);}
      catch(IllegalArgumentException unreadable){withoutId++;return;}
      if(item==null || !item.isObject() || !LotSource.usableId(item)){withoutId++;return;}
      // Unknown order wins over every known revision, including a deletion at Long.MAX_VALUE.
      long revision=Long.MAX_VALUE;
      try{
        long value=fromTime?LotSource.revision(item,true):item.has("revision")?LotFeed.position(item.get("revision")):0;
        if(value>0)revision=value;
      }catch(IllegalArgumentException|DateTimeException|ArithmeticException unknown){ /* keep */ }
      String id=str(item,"id");
      var identity=decisions.get(id);
      if(identity==null)ordinary(fingerprint(id),revision);
      else identity.hold=Math.max(identity.hold,revision);
    }

    private void ordinary(String hash,long revision){
      others.merge(hash,revision,Math::max);
      if(others.size()>MAX_IDS+1)others.pollLastEntry();
    }

    private static JsonNode original(JsonNode row){
      return LotSource.tree(Base64.getDecoder().decode(row.required("raw").textValue()));
    }
    String fingerprint(String id){
      return h(arr().add(str(scope,"tenant")).add(str(scope,"sourceId")).add(str(scope,"typeCode")).add(id));
    }

    // Keep at most one extra candidate per priority, enough to detect truncation.
    private static void offer(TreeSet<String> candidates,String hash){
      candidates.add(hash);
      if(candidates.size()>MAX_IDS+1)candidates.pollLast();
    }

    private ObjectNode minimum(boolean complete){
      var result=obj().put("contract","ouf.held-rows.v1").put("rows",rows).put("withoutId",withoutId).put("complete",complete);
      result.putArray("ids");
      result.putArray("excludedIds");
      return result;
    }

    boolean fitsMinimum(ObjectNode outcome,int limit){
      var wire=shallow(outcome);
      wire.put("outcomeHash","sha256:"+"0".repeat(64));
      wire.set("heldRows",minimum(false));
      return canonical(wire).length<=limit;
    }

    /** Size the canonical wire document, including the final fixed-width hash and both array delimiters. */
    ObjectNode render(JsonNode outcome,int limit){
      var priority=new TreeSet<String>();
      decisions.forEach((id,value)->{
        if(value.decision==Decision.DELETED && value.hold>=value.deletion)offer(priority,fingerprint(id));
        if((value.decision==Decision.EXCLUDED || value.decision==Decision.UNRESOLVED) && value.hold>0)
          ordinary(fingerprint(id),value.hold);
      });
      var result=minimum(true);
      var ids=result.withArray("ids");
      var exceptions=result.withArray("excludedIds");
      var wire=shallow(outcome);
      wire.put("outcomeHash","sha256:"+"0".repeat(64));
      wire.set("heldRows",result.put("complete",true));
      int remaining=limit-canonical(wire).length;
      int count=priority.size()+others.size();
      boolean complete=rows<100_000 && count<=MAX_IDS && bytes(count)<=remaining;
      var rules=new TreeSet<String>();
      if(!complete || withoutId>0){
        decisions.forEach((id,value)->{
          if(value.decision==Decision.EXCLUDED && value.hold==0)offer(rules,fingerprint(id));
        });
        complete &= count+rules.size()<=MAX_IDS && bytes(count)+bytes(rules.size())<=remaining;
      }
      if(!complete){
        result.put("complete",false);
        remaining--; // false takes one more byte
      }
      var chosen=new TreeSet<String>();
      var budget=new Budget(remaining);
      for(String hash:priority){
        if(!budget.take(chosen.isEmpty()))break;
        chosen.add(hash);
      }
      for(String hash:rules){
        if(!budget.take(exceptions.isEmpty()))break;
        exceptions.add(hash);
      }
      for(String hash:others.keySet()){
        if(!budget.take(chosen.isEmpty()))break;
        chosen.add(hash);
      }
      chosen.forEach(ids::add);
      return result;
    }
    // A quoted digest is 73 ASCII bytes. Only subsequent entries need a comma.
    private static int bytes(int size){return size==0?0:74*size-1;}
    private static final class Budget {
      int remaining,slots=MAX_IDS;
      Budget(int remaining){this.remaining=remaining;}
      boolean take(boolean first){
        int cost=first?73:74;
        if(slots==0 || remaining<cost)return false;
        slots--;
        remaining-=cost;
        return true;
      }
    }
  }

  /** Bind the ordered input digests, including positions without a handoff, to the checkpoint. */
  static JsonNode prove(JsonNode state){
    var count=count(state);
    require(!state.has("incoming") && count.pending()==0);
    int ordinal=0,number=0;
    var reasons=new TreeMap<String,Integer>();
    var held=new Held(state.at("/lot/scope"),state.at("/pages/0/position/snapshot/revisionFromTime").asBoolean());
    held.index(state.required("rows"));
    for(var page:state.required("pages")){
      int start=ordinal;
      require(page.required("page").intValue()==number && page.required("start").intValue()==start
          && page.required("declared").longValue()==page.required("actual").intValue()
          && page.required("end").intValue()-start==page.required("actual").intValue());
      var hashes=arr();
      var pageRows=LotRowBlocks.page(state,page);
      for(;ordinal<page.required("end").intValue();ordinal++){
        var row=pageRows.required(ordinal-start);
        require(row.required("page").intValue()==number && row.required("offset").intValue()==ordinal-start);
        hashes.add(str(row,"rawHash"));
        held.add(row);
        if(row.has("quarantine")){
          require(!row.has("excluded") && row.required("items").isEmpty() && !row.has("contributions")
              && digest(Base64.getDecoder().decode(row.required("raw").textValue())).equals(str(row,"rawHash")));
          reasons.merge(PREFIX+str(row,"quarantine"),1,Integer::sum);
        }else if(row.has("excluded"))reasons.merge(str(row,"excluded"),1,Integer::sum);
      }
      require(fingerprint(page,hashes).equals(str(page,"fingerprint"))
          && classification(pageRows,0,pageRows.size()).equals(str(page,"classification")));
      number++;
    }
    var outcome=state.required("outcome");
    require(ordinal==state.required("rows").size() && ordinal==outcome.required("rows").intValue()
        && ordinal==outcome.required("represented").intValue()+reasons.values().stream().mapToInt(Integer::intValue).sum());
    for(var entry:outcome.required("excluded"))
      require(Objects.equals(reasons.remove(str(entry,"reason")),entry.required("count").intValue()));
    require(reasons.isEmpty());
    require(held.render(outcome,state.required("outcomeLimit").intValue()).equals(outcome.required("heldRows")));
    JsonNode counts=JSON.valueToTree(count);
    return arr().add(counts).add(state.get("interrupted"));
  }
}
