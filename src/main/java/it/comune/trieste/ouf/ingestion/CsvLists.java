package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.time.*;
import java.util.*;
import java.util.function.Function;

/** One immutable, independently restartable list page per candidate and group number. */
final class CsvLists {
  private CsvLists(){}
  static final int LIMIT=1<<20;
  static final String PATH="/api/internal/v1/udp/csv-version/lists";

  // A conflict without a readable verdict proves neither expiry nor a change of base.
  static RuntimeException refusal(int status,byte[] query,byte[] reply){
    try{
      var answer=PeriodicPreflight.parseObject(reply);
      if(answer.has("comparisonRef")){
        CsvVersion.shape("result",answer);
        require(answer.required("comparisonRef").equals(parse(query).required("comparisonRef"))
            && answer.has("code"));
      }else{
        CsvVersion.shape("failure",answer);
        require("REJECTED".equals(str(answer,"status")));
      }
      String code=str(answer,"code");
      if(status==409 && "CSV_BASE_CHANGED".equals(code))return new CsvVersion.BaseChanged();
      if(status==410 && Set.of("CSV_EXPIRED","CSV_WITHDRAWN").contains(code)
          || status==409 && Set.of("CSV_DRIFT","CSV_GROUP_CONFLICT","CSV_REF").contains(code)
          || status==422)return invalid();
    }catch(RuntimeException malformed){return new LotRuntime.Transient(null);}
    return new LotRuntime.Transient(null);
  }

  static ObjectNode collect(LotJournal journal,String hash,JsonNode asset,Function<JsonNode,JsonNode> fetch,Runnable authorize){
    var lists=obj();
    var hashes=lists.putArray("rowHashes");
    var labels=lists.putArray("rowGroups");
    var version=asset.required("version");
    int rows=asset.required("rows").intValue(),count=asset.required("groupCount").intValue();
    for(int number=1;number<=count;number++){
      var query=obj().put("groupNo",number);
      for(String field:List.of("comparisonRef","comparisonHash"))query.set(field,version.required(field));
      var key=arr().add("csv-version-lists").add(hash).add(number);
      int first=hashes.size();
      var page=read(journal,key,query,first,rows,fetch,authorize);
      for(var item:page.required("items")){
        hashes.add(item.required("rowHash"));
        labels.add(item.required("group"));
      }
    }
    verify(asset,lists);
    return lists;
  }

  private static long now(){return Instant.now().getEpochSecond();}

  private static JsonNode read(LotJournal journal,JsonNode key,JsonNode query,int first,int rows,
      Function<JsonNode,JsonNode> fetch,Runnable authorize){
    String token=UUID.randomUUID().toString();
    var saved=journal.control(key,s->{
      if(s.has("page"))return s.required("page");
      long at=now();
      if(LotRetry.state(s,at)!=LotRetry.State.READY)
        throw new LotRuntime.Transient(Duration.ofSeconds(Math.max(1,LotRetry.wake(s,at)-at)));
      s.put("csvVersion",true);
      LotRetry.claim(s,token,at,15,false);
      return (JsonNode)null;
    });
    if(saved!=null){
      check(query,saved,first,rows);
      return saved;
    }
    try{
      authorize.run();
      if(!journal.room(LIMIT))throw new LotLog.Full();
      var page=fetch.apply(query);
      check(query,page,first,rows);
      authorize.run();
      journal.control(key,s->{
        if(!token.equals(s.path("token").textValue()) || now()>=s.path("due").asLong())
          throw new LotRuntime.Transient(null);
        s.set("page",page);
        s.remove(List.of("token","due"));
        LotRetry.progress(s);
        return null;
      });
      return page;
    }catch(RuntimeException failure){
      var verdict=LotFailure.of(failure);
      long delay=journal.control(key,s->{
        if(!token.equals(s.path("token").textValue()))return 1L;
        s.remove("token");
        if(verdict.definitive()){s.remove("due");return 0L;}
        LotRetry.pause(s,verdict,now(),false);
        return Math.max(1,s.path("due").asLong()-now());
      });
      if(delay==0)throw failure;
      throw new LotRuntime.Transient(Duration.ofSeconds(delay),failure);
    }
  }

  private static void check(JsonNode query,JsonNode page,int first,int rows){
    CsvVersion.shape("listGroup",page);
    require(canonical(page).length<=LIMIT);
    for(var entry:query.properties())require(entry.getValue().equals(page.required(entry.getKey())));
    var items=page.required("items");
    require(first==page.required("firstRow").intValue() && first+items.size()<=rows
        && first+items.size()-1==page.required("lastRow").intValue()
        && h(items).equals(str(page,"itemsHash")));
    for(var item:items)require(first++==item.required("ordinal").intValue());
  }

  private static void verify(JsonNode asset,JsonNode lists){
    for(String name:List.of("rowHashes","rowGroups")){
      var values=lists.required(name);
      require(values.isArray() && values.size()==asset.required("rows").intValue()
          && h(values).equals(str(asset,name+"Hash")));
    }
  }

  static void counts(JsonNode candidate,JsonNode lists){
    var groups=new HashMap<String,Boolean>();
    for(var group:candidate.at("/mapping/groups"))
      groups.put(str(group,"id"),"INCLUDE".equals(str(group,"action")));
    int represented=0,held=0;
    for(var label:lists.required("rowGroups")){
      String name=label.textValue();
      if(name.startsWith("!")){
        if(!"!NOT_A_RECORD".equals(name) && !"!IDENTICAL_COPY".equals(name))held++;
      }else{
        require(groups.containsKey(name));
        if(groups.get(name))represented++;
      }
    }
    var counts=candidate.at("/asset/version/confirmedCounts");
    require(held==counts.required("heldRows").intValue()
        && represented==counts.required("new").intValue()+counts.required("recognized").intValue());
  }

  /** Runtime view only. H(candidate) always consumes the unexpanded wire asset. */
  static JsonNode expand(JsonNode state){
    var asset=state.required("asset");
    if(!asset.has("version"))return asset;
    var lists=state.required("lists");
    verify(asset,lists);
    var result=shallow(asset);
    for(String name:List.of("rowHashes","rowGroups"))result.set(name,lists.required(name));
    return result;
  }
}
