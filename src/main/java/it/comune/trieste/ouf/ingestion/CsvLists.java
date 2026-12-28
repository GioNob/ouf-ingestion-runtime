package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.time.*;
import java.util.*;
import java.util.function.*;

/** One immutable, independently restartable list page per candidate and group number. */
final class CsvLists {
  private CsvLists(){}
  static final int LIMIT=1<<20;
  static final String PATH="/api/internal/v1/udp/csv-version/lists";

  /**
   * The status decides first: an overload or a fault is a wait, whatever its body says. A refusal needs a body of the
   * contract, about this comparison and with the status of its code. Without one nothing is proven, and it is asked again.
   */
  static RuntimeException refusal(int status,byte[] query,byte[] reply){return refusal(status,query,reply,List.of());}
  static RuntimeException refusal(int status,byte[] query,byte[] reply,List<String> after){
    if(status==403 || !RetryPolicy.waitForService(status))try{
      var answer=PeriodicPreflight.parseObject(reply);
      JsonNode terminal=null;
      if(answer.has("comparisonRef")){
        CsvVersion.shape("result",answer);
        require(answer.required("comparisonRef").equals(parse(query).required("comparisonRef")));
        terminal=answer;
      }else{
        CsvVersion.shape("failure",answer);
        require("REJECTED".equals(str(answer,"status")));
      }
      String code=str(answer,"code");
      if(status==403)require(terminal!=null && "BLOCKED".equals(str(terminal,"state")) && "CSV_AUTHORITY".equals(code));
      if(status==400 && Set.of("ROW_ARGUMENTS","CSV_HASH").contains(code)){
        LotFailure.trace("lists","UDP",status,code);
        return new CsvVersion.Refused(422,code);
      }
      require(CsvVersion.status(code)==status);
      LotFailure.trace("lists","UDP",status,code);
      return "CSV_BASE_CHANGED".equals(code)?new CsvVersion.BaseChanged(terminal):new CsvVersion.Refused(status,code,terminal);
    }catch(RuntimeException unproven){ /* A wait. */ }
    LotFailure.trace("lists","UDP",status,null);
    if(status==413 || status==422)return new CsvVersion.Refused(status,status==413?"UDP_LOT_TOO_LARGE":"ROW_ARGUMENTS");
    return new LotRuntime.Transient(CodelistExchange.retryAfter(after),null,status);
  }

  /** What surrounds the reading: the mandate under which a page is saved, and who is told of a spent window. */
  record Watch(Consumer<Runnable> fence,Consumer<Boolean> spent){
    static final Watch NONE=new Watch(Runnable::run,open->{});
  }
  static ObjectNode collect(LotJournal journal,String hash,JsonNode asset,Function<JsonNode,JsonNode> fetch,Runnable authorize){
    return collect(journal,hash,asset,fetch,authorize,Watch.NONE);
  }
  static ObjectNode collect(LotJournal journal,String hash,JsonNode asset,Function<JsonNode,JsonNode> fetch,Runnable authorize,
      Watch watch){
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
      var page=read(journal,key,query,first,rows,fetch,authorize,watch);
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
      Function<JsonNode,JsonNode> fetch,Runnable authorize,Watch watch){
    String token=UUID.randomUUID().toString();
    var saved=journal.control(key,s->{
      if(s.has("page"))return s.required("page");
      long at=now();
      if(LotRetry.state(s,at)!=LotRetry.State.READY)
        throw new LotRuntime.Transient(Duration.ofSeconds(Math.max(1,LotRetry.wake(s,at)-at)),null,s.path("status").asInt());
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
      var alerted=new boolean[1];
      // The mandate may have been withdrawn while UDP was answering. Nothing more of that source is kept.
      watch.fence.accept(()->journal.control(key,s->{
        if(!token.equals(s.path("token").textValue()) || now()>=s.path("due").asLong())
          throw new LotRuntime.Transient(null);
        s.set("page",page);
        s.remove(List.of("token","due","status"));
        alerted[0]=s.has("alert");
        LotRetry.progress(s);
        return null;
      }));
      if(alerted[0])watch.spent.accept(false);
      return page;
    }catch(RuntimeException failure){
      var verdict=LotFailure.of(failure);
      int status=failure instanceof LotRuntime.Transient wait?wait.status:0;
      var spent=new boolean[1];
      long delay=journal.control(key,s->{
        if(!token.equals(s.path("token").textValue()))return 1L;
        s.remove("token");
        spent[0]=s.has("alert");
        if(verdict.definitive()){s.remove(List.of("due","alert","status"));return 0L;}
        LotRetry.pause(s,verdict,now());
        s.put("status",status);
        spent[0]=s.has("alert");
        return Math.max(1,s.path("due").asLong()-now());
      });
      if(spent[0])watch.spent.accept(delay>0);
      if(delay==0)throw failure;
      throw new LotRuntime.Transient(Duration.ofSeconds(delay),failure,status);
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
    if(held!=counts.required("heldRows").intValue()
        || represented!=counts.required("new").intValue()+counts.required("recognized").intValue())
      throw new CsvVersion.Refused(422,"CSV_COUNTS");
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
