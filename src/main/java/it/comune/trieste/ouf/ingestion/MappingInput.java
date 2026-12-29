package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.time.*;

final class MappingInput {
  private MappingInput(){}
  static Map<String,String> listChanges(JsonNode grant){
    var changes=new HashMap<String,String>();
    var notices=grant.required("listChanges");
    require(notices.isObject());
    notices.fields().forEachRemaining(e->changes.put(e.getKey(),e.getValue().textValue()));
    return changes;
  }
  static LotRuntime.Page page(JsonNode lot,MappingPlan plan,ExecutionBundle bundle,JsonNode grant,String cursor,
                              ExecutionGatewayClient gateway,LotCredentials credentials){
    return page(lot,plan,bundle,grant,cursor,gateway,credentials,CsvFiles.none());
  }
  /** What every element of a page has in common. */
  static ObjectNode position(JsonNode lot,MappingPlan plan,ExecutionBundle bundle,String acquiredAt){
    var config=bundle.configuration();
    var position=obj().put("acquiredAt",acquiredAt);
    position.set("unitProfileRef",plan.source.required("unitProfileRef"));
    var refs=position.putObject("contractRefs").put("bundleRef",str(lot.required("scope"),"bundleRef"));
    for(String k:List.of("sourceSchemaRef","authorityPolicyRef","adapterProfileRef","semanticPublicationSetRef"))
      refs.put(k,PublishedActivation.text(config,k));
    for(String k:List.of("mappingRefs","relationshipResolutionStrategyRefs"))
      if(config.containsKey(k))refs.set(k,JSON.valueToTree(config.get(k)));
    position.set("labels",plan.localKey?plan.access.labels():JSON.valueToTree(config.get("dataAccessLabels")));
    return position;
  }
  /** The approval hashes the projected JSON, including the typed sentinel. Only an empty cell is null. */
  static byte[] selected(Collection<String> fields,Map<String,Object> payload){
    var selected=obj();
    for(String field:fields){
      require(payload.containsKey(field));
      var value=payload.get(field);
      if("".equals(value))selected.putNull(field);
      else if(value instanceof String text)selected.put(field,text);
      else selected.set(field,JSON.valueToTree(value));
    }
    return canonical(selected);
  }
  static LotRuntime.Page page(JsonNode lot,MappingPlan plan,ExecutionBundle bundle,JsonNode grant,String cursor,
                              ExecutionGatewayClient gateway,LotCredentials credentials,CsvFiles files){
    var config=bundle.configuration();
    var position=position(lot,plan,bundle,Instant.now().toString());
    var changes=listChanges(grant);
    var fields=List.copyOf(plan.fields.keySet());
    var records=new ArrayList<LotRuntime.Input>();
    String sourceScope=str(grant,"sourceCapability");
    if(plan.csv){
      long offset=cursor==null?0:Long.parseLong(cursor);
      long count=LotFeed.position(plan.source.at("/observed/rowCount"));
      require(offset>=0 && offset<=count && str(plan.source.path("observed"),"fileHash").equals(config.get("expectedHash")));
      position.put("firstOrdinal",offset);
      position.set("fileProof",MappingInstallation.fileProof(plan,grant));
      String oauth=grant.has("base")?CsvPublication.CONTENT_SCOPE:sourceScope;
      var adapter=ManagedTabularAdapter.csvV2((ref,size,hash)->{
        require(bundle.bindingRef().equals(ref) && hash.equals(str(grant.required("fileProof"),"fileHash")));
        return gateway.lotCsv(bundle,credentials,oauth);
      });
      var reading=files.take(lot,bundle,offset);
      var rows=reading.orElseGet(()->adapter.open(bundle,new AdapterSpi.Checkpoint(Map.of("ordinal",offset))));
      long next=offset;
      boolean kept=false;
      try{
        // Without a download no request passes the fence. Claim, permission and withdrawal still admit the page.
        if(reading.isPresent() && credentials!=null)credentials.dispatch().start(()->{});
        while(records.size()<512 && next<count){
          var record=rows.next().orElseThrow();
          require(record.ordinal()==++next);
          records.add(new LotRuntime.Input(selected(fields,record.payload()),str(plan.source,"schemaHash"),true,changes));
        }
        if(next==count)require(rows.next().isEmpty());
        else kept=files.keep(lot,bundle,rows,next);
      }finally{
        if(!kept)rows.close();
      }
      return new LotRuntime.Page(records,next==count?null:Long.toString(next),next==count,position);
    }
    var profile=VerticalSourceAdapter.profile(bundle);
    long generation=LotFeed.position(grant.required("snapshotGeneration"));
    require(generation>0 && generation<=PeriodicSlot.MAX && (grant.has("dueAt") || generation==1));
    if(grant.has("dueAt"))require(grant.required("lot").equals(lot));
    var parameters=snapshotParameters(profile.collection(),profile.pageSize(),fields,cursor);
    RuntimePorts.SourcePage result;
    try(var scope=ExchangeDeadline.enter(ExchangeDeadline.after(profile.timeout()))){
      result=gateway.lotSnapshot(bundle.bindingRef(),parameters,credentials,sourceScope);
    }
    position.put("explicitDeletes",profile.explicit()).put("sourceHash",digest(result.body()));
    try{
      var snapshotPage=LotSource.snapshot(result.body());
      var page=snapshotPage.header();
      // Do not validate individual values here, including scalars occupying an item position.
      for(byte[] raw:snapshotPage.originals())
        records.add(new LotRuntime.Input(raw,str(plan.source,"schemaHash"),true,changes));
      position.put("declared",declared(page,records.size()));
      require("SNAPSHOT".equals(str(page,"mode")) && profile.collection().equals(str(page,"collection")));
      if(records.size()>profile.pageSize() || !profile.version().equals(str(page,"schemaVersion"))
          || !profile.epoch().equals(str(page,"epoch")) || !profile.fields().equals(str(page,"fieldsSha256"))
          || result.schemaVersion()!=null && !result.schemaVersion().equals(profile.version())
          || result.epoch()!=null && !result.epoch().equals(profile.epoch()))
        position.put("incompatible",true);
      var snapshot=position.putObject("snapshot").put("scopeId",str(grant,"scopeId"))
          .put("revisionFromTime",profile.revisionFromTime());
      snapshot.set("generation",grant.required("snapshotGeneration"));
      String next=nextSnapshot(page);
      for(String k:List.of("collection","epoch","schemaVersion","fieldsSha256","snapshotId","snapshotAt"))
        snapshot.put(k,str(page,k));
      OffsetDateTime.parse(str(snapshot,"snapshotAt"));
      if(next==null){
        require(str(snapshot,"snapshotAt").equals(str(page.required("resume"),"snapshotAt")));
        position.set("resume",page.required("resume"));
      }else require(!page.hasNonNull("resume"));
      return new LotRuntime.Page(records,next,next==null,position);
    }catch(IllegalArgumentException|DateTimeException malformed){
      if(!position.has("declared"))position.put("unknownCount",true).put("declared",-1);
      position.put("unreadable",true);
      return new LotRuntime.Page(records,null,false,position);
    }
  }

  static Map<String,Object> snapshotParameters(String collection,int limit,List<String> fields,String cursor){
    var parameters=new LinkedHashMap<String,Object>();
    parameters.put("resource","ITEMS");
    parameters.put("collection",collection);
    parameters.put("mode","SNAPSHOT");
    parameters.put("limit",limit);
    parameters.put("fields",fields);
    if(cursor!=null)parameters.put("cursor",cursor);
    return parameters;
  }

  static long declared(JsonNode page,int actual){
    for(String name:List.of("itemCount","count","numberReturned"))if(page.has(name)){
      var value=page.required(name);
      if(!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue()<0)return -1;
      if(value.longValue()!=actual)return value.longValue();
    }
    return actual;
  }
  /** An answer outside the contract says nothing about the lot: the same page is asked again. */
  private static void legible(Runnable check){
    try{check.run();}
    catch(IllegalArgumentException | DateTimeException malformed){
      throw new LotRuntime.Transient(null,
          new RuntimePorts.GatewayFailure(LotFailure.ILLEGIBLE,AdapterSpi.ErrorClass.TRANSIENT_SOURCE));
    }
  }
  static JsonNode snapshotBody(byte[] bytes){
    var body=new JsonNode[1];
    legible(()->{
      body[0]=LotSource.tree(bytes);
      require(body[0]!=null && body[0].isObject());
    });
    return body[0];
  }
  static String nextSnapshot(JsonNode page){
    String next=page.required("next").isNull()?null:str(page,"next");
    // Retry this page instead of persisting a position Gateway can never accept.
    require(next==null || ExecutionGatewayClient.validCursor(next));
    require(page.path("hasMore").isBoolean() && page.path("hasMore").booleanValue()==(next!=null)
        && page.path("snapshotComplete").isBoolean() && page.path("snapshotComplete").booleanValue()==(next==null));
    return next;
  }
}
