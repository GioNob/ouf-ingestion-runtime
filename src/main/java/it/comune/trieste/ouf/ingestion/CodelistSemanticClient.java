package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistExchange.same;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.function.BiFunction;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-semantic-enabled"},havingValue="true")
final class CodelistSemanticClient {
  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final CodelistGateway gateway;
  private final String tenant;
  private final long limit;
  CodelistSemanticClient(JdbcTemplate db,TransactionTemplate tx,CodelistGateway gateway,
      @Value("${ouf.ingestion.activation.tenant-id:}") String tenant,
      @Value("${ouf.ingestion.codelist-cache-bytes:536870912}") long limit){
    this.db=db;this.tx=tx;this.gateway=gateway;this.tenant=tenant;this.limit=limit;
  }
  private record Lease(long fence,int attempt){}
  // Repeating exactly this digest/ordinal is the Semantic read-only probe.
  // Reserve before network I/O so even a process death cannot restart the ladder.
  private JsonNode fetch(String source,String name,JsonNode request){
    String key=h(arr().add(tenant).add(source).add(name).add(request));
    var ticket=db.query("""
        insert into ouf_ingestion.codelist_read as r(read_key,fence,started_at,attempts,cumulative,due)
        values(?,1,clock_timestamp(),1,1,clock_timestamp()+interval '30 seconds')
        on conflict(read_key) do update set fence=r.fence+1,
          started_at=coalesce(r.started_at,clock_timestamp()),attempts=r.attempts+1,cumulative=r.cumulative+1,
          incident_open=r.incident_open or r.attempts>=128 or coalesce(r.started_at<=clock_timestamp()-interval '24 hours',false),
          due=clock_timestamp()+case when r.incident_open or r.attempts>=128 or r.started_at<=clock_timestamp()-interval '24 hours'
            then interval '1 hour' else interval '30 seconds' end
        where r.refused is null and r.due<=clock_timestamp()
        returning fence,attempts
        """,(r,n)->new Lease(r.getLong(1),r.getInt(2)),key).stream().findFirst();
    if(ticket.isEmpty()){
      var wait=db.queryForObject("""
          select case when refused is not null then -refused else greatest(1,ceil(extract(epoch from due-clock_timestamp()))) end
          from ouf_ingestion.codelist_read where read_key=?
          """,Long.class,key);
      if(wait<0)throw new CodelistExchange.Refusal(Math.toIntExact(-wait));
      throw new LotRuntime.Transient(java.time.Duration.ofSeconds(wait));
    }
    var lease=ticket.get();
    JsonNode reply;
    try{
      reply=gateway.post(name,request);
      if(name.startsWith("ARTIFACT_"))content(request,reply);
      if("MANIFEST_I".equals(name)){
        same(request,reply,"indexRef","indexHash");
        int count=0,ordinal=0;
        for(var page:reply.required("pages")){
          require(page.required("ordinal").intValue()==ordinal++);
          count+=page.required("count").intValue();
        }
        require(count==reply.required("conceptCount").intValue());
      }
    }catch(RuntimeException failure){
      if(failure instanceof CodelistExchange.Refusal || failure instanceof FrozenContractValidator.ContractViolation
          || failure instanceof IllegalArgumentException){
        db.update("update ouf_ingestion.codelist_read set refused=? where read_key=? and fence=?",
            failure instanceof CodelistExchange.Refusal r?r.status:422,key,lease.fence);
      }else{
        var after=LotFailure.of(failure).after();
        long delay=Math.max(LotRetry.delay(lease.attempt,null),after==null?0:RetryPolicy.seconds(after));
        db.update("""
            update ouf_ingestion.codelist_read set
              incident_open=incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
              due=clock_timestamp()+greatest(?,case when incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
                then 3600 else 0 end)*interval '1 second'
            where read_key=? and fence=?
            """,delay,key,lease.fence);
      }
      throw failure;
    }
    tx.executeWithoutResult(status->{
      db.update("""
          insert into ouf_ingestion.codelist_read_history(read_key,fence,started_at,attempts,cumulative)
          select read_key,fence,started_at,attempts,cumulative from ouf_ingestion.codelist_read
          where read_key=? and fence=? and attempts>1
          """,key,lease.fence);
      if(db.update("""
          update ouf_ingestion.codelist_read set attempts=0,started_at=null,incident_open=false,due=clock_timestamp()
          where read_key=? and fence=?
          """,key,lease.fence)!=1)throw new LotRuntime.Transient(null);
    });
    return reply;
  }
  private Optional<JsonNode> cached(String source,String digest){
    return db.query("""
        select content,available from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=?
        """,(rs,i)->{
          require(rs.getBoolean(2));
          var content=parse(rs.getBytes(1));
          require(digest.equals(h(content)));
          return content;
        },tenant,source,digest).stream().findFirst();
  }
  private void install(String source,String digest,JsonNode content){
    require(digest.equals(h(content)));
    var bytes=canonical(content);
    tx.executeWithoutResult(status->{
      db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",h(arr().add(tenant).add("artifact")));
      if(cached(source,digest).isPresent())return;
      long used=db.queryForObject("""
          select coalesce(sum(octet_length(content)),0) from ouf_ingestion.codelist_artifact where tenant=?
          """,Long.class,tenant);
      if(!CodelistRecoveryRepository.admits(used,bytes.length,limit))throw new LotRuntime.Transient(null);
      db.update("""
          insert into ouf_ingestion.codelist_artifact(tenant,source_id,digest,content,available)
          values(?,?,?,?,true)
          """,tenant,source,digest,bytes);
    });
  }
  static JsonNode content(JsonNode request,JsonNode reply){
    same(request,reply,"kind","digest");
    var content=reply.required("content");
    require(h(content).equals(str(request,"digest")));
    if(!"localMap".equals(str(request,"kind")))same(request,content,"tenant","sourceId","generation");
    return content;
  }
  private JsonNode artifact(String source,String generation,String kind,String digest){
    var request=obj().put("tenant",tenant).put("sourceId",source).put("generation",generation)
        .put("kind",kind).put("digest",digest);
    request.putArray("extensions").add(CodelistResolver.PROFILE);
    var value=cached(source,digest).orElseGet(()->{
      var result=content(request,fetch(source,"ARTIFACT_I_"+kind,request));
      install(source,digest,result);
      return result;
    });
    if(!"localMap".equals(kind))same(request,value,"tenant","sourceId","generation");
    return value;
  }
  void stage(JsonNode mapping){
    var scope=mapping.required("scope");
    String source=str(scope,"sourceId"),generation=str(mapping,"generation");
    require(tenant.equals(str(scope,"tenant")));
    for(var leaf:mapping.required("include")){
      var pub=leaf.path("codelist");
      if(!pub.has("rule"))continue;
      var rule=pub.required("rule");
      require(h(rule).equals(str(pub,"ruleHash")));
      var receipt=artifact(source,generation,"receipt",str(pub.required("verification"),"receiptHash"));
      same(pub,receipt,"ruleHash");
      var evidence=artifact(source,generation,"evidence",str(receipt,"evidenceHash"));
      same(receipt,evidence,"practiceRef","analysisId","revision","field","basis","profileHash","pinVersion",
          "catalogHash","evidenceRef");
      var match=rule.required("match");
      if(match.has("localMapHash"))artifact(source,generation,"localMap",str(match,"localMapHash"));
      var pin=rule.required("vocabulary");
      String hash=str(pin,"indexHash");
      if(cached(source,hash).isEmpty())install(source,hash,read(source,rule));
    }
  }
  private JsonNode read(String source,JsonNode rule){
    var pin=rule.required("vocabulary");
    var request=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash"));
    request.putArray("extensions").add(CodelistResolver.PROFILE);
    var manifest=fetch(source,"MANIFEST_I",request.put("ordinal",-1).deepCopy());
    same(rule,manifest,"publicationSetId");
    same(pin,manifest,"schemeIri","edition","revisionId");
    return assemble(pin,manifest,(ordinal,digest)->cached(source,digest).orElseGet(()->{
      var items=fetch(source,"PAGE_I",request.put("ordinal",ordinal.intValue()).deepCopy()).required("concepts");
      install(source,digest,items);
      return items;
    }));
  }

  static JsonNode assemble(JsonNode pin,JsonNode manifest,BiFunction<Integer,String,JsonNode> fetch){
    require(str(pin,"indexHash").equals(str(manifest,"indexHash"))
        && str(pin,"indexRef").equals(str(manifest,"indexRef"))
        && "IRI_UTF16".equals(str(manifest,"order")) && manifest.path("complete").asBoolean());
    var pages=manifest.required("pages");
    require(pages.isArray() && pages.size()<=4096);
    var index=without(manifest,"pages");
    index.remove(List.of("indexHash","order"));
    var concepts=index.putArray("concepts");
    long bytes=0;
    for(int i=0;i<pages.size();i++){
      var page=pages.get(i);
      require(page.path("ordinal").asInt(-1)==i);
      String digest=str(page,"hash");
      var items=fetch.apply(i,digest);
      require(items.isArray() && items.size()>0 && items.size()<=256
          && items.size()==page.path("count").asInt(-1) && digest.equals(h(items)));
      bytes+=canonical(items).length;
      require(bytes<=64L*1024*1024);
      items.forEach(concepts::add);
    }
    String previous="";
    for(var item:concepts){
      String iri=str(item,"iri");
      require(previous.compareTo(iri)<0);
      previous=iri;
    }
    require(concepts.size()==index.path("conceptCount").asInt(-1) && str(pin,"indexHash").equals(h(index)));
    var snapshot=obj();
    for(String k:List.of("schemeIri","edition","revisionId","concepts"))snapshot.set(k,index.required(k));
    require(h(snapshot).equals(str(pin,"snapshotHash")));
    return index;
  }

}
