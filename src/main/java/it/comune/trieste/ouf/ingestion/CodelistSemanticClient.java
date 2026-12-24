package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistExchange.same;
import static it.comune.trieste.ouf.ingestion.CodelistV2Index.integrity;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiFunction;
import java.util.function.Consumer;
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
  private int together;
  private Semaphore slots;
  // Pages held in memory at once by the whole process, whatever the number of CHECKs.
  @org.springframework.beans.factory.annotation.Autowired
  void parallel(@Value("${ouf.ingestion.codelist-page-reads:4}") int limit){
    if(limit<1)throw new IllegalArgumentException("ING_CODELIST_PAGE_READS_INVALID");
    together=limit;
    slots=new Semaphore(limit,true);
  }
  {parallel(4);}
  // The authenticated CHECK pins the scope before any read is reserved.
  void stageV2(JsonNode mapping){
    var scope=mapping.required("scope");
    String source=str(scope,"sourceId"),generation=str(mapping,"generation");
    require(tenant.equals(str(scope,"tenant")));
    String profile=CodelistV2Exchange.profile(mapping.required("include"));
    var staged=new HashSet<String>();
    for(var leaf:mapping.required("include")){
      var pub=leaf.path("codelist");
      if(!pub.has("rule"))continue;
      var rule=CodelistV2.publication(without(pub,"approval"));
      same(mapping,rule,"generation");
      String hash=str(rule,"indexHash");
      try(var reading=new CodelistIndexReading(db,tenant,hash)){
        var receipt=artifactV2(mapping,source,generation,profile,"receipt",str(pub.get("verification"),"receiptHash"),reading);
        same(pub,receipt,"ruleHash");
        same(rule,receipt,"indexHash","field");
        var evidence=artifactV2(mapping,source,generation,profile,"evidence",str(receipt,"evidenceHash"),reading);
        evidence.get("context").fieldNames().forEachRemaining(k->same(receipt,evidence.get("context"),k));
        if(staged.add(hash))indexV2(mapping,source,profile,rule,reading);
      }
    }
  }

  private void indexV2(JsonNode mapping,String source,String profile,JsonNode rule,CodelistIndexReading reading){
    String hash=str(rule,"indexHash");
    var request=obj().put("indexRef",str(rule,"indexRef")).put("indexHash",hash);
    request.putArray("extensions").add(profile);
    // The manifest is what this source may read: never taken from another one.
    var stored=obtain(source,hash,reading,()->
        readV2(mapping,"MANIFEST_I",request.deepCopy().put("ordinal",-1),hash,null));
    var manifest=((com.fasterxml.jackson.databind.node.ObjectNode)stored).put("indexHash",hash);
    require(CodelistV2.third(manifest)==CodelistV3.PROFILE.equals(profile));
    CodelistV2Index.checkManifest(manifest);
    same(rule,manifest,"indexHash","snapshotHash","publicationSetId","generation","indexRef","revisionId","edition");
    same(rule.get("target"),manifest,"schemeIri");
    var missing=missing(source,manifest);
    if(!missing.isEmpty() && reading.open())missing=missing(source,manifest);
    if(missing.isEmpty())return;
    reading.pages(missing.size());
    eachPage(missing,ref->{
      int n=ref.get("number").intValue();
      String digest=str(ref,"pageHash");
      var copy=shared(source,digest,page->CodelistV2Index.checkPage(manifest,n,page));
      if(copy.isPresent())install(source,digest,copy.get(),true);
      else readV2(mapping,"PAGE_I",request.deepCopy().put("ordinal",n),digest,manifest);
      reading.arrived();
    });
  }
  // Look again once the reservation is ours: another reader may have finished meanwhile.
  private JsonNode obtain(String source,String digest,CodelistIndexReading reading,java.util.function.Supplier<JsonNode> read){
    return cachedV2(source,digest).or(()->reading.open()?cachedV2(source,digest):Optional.empty()).orElseGet(read);
  }
  private List<JsonNode> missing(String source,JsonNode manifest){
    return manifest.get("pages").valueStream().filter(ref->cachedV2(source,str(ref,"pageHash")).isEmpty()).toList();
  }

  // The first failure stops new pages. Those already asked are kept, then the caller waits for the latest deadline.
  private void eachPage(List<JsonNode> pages,Consumer<JsonNode> obtain){
    if(org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("ING_CODELIST_TRANSACTION_ACTIVE");
    var queue=new ConcurrentLinkedQueue<>(pages);
    var failures=new ConcurrentLinkedQueue<RuntimeException>();
    var readers=new ArrayList<Future<?>>();
    try(var pool=Executors.newFixedThreadPool(Math.min(together,pages.size()))){
      for(int i=0;i<Math.min(together,pages.size());i++)readers.add(pool.submit(()->{
        while(failures.isEmpty()){
          var page=queue.poll();
          if(page==null)return;
          try{
            slots.acquire();
            try{obtain.accept(page);}finally{slots.release();}
          }catch(InterruptedException stopped){
            Thread.currentThread().interrupt();
            failures.add(new LotRuntime.Transient(null));
          }catch(RuntimeException failure){failures.add(failure);}
        }
      }));
    }
    for(var reader:readers){
      try{reader.get();}
      catch(ExecutionException | InterruptedException | CancellationException broken){
        if(broken.getCause() instanceof Error error)throw error;
        failures.add(new LotRuntime.Transient(null));
      }
    }
    if(failures.isEmpty())return;
    for(var failure:failures)if(LotFailure.of(failure).definitive())throw failure;
    throw failures.stream().max(Comparator.comparing(f->Objects.requireNonNullElse(LotFailure.of(f).after(),
        java.time.Duration.ZERO))).get();
  }

  // Only a page named by the manifest of this source, only inside the Ente. The bytes prove themselves again.
  private Optional<JsonNode> shared(String source,String digest,Consumer<JsonNode> check){
    for(String other:db.queryForList("""
        select source_id from ouf_ingestion.codelist_artifact
        where tenant=? and digest=? and source_id<>? and available order by source_id
        """,String.class,tenant,digest,source)){
      try{
        var copy=cached(other,digest);
        copy.ifPresent(check);
        if(copy.isPresent())return copy;
      }catch(IllegalArgumentException | LotRuntime.Transient unusable){
        // Damaged or withdrawn meanwhile: try the next one, then Semantic.
      }
    }
    return Optional.empty();
  }

  private JsonNode artifactV2(JsonNode mapping,String source,String generation,String profile,String kind,String digest,
      CodelistIndexReading reading){
    var request=obj().put("tenant",tenant).put("sourceId",source).put("generation",generation)
        .put("kind",kind).put("digest",digest);
    request.putArray("extensions").add(profile);
    var value=obtain(source,digest,reading,()->readV2(mapping,"ARTIFACT_I_"+kind,request,digest,null));
    CodelistV2.schema(kind,value,CodelistV3.PROFILE.equals(profile));
    same(request,"receipt".equals(kind)?value:value.get("context"),"tenant","sourceId","generation");
    return value;
  }

  static JsonNode verifiedV2(String name,JsonNode request,JsonNode reply,String digest,JsonNode manifest){
    if(!name.startsWith("ARTIFACT_"))require(CodelistV2.third(reply)==CodelistV2Exchange.third(request));
    if("MANIFEST_I".equals(name)){
      CodelistV2Index.checkManifest(reply);
      integrity(digest.equals(str(reply,"indexHash")),"CODELIST_INDEX_HASH");
      same(request,reply,"indexRef","indexHash");
      return without(reply,"indexHash");
    }
    if("PAGE_I".equals(name)){
      int number=request.get("ordinal").intValue();
      CodelistV2Index.checkPage(manifest,number,reply);
      integrity(digest.equals(str(manifest.get("pages").get(number),"pageHash")),"CODELIST_PAGE_HASH");
      return reply;
    }
    same(request,reply,"kind");
    require(reply.size()==3 && str(reply,"digest").matches("sha256:[0-9a-f]{64}"));
    var value=reply.required("content");
    CodelistV2.schema(str(request,"kind"),value,CodelistV2Exchange.third(request));
    integrity(digest.equals(str(request,"digest")) && digest.equals(str(reply,"digest")) && digest.equals(h(value)),
        "CODELIST_ARTIFACT_HASH");
    same(request,value.has("context")?value.get("context"):value,"tenant","sourceId","generation");
    return value;
  }

  private record Pending(String key,long fence,JsonNode pin){}
  // Only a read may resume in the background. A fresh authorized CHECK still owns attestation.
  void resumeV2(boolean v2,boolean v3,java.util.function.Consumer<JsonNode> authorize){
    var pending=db.query("""
        select read_key,fence,retry_v2 from ouf_ingestion.codelist_read
        where retry_tenant=? and retry_v2 is not null and refused is null and due<=clock_timestamp()
          and (convert_from(retry_v2,'UTF8')::jsonb #>> '{request,extensions,0}') in (?,?)
        order by due,read_key limit 1
        """,(r,n)->new Pending(r.getString(1),r.getLong(2),parse(r.getBytes(3))),tenant,
        v2?CodelistV2.PROFILE:null,v3?CodelistV3.PROFILE:null);
    if(pending.isEmpty())return;
    var read=pending.getFirst();
    var pin=read.pin();
    var scope=pin.required("scope");
    String source=str(scope,"sourceId"),name=str(pin,"name");
    var request=pin.required("request");
    require(tenant.equals(str(scope,"tenant")) && CodelistV2Exchange.selected(request)
        && read.key.equals(h(arr().add(tenant).add(source).add(name).add(request))));
    try{
      fetch(source,name,request,str(pin,"digest"),null,pin,read.fence,authorize);
    }catch(LotRuntime.Transient | CodelistExchange.Refusal paused){
      // The fenced read row owns its deadline and incident, including across restart.
    }
  }

  private JsonNode readV2(JsonNode mapping,String name,JsonNode request,String digest,JsonNode manifest){
    var pin=obj().put("name",name).put("digest",digest);
    for(String k:List.of("scope","bundleHash","generation"))pin.set(k,mapping.required(k));
    pin.set("request",request);
    return fetch(str(mapping.get("scope"),"sourceId"),name,request,digest,manifest,pin,null,null);
  }
  private Optional<Lease> claimV2(String key,JsonNode pin,Long fence){
    return db.query("""
        insert into ouf_ingestion.codelist_read as r
          (read_key,fence,started_at,attempts,cumulative,due,retry_tenant,retry_v2)
        values(?,1,clock_timestamp(),1,1,clock_timestamp()+interval '30 seconds',?,?)
        on conflict(read_key) do update set fence=r.fence+1,retry_tenant=excluded.retry_tenant,retry_v2=excluded.retry_v2,
          refused=null,started_at=case when r.refused is null then coalesce(r.started_at,clock_timestamp()) else clock_timestamp() end,
          attempts=case when r.refused is null then r.attempts+1 else 1 end,cumulative=r.cumulative+1,
          incident_open=r.refused is null and (r.incident_open or r.attempts>=127 or coalesce(r.started_at<=clock_timestamp()-interval '24 hours',false)),
          due=clock_timestamp()+case when r.refused is null and (r.incident_open or r.attempts>=127 or r.started_at<=clock_timestamp()-interval '24 hours')
            then interval '900 seconds' else interval '30 seconds' end
        where (r.refused is null and r.due<=clock_timestamp() and
          (cast(? as bigint) is null or (r.fence=? and r.retry_v2=excluded.retry_v2)))
          or (r.refused is not null and cast(? as bigint) is null)
        returning fence,attempts
        """,(r,n)->new Lease(r.getLong(1),r.getInt(2)),key,tenant,canonical(pin),fence,fence,fence).stream().findFirst();
  }

  private record Lease(long fence,int attempt){}
  // Repeating exactly this digest/ordinal is the Semantic read-only probe.
  // Reserve before network I/O so even a process death cannot restart the ladder.
  private JsonNode fetch(String source,String name,JsonNode request){
    return fetch(source,name,request,null,null,null,null,null);
  }
  private JsonNode fetch(String source,String name,JsonNode request,String digest,JsonNode manifest,
      JsonNode pin,Long fence,java.util.function.Consumer<JsonNode> authorize){
    boolean v2=digest!=null;
    String key=h(arr().add(tenant).add(source).add(name).add(request));
    var ticket=v2?claimV2(key,pin,fence):db.query("""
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
      if(authorize!=null){
        authorize.accept(pin);
        if("PAGE_I".equals(name)){
          String hash=str(request,"indexHash");
          var stored=cached(source,hash).orElseThrow(()->new LotRuntime.Transient(null));
          manifest=((com.fasterxml.jackson.databind.node.ObjectNode)stored).put("indexHash",hash);
        }
      }
      reply=gateway.post(name,request);
      if(authorize!=null)authorize.accept(pin);
      if(v2){
        var verified=verifiedV2(name,request,reply,digest,manifest);
        tx.executeWithoutResult(status->{
          if(db.update("""
              update ouf_ingestion.codelist_read set retry_v2=null,retry_tenant=null
              where read_key=? and fence=? and due>clock_timestamp()
              """,key,lease.fence)!=1)throw new LotRuntime.Transient(null);
          install(source,digest,verified,true);
          complete(key,lease);
        });
        return verified;
      }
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
      if(v2)throw failedV2(key,lease,pin,failure);
      var verdict=LotFailure.of(failure);
      if(verdict.definitive()){
        db.update("update ouf_ingestion.codelist_read set refused=? where read_key=? and fence=?",
            failure instanceof CodelistExchange.Refusal r?r.status:422,key,lease.fence);
      }else{
        var after=verdict.after();
        long delay=Math.max(LotRetry.delay(lease.attempt,null),after==null?0:RetryPolicy.seconds(after));
        db.update("""
            update ouf_ingestion.codelist_read set
              incident_open=incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
              due=clock_timestamp()+greatest(?,case when incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
                then ? else 0 end)*interval '1 second'
            where read_key=? and fence=?
            """,delay,CodelistExchange.PROBE_SECONDS,key,lease.fence);
      }
      throw failure;
    }
    tx.executeWithoutResult(status->complete(key,lease));
    return reply;
  }
  private RuntimeException failedV2(String key,Lease lease,JsonNode pin,RuntimeException failure){
    if(failure instanceof CodelistExchange.Refusal r && CodelistV2Exchange.terminal(r.status)){
      // Only a new authenticated CHECK can reserve this object again. Keep the old fence spent.
      String reason=switch(r.getMessage()){
        case "REVOKED","EXPIRED","PIN_DRIFT","LIMIT" -> r.getMessage();
        default -> "HTTP_"+r.status;
      };
      int closed=db.update("""
          update ouf_ingestion.codelist_read set refused=?,incident_open=false,retry_tenant=null,retry_v2=?
          where read_key=? and fence=? and due>clock_timestamp() and retry_v2 is not null
          """,r.status,canonical(without(pin,"request").put("reason",reason)),key,lease.fence);
      return closed==1?r:new LotRuntime.Transient(null);
    }
    boolean integrity=failure instanceof CodelistV2Index.Integrity;
    var after=LotFailure.of(failure).after();
    long delay=Math.max(LotRetry.delay(lease.attempt,null),after==null?0:RetryPolicy.seconds(after));
    var incident=db.query("""
        update ouf_ingestion.codelist_read set
          incident_open=? or incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours',
          due=clock_timestamp()+greatest(?,case when ? or incident_open or attempts>=128 or started_at<=clock_timestamp()-interval '24 hours'
            then 900 else 0 end)*interval '1 second'
        where read_key=? and fence=? and retry_v2 is not null and refused is null
        returning incident_open
        """,(rs,n)->rs.getBoolean(1),integrity,delay,integrity,key,lease.fence);
    if(integrity || incident.contains(true))delay=Math.max(delay,900);
    return new LotRuntime.Transient(java.time.Duration.ofSeconds(delay));
  }
  private void complete(String key,Lease lease){
      db.update("""
          insert into ouf_ingestion.codelist_read_history(read_key,fence,started_at,attempts,cumulative)
          select read_key,fence,started_at,attempts,cumulative from ouf_ingestion.codelist_read
          where read_key=? and fence=? and attempts>1
          """,key,lease.fence);
      if(db.update("""
          update ouf_ingestion.codelist_read set attempts=0,started_at=null,incident_open=false,due=clock_timestamp()
          where read_key=? and fence=?
          """,key,lease.fence)!=1)throw new LotRuntime.Transient(null);
  }
  private Optional<JsonNode> cached(String source,String digest){
    return db.query("""
        select content,available from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=?
        """,(rs,i)->{
          if(!rs.getBoolean(2))throw new LotRuntime.Transient(null);
          var content=parse(rs.getBytes(1));
          require(digest.equals(h(content)));
          return content;
        },tenant,source,digest).stream().findFirst();
  }
  private Optional<JsonNode> cachedV2(String source,String digest){
    try{return cached(source,digest);}
    catch(IllegalArgumentException corrupt){return Optional.empty();}
  }
  private void install(String source,String digest,JsonNode content){
    install(source,digest,content,false);
  }
  private void install(String source,String digest,JsonNode content,boolean repair){
    require(digest.equals(h(content)));
    var bytes=canonical(content);
    tx.executeWithoutResult(status->{
      db.queryForList("select pg_advisory_xact_lock(hashtextextended(?,0))",h(arr().add(tenant).add("artifact")));
      if((repair?cachedV2(source,digest):cached(source,digest)).isPresent())return;
      // Replace damaged bytes atomically only with the verified bytes of that same digest.
      // An unavailable artifact is outside this repair path.
      if(repair)db.update("""
          delete from ouf_ingestion.codelist_artifact
          where tenant=? and source_id=? and digest=? and available
          """,tenant,source,digest);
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
