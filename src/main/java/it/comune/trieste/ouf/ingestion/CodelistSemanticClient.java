package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Read-only Semantic index route. Only the authenticated manifest selects reusable pages. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.codelist-semantic-enabled",havingValue="true")
final class CodelistSemanticClient {
  private final JdbcTemplate db;
  private final String tenant,url,token;
  private final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
      .followRedirects(HttpClient.Redirect.NEVER).build();

  CodelistSemanticClient(JdbcTemplate db,
      @Value("${ouf.ingestion.activation.tenant-id:}") String tenant,
      @Value("${ouf.ingestion.codelist-semantic-index-url:}") String url,
      @Value("${ouf.ingestion.codelist-semantic-token-file:}") String token){
    this.db=db;
    this.tenant=tenant;
    this.url=url;
    this.token=token;
  }

  private JsonNode request(String scope,JsonNode pin,int ordinal){
    if(tenant.isBlank() || !tenant.equals(scope)
        || org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
      throw new LotRuntime.Transient(null);
    var request=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash")).put("ordinal",ordinal);
    request.putArray("extensions").add(CodelistResolver.PROFILE);
    return request;
  }

  // Exactly one pinned request, bypassing cache and assembly. No staging writes.
  boolean probe(CodelistRecoveryRepository.Claim claim){
    var scope=claim.tenant();
    var target=claim.target();
    var pin=target.pin();
    int ordinal=pin.required("ordinal").intValue();
    if(target.operation()==Operation.MANIFEST && ordinal==-1){
      checkManifest(pin,post(request(scope,pin,-1),claim));
      return true;
    }
    require(target.operation()==Operation.PAGE && ordinal>=0 && ordinal<4096);
    var items=post(request(scope,pin,ordinal),claim).required("concepts");
    verifyPage(items,pin);
    return true;
  }

  interface Progress extends Consumer<Target> {
    JsonNode saved();
    void save(JsonNode manifest,int next,long bytes);
    void storing(Target target,JsonNode items);
  }

  static void verifyPage(JsonNode items,JsonNode pin){
    require(matchesPage(items,pin));
  }

  private static boolean matchesPage(JsonNode items,JsonNode pin){
    return items!=null && items.isArray() && !items.isEmpty() && items.size()<=256
        && items.size()==pin.required("count").intValue() && str(pin,"digest").equals(h(items));
  }

  private static JsonNode cachedPage(byte[] content){
    try{return parse(content);}
    catch(IllegalArgumentException corrupt){return JSON.missingNode();}
  }

  static JsonNode lookup(JdbcTemplate db,String scope,String source,JsonNode pin){
    var rows=db.query("""
        select content,available from ouf_ingestion.codelist_artifact
        where tenant=? and source_id=? and digest=?
        """,(rs,i)->{
          if(!rs.getBoolean(2))throw new LotRuntime.Transient(null);
          return cachedPage(rs.getBytes(1));
        },scope,source,str(pin,"digest"));
    return rows.isEmpty() || !matchesPage(rows.getFirst(),pin)?null:rows.getFirst();
  }

  static void store(JdbcTemplate db,String scope,String source,JsonNode pin,JsonNode items){
    verifyPage(items,pin);
    int written=db.update("""
        insert into ouf_ingestion.codelist_artifact as cached(tenant,source_id,digest,content,available)
        values(?,?,?,?,true) on conflict (tenant,source_id,digest) do update
        set content=excluded.content where cached.available
        """,scope,source,str(pin,"digest"),canonical(items));
    if(written==0)throw new LotRuntime.Transient(null);
  }

  // Rehydrate verified pages in bounded sets, only after advancing the durable frontier.
  static Map<String,JsonNode> batch(JdbcTemplate db,String scope,String source,JsonNode pages){
    var rows=db.query("""
        select digest,content from ouf_ingestion.codelist_artifact
        where tenant=? and source_id=? and available and digest in
          (select p->>'hash' from jsonb_array_elements(?::jsonb) p)
        """,(rs,i)->Map.entry(rs.getString(1),cachedPage(rs.getBytes(2))),scope,source,pages.toString());
    var result=new HashMap<String,JsonNode>();
    rows.forEach(row->result.put(row.getKey(),row.getValue()));
    for(var page:pages){
      String digest=str(page,"hash");
      if(!matchesPage(result.get(digest),pagePin(page)))result.remove(digest);
    }
    return result;
  }

  private static ObjectNode pagePin(JsonNode page){
    return obj().put("digest",str(page,"hash")).put("count",page.required("count").intValue());
  }

  private JsonNode fetchPage(String scope,String source,ObjectNode resource,int ordinal,ObjectNode expected,
                             Consumer<Target> route){
    var requestPin=resource.deepCopy().put("ordinal",ordinal).setAll(expected);
    route.accept(new Target(Operation.PAGE,requestPin));
    var items=post(request(scope,resource,ordinal)).required("concepts");
    verifyPage(items,expected);
    var target=new Target(Operation.PAGE_STORE,expected);
    if(route instanceof Progress progress)progress.storing(target,items);
    else route.accept(target);
    store(db,scope,source,expected,items);
    return items;
  }

  JsonNode read(String scope,String source,JsonNode pin,Consumer<Target> route){
    Progress progress=route instanceof Progress p?p:null;
    var saved=progress==null?null:progress.saved();
    var resource=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash"));
    JsonNode manifest;
    if(saved==null){
      route.accept(new Target(Operation.MANIFEST,resource.deepCopy().put("ordinal",-1)));
      manifest=post(request(scope,pin,-1));
      checkManifest(pin,manifest);
      if(progress!=null)progress.save(manifest,0,0);
    }else{
      manifest=saved.required("manifest");
      checkManifest(pin,manifest);
    }
    var pages=manifest.required("pages");
    int next=saved==null?0:saved.required("next").intValue();
    long bytes=saved==null?0:saved.required("bytes").longValue();
    require(next>=0 && next<=pages.size());
    var verified=new JsonNode[pages.size()];
    for(int i=next;i<pages.size();i++){
      var page=pages.get(i);
      var expected=pagePin(page);
      route.accept(new Target(Operation.PAGE_LOOKUP,expected));
      var items=lookup(db,scope,source,expected);
      if(items==null)items=fetchPage(scope,source,resource,i,expected,route);
      bytes+=canonical(items).length;
      require(bytes<=64L*1024*1024);
      verified[i]=items;
      if(progress!=null)progress.save(manifest,i+1,bytes);
    }
    for(int start=0;start<next;start+=32){
      var group=arr();
      int end=Math.min(next,start+32);
      for(int i=start;i<end;i++)group.add(pages.get(i));
      route.accept(new Target(Operation.PAGE_LOOKUP,obj().set("pages",group)));
      var values=batch(db,scope,source,group);
      for(int i=start;i<end;i++){
        var page=pages.get(i);
        var items=values.get(str(page,"hash"));
        verified[i]=items!=null?items:fetchPage(scope,source,resource,i,pagePin(page),route);
      }
    }
    return assemble(pin,manifest,(i,digest)->verified[i]);
  }

  private static void checkManifest(JsonNode pin,JsonNode manifest){
    require(str(pin,"indexHash").equals(str(manifest,"indexHash"))
        && str(pin,"indexRef").equals(str(manifest,"indexRef"))
        && "IRI_UTF16".equals(str(manifest,"order")) && manifest.path("complete").asBoolean());
    var pages=manifest.required("pages");
    require(pages.isArray() && pages.size()<=4096);
    long count=0;
    for(int i=0;i<pages.size();i++){
      var page=pages.get(i);
      int size=page.path("count").asInt(-1);
      require(page.path("ordinal").asInt(-1)==i && size>0 && size<=256
          && str(page,"hash").matches("sha256:[0-9a-f]{64}"));
      count+=size;
    }
    require(count==manifest.path("conceptCount").asLong(-1));
  }
  static JsonNode assemble(JsonNode pin,JsonNode manifest,BiFunction<Integer,String,JsonNode> fetch){
    checkManifest(pin,manifest);
    var pages=manifest.required("pages");
    var index=without(manifest,"pages");
    index.remove(List.of("indexHash","order"));
    var concepts=index.putArray("concepts");
    long bytes=0;
    for(int i=0;i<pages.size();i++){
      var page=pages.get(i);
      String digest=str(page,"hash");
      var items=fetch.apply(i,digest);
      require(items.isArray() && items.size()>0 && items.size()<=256
          && items.size()==page.path("count").asInt(-1) && digest.equals(h(items)));
      bytes+=canonical(items).length;
      require(bytes<=64L*1024*1024);
      items.forEach(concepts::add);
    }
    require(concepts.size()==index.path("conceptCount").asInt(-1) && str(pin,"indexHash").equals(h(index)));
    var snapshot=obj();
    for(String k:List.of("schemeIri","edition","revisionId","concepts"))snapshot.set(k,index.required(k));
    require(h(snapshot).equals(str(pin,"snapshotHash")));
    return index;
  }

  JsonNode post(JsonNode body){
    return post(body,null);
  }
  JsonNode post(JsonNode body,CodelistRecoveryRepository.Claim probe){
    return post(db,http,url,token,body,probe);
  }
  static JsonNode post(JdbcTemplate db,HttpClient http,String url,String token,JsonNode body,CodelistRecoveryRepository.Claim probe){
    HttpRequest request;
    try{
      var uri=URI.create(url);
      require("https".equals(uri.getScheme()) && uri.getHost()!=null && uri.getUserInfo()==null
          && uri.getQuery()==null && uri.getFragment()==null && !token.isBlank());
      request=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10))
          .header("Content-Type","application/json")
          .header("Authorization","Bearer "+WorkloadTokenFile.read(Path.of(token)))
          .POST(HttpRequest.BodyPublishers.ofByteArray(canonical(body))).build();
    }catch(IllegalArgumentException configuration){throw new LotRuntime.Transient(null);}
    CodelistRecoveryRepository.beforeSend(db,probe);
    var exchange=http.<byte[]>sendAsync(request,info->info.statusCode()==200
        ?new ExecutionGatewayClient.BoundedBody(4*1024*1024)
        :HttpResponse.BodySubscribers.replacing(new byte[0]));
    try{
      var response=exchange.get(10,TimeUnit.SECONDS);
      if(response.statusCode()!=200)throw new LotRuntime.Transient(
          RetryPolicy.serverWait(response.headers(),CodelistRecoveryRepository.now(db),1,Long.MAX_VALUE/2));
      return parse(response.body());
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw new LotRuntime.Transient(null);
    }catch(java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unavailable){
      throw new LotRuntime.Transient(null);
    }finally{exchange.cancel(true);}
  }
}
