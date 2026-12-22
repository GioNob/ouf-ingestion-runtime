package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.http.*;
import java.nio.file.Path;
import java.time.*;
import java.util.List;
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
    require(!tenant.isBlank() && tenant.equals(scope)
        && !org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive());
    var request=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash")).put("ordinal",ordinal);
    request.putArray("extensions").add(CodelistResolver.PROFILE);
    return request;
  }

  // Exactly one pinned request, bypassing cache and assembly. No staging writes.
  boolean probe(String scope,Target target){
    var pin=target.pin();
    int ordinal=pin.required("ordinal").intValue();
    if(target.operation()==Operation.MANIFEST && ordinal==-1){
      checkManifest(pin,post(request(scope,pin,-1)));
      return true;
    }
    require(target.operation()==Operation.PAGE && ordinal>=0 && ordinal<4096);
    var items=post(request(scope,pin,ordinal)).required("concepts");
    return items.isArray() && !items.isEmpty() && items.size()<=256 && str(pin,"digest").equals(h(items));
  }

  JsonNode read(String scope,String source,JsonNode pin,Consumer<Target> route){
    try{
      var resource=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash"));
      route.accept(new Target(Operation.MANIFEST,resource.deepCopy().put("ordinal",-1)));
      var manifest=post(request(scope,pin,-1));
      return assemble(pin,manifest,(ordinal,digest)->{
        var page=new Target(Operation.PAGE_LOOKUP,obj().put("digest",digest));
        route.accept(page);
        var rows=db.query("select content,available from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=?",
            (rs,i)->{require(rs.getBoolean(2));return parse(rs.getBytes(1));},scope,source,digest);
        if(!rows.isEmpty())return rows.getFirst();
        route.accept(new Target(Operation.PAGE,resource.deepCopy().put("ordinal",ordinal.intValue()).put("digest",digest)));
        var items=post(request(scope,pin,ordinal)).required("concepts");
        require(items.isArray() && items.size()<=256 && digest.equals(h(items)));
        route.accept(new Target(Operation.PAGE_STORE,page.pin()));
        int inserted=db.update("""
            insert into ouf_ingestion.codelist_artifact(tenant,source_id,digest,content,available)
            values(?,?,?,?,true) on conflict do nothing
            """,scope,source,digest,canonical(items));
        require(inserted==1);
        return items;
      });
    }catch(LotRuntime.Transient retry){throw retry;}
    catch(RuntimeException unavailable){throw new LotRuntime.Transient(null);}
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
    return post(http,url,token,body);
  }
  static JsonNode post(HttpClient http,String url,String token,JsonNode body){
    var uri=URI.create(url);
    require("https".equals(uri.getScheme()) && uri.getHost()!=null && uri.getUserInfo()==null
        && uri.getQuery()==null && uri.getFragment()==null && !token.isBlank());
    var request=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10))
        .header("Content-Type","application/json")
        .header("Authorization","Bearer "+WorkloadTokenFile.read(Path.of(token)))
        .POST(HttpRequest.BodyPublishers.ofByteArray(canonical(body))).build();
    var exchange=http.<byte[]>sendAsync(request,info->info.statusCode()==200
        ?new ExecutionGatewayClient.BoundedBody(4*1024*1024)
        :HttpResponse.BodySubscribers.replacing(new byte[0]));
    try{
      var response=exchange.get(10,TimeUnit.SECONDS);
      if(response.statusCode()!=200)throw new LotRuntime.Transient(
          RetryPolicy.serverWait(response.headers(),Instant.now(),1,Long.MAX_VALUE/2));
      return parse(response.body());
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw new LotRuntime.Transient(null);
    }catch(java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unavailable){
      throw new LotRuntime.Transient(null);
    }finally{exchange.cancel(true);}
  }
}
