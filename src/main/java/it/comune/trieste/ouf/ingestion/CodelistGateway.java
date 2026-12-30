package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistExchange.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.http.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.ingestion.codelist-v1-enabled",havingValue="true")
final class CodelistGateway implements CodelistPrepublicationReader.Source,CodelistRecoveryWorker.Owner {
  private final Environment env;
  private volatile HttpClient http=GatewayHttp.client(Duration.ofSeconds(3),null);
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void gatewayTls(org.springframework.boot.ssl.SslBundles bundles){
    GatewayHttp.watch(bundles,bundle->http=GatewayHttp.client(Duration.ofSeconds(3),bundle));
  }
  CodelistGateway(Environment env){this.env=env;}

  static void check(JsonNode request,JsonNode reply,long fence){
    var scope=request.has("target")?request.required("target"):request;
    require(reply.path("authorized").isBoolean() && reply.path("authorized").booleanValue()
        && h(request).equals(str(reply,"requestHash"))
        && str(scope,"generation").equals(str(reply,"generation"))
        && reply.path("fence").isIntegralNumber() && reply.path("fence").canConvertToLong()
        && reply.path("fence").longValue()==fence);
    if(request.has("target") && reply.has("status") && !reply.has("healthy")){
      validate("readResult",reply);
      if("CURRENT".equals(str(reply,"status"))){
        same(request,reply,"origin","target","originalRef");
        target(request,reply.required("published"));
        // READ binds the descriptor to the same revision the resolver verifies against the index.
        same(reply.required("descriptor"),reply.at("/published/rule/vocabulary"),"revisionId");
      }
    }
  }

  static JsonNode command(String operation,JsonNode request,long fence,String cursor,boolean probe){
    var body=obj().put("action",probe?"PROBE":operation);
    if(fence<=Integer.MAX_VALUE)body.put("fence",(int)fence);else body.put("fence",fence);
    body.set("request",request);
    var pin=body;
    if(probe){
      body.put("operation",operation).put("dependency",switch(operation){
        case "READ" -> "UDP";
        case "RECHECK" -> "INGESTION";
        default -> "SOURCE";
      });
      pin=body.putObject("pin");
    }
    if("SNAPSHOT".equals(operation))pin.put("cursor",cursor);
    return body;
  }
  static JsonNode verify(JsonNode body,JsonNode reply){
    var request=body.required("request");
    if(body.has("pin") || reply.has("healthy")){
      try{
        require("PROBE".equals(str(body,"action")));
        check(request,reply,body.required("fence").longValue());
        same(body,reply,"dependency","operation","pin");
        if("MANDATE".equals(str(body,"operation"))){
          require(!request.has("target") && body.required("fence").longValue()>0);
          if(reply.has("contract"))validateTerminalMandate(reply);
          else validate("readyMANDATE",reply);
        }else if(reply.has("contract")){
          require("READ".equals(str(body,"operation")) && request.has("target"));
          validateTerminalRead(reply);
        }else require(reply.path("healthy").isBoolean() && reply.path("healthy").booleanValue()
            && "CURRENT".equals(reply.path("status").textValue()));
      }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
        throw new LotRuntime.Transient(null);
      }
      return reply;
    }
    check(request,reply,body.required("fence").longValue());
    if("SNAPSHOT".equals(str(body,"action"))){
      same(body,reply,"cursor");
      var page=reply.required("page");
      same(request,page,"epoch","schemaVersion","fieldsSha256","collection");
      CodelistExchange.nextSnapshot(page);
    }
    return reply;
  }
  private JsonNode call(String op,JsonNode request,long fence,String cursor,boolean probe){
    boolean firstLot="MANDATE".equals(op) || "SNAPSHOT".equals(op);
    try{
      require(str(request,"tenant").equals(env.getProperty("ouf.ingestion.activation.tenant-id")));
      var body=command(op,request,fence,cursor,probe);
      return verify(body,post((probe?"PROBE_":"")+op,body));
    }catch(Refusal rejected){
      // A relay status alone cannot prove withdrawal or invalidate the admitted first lot.
      if(!firstLot)throw rejected;
      throw new LotRuntime.Transient(rejected.after,null,rejected.status);
    }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
      if(!firstLot)throw invalid;
      throw new LotRuntime.Transient(null);
    }
  }
  public boolean authorized(JsonNode mandate){
    return "CURRENT".equals(str(call("MANDATE",mandate,0,null,false),"status"));
  }
  public JsonNode probeMandate(JsonNode mandate,long fence){
    return call("MANDATE",mandate,fence,null,true);
  }
  public JsonNode authorizedSnapshot(JsonNode mandate,String cursor,long fence){
    return call("SNAPSHOT",mandate,fence,cursor,false).required("page");
  }
  public JsonNode read(JsonNode request,long fence){return call("READ",request,fence,null,false);}
  public JsonNode probeRead(JsonNode request,long fence){
    try{return call("READ",request,fence,null,true);}
    catch(Refusal rejected){
      // Older relays can reject an unknown probe response with 409 or 413. Neither proves withdrawal.
      throw new LotRuntime.Transient(rejected.after,null,rejected.status);
    }
  }
  public String probe(String operation,JsonNode request,String cursor,long fence){
    var reply=call(operation,request,fence,cursor,true);
    if(!reply.path("healthy").booleanValue())throw new LotRuntime.Transient(null);
    return h(reply);
  }

  JsonNode post(String name,JsonNode body){
    var route=ROUTES.required(name);
    require("I".equals(str(route,"from")));
    if(org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
      throw new IllegalStateException("ING_CODELIST_TRANSACTION_ACTIVE");
    boolean v2=CodelistV2Exchange.selected(body);
    if(v2)CodelistV2Exchange.request(name,body,List.of());
    else request(name,body,List.of());
    var prefix="ouf.ingestion.codelist-"+switch(name){
      case "MANIFEST_I","PAGE_I" -> "semantic";
      case "MANDATE" -> "first-lot";
      case "READ" -> "recovery";
      default -> name.startsWith("ARTIFACT_")?"artifact":name.toLowerCase(Locale.ROOT).replace('_','-');
    };
    var address=env.getProperty(prefix+(prefix.endsWith("-semantic")?"-index-url":"-url"),"");
    var token=env.getProperty(prefix+"-token-file","");
    if(address.isBlank() || token.isBlank())throw new LotRuntime.Transient(null);
    HttpRequest req;
    var bytes=canonical(body);
    try{
      var uri=URI.create(address);
      require("https".equals(uri.getScheme()) && uri.getHost()!=null && uri.getUserInfo()==null
          && uri.getQuery()==null && uri.getFragment()==null && str(route,"path").equals(uri.getRawPath()));
      req=HttpRequest.newBuilder(uri).timeout(ExchangeDeadline.limit(ExchangeDeadline.CSV))
          .header("Content-Type","application/json")
          .header("Authorization","Bearer "+WorkloadTokenFile.read(Path.of(token)))
          .POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build();
    }catch(IllegalArgumentException configuration){throw new LotRuntime.Transient(null);}
    boolean mandate="PROBE_MANDATE".equals(name) || "MANDATE".equals(name);
    boolean firstLot=mandate || "SNAPSHOT".equals(name) || "PROBE_SNAPSHOT".equals(name);
    // The body can exceed its limit or be interrupted after the peer has specified a retry time.
    var retry=new java.util.concurrent.atomic.AtomicReference<Duration>();
    var deadline=ExchangeDeadline.after(req.timeout().orElseThrow());
    var exchange=http.<byte[]>sendAsync(req,info->{
      retry.set(retryAfter(GatewayHttp.headers(info.headers()).allValues("Retry-After")));
      return info.statusCode()==200
          ?new ExecutionGatewayClient.BoundedBody(v2?CodelistV2Exchange.MAX_BYTES:route.required("responseBytes").intValue())
          :ExecutionGatewayClient.errorBody(0);
    });
    try{
      var result=new GatewayHttp.Reply(exchange.get(Math.max(0,deadline.left()),TimeUnit.NANOSECONDS));
      var after=retryAfter(result.headers().allValues("Retry-After"));
      if(firstLot && result.statusCode()==200 && after!=null)throw new LotRuntime.Transient(after);
      if(v2 && result.statusCode()!=200 && !CodelistV2Exchange.terminal(result.statusCode()))
        throw new LotRuntime.Transient(after);
      status(result.statusCode(),result.headers().allValues("Retry-After"));
      if(!result.headers().allValues("Cache-Control").equals(List.of("no-store"))
          || !result.headers().allValues("Content-Type").equals(List.of("application/json")))
        throw new LotRuntime.Transient(after);
      JsonNode bodyReceived;
      try{bodyReceived=PeriodicPreflight.parseObject(result.body());}
      catch(IllegalArgumentException malformed){throw new LotRuntime.Transient(after);}
      try{
        if(v2)return bodyReceived;
        return response(name,result.statusCode(),bodyReceived);
      }catch(IllegalArgumentException | FrozenContractValidator.ContractViolation malformed){
        if(name.startsWith("PROBE_") || firstLot || "READ".equals(name) && bodyReceived.has("healthy"))
          throw new LotRuntime.Transient(after);
        throw malformed;
      }
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw new LotRuntime.Transient(retry.get());
    }catch(ExecutionException | TimeoutException unavailable){
      if(firstLot || retry.get()!=null)throw new LotRuntime.Transient(retry.get());
      if(unavailable.getCause() instanceof java.io.IOException io && "ING_RESPONSE_LIMIT".equals(io.getMessage()))
        throw v2?new Refusal(422,"LIMIT"):new Refusal(413);
      throw new LotRuntime.Transient(null);
    }finally{exchange.cancel(true);}
  }
}
