package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.time.*;
import java.util.concurrent.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

/**
 * Concrete governed Gateway client. It calls only the configured OUF Gateway endpoint;
 * source URLs and credentials never cross the adapter boundary.
 */
@Service
@ConditionalOnProperty(name="ouf.ingestion.gateway.base-url")
public final class HttpGatewaySourceClient implements RuntimePorts.GatewaySourcePort {
  private volatile HttpClient http;private final URI endpoint;private final ObjectMapper json;private final Duration requestTimeout;private final int maxResponseBytes;private final GatewayPacing pacing;

  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void gatewayTls(org.springframework.boot.ssl.SslBundles bundles){
    var timeout=http.connectTimeout().orElseThrow();
    GatewayHttp.watch(bundles,bundle->http=GatewayHttp.client(timeout,bundle));
  }

  public HttpGatewaySourceClient(ObjectMapper json,String endpoint,long connectTimeoutMs,long requestTimeoutMs,int maxResponseBytes){
    this(json,endpoint,connectTimeoutMs,requestTimeoutMs,maxResponseBytes,new GatewayPacing(key->null));
  }

  @org.springframework.beans.factory.annotation.Autowired
  public HttpGatewaySourceClient(ObjectMapper json,
      @Value("${ouf.ingestion.gateway.base-url}") String endpoint,
      @Value("${ouf.ingestion.gateway.connect-timeout-ms:5000}") long connectTimeoutMs,
      @Value("${ouf.ingestion.gateway.request-timeout-ms:30000}") long requestTimeoutMs,
      @Value("${ouf.ingestion.gateway.max-response-bytes:50000000}") int maxResponseBytes,GatewayPacing pacing){
    this(GatewayHttp.client(positive(connectTimeoutMs,"ING_GATEWAY_CONNECT_TIMEOUT_INVALID"),null),uri(endpoint),json,positive(requestTimeoutMs,"ING_GATEWAY_REQUEST_TIMEOUT_INVALID"),maxResponseBytes,pacing);
  }

  HttpGatewaySourceClient(HttpClient http,URI endpoint,ObjectMapper json,Duration requestTimeout,int maxResponseBytes,GatewayPacing pacing){
    this.http=Objects.requireNonNull(http);this.endpoint=validate(endpoint);this.json=Objects.requireNonNull(json);this.requestTimeout=Objects.requireNonNull(requestTimeout);this.pacing=Objects.requireNonNull(pacing);
    if(requestTimeout.isZero()||requestTimeout.isNegative())throw new IllegalArgumentException("ING_GATEWAY_REQUEST_TIMEOUT_INVALID");
    if(maxResponseBytes<1)throw new IllegalArgumentException("ING_GATEWAY_MAX_RESPONSE_INVALID");this.maxResponseBytes=maxResponseBytes;
  }

  @Override public RuntimePorts.SourcePage fetchPage(String binding,Map<String,Object> request,String correlation,Duration timeout){
    var maximum=timeout.compareTo(requestTimeout)<0?timeout:requestTimeout;
    return new RuntimePorts.SourcePage(fetch(binding,request,correlation,maximum),null,null);
  }
  @Override public byte[] fetch(String governedBindingRef,Map<String,Object> request,String correlationId){
    return fetch(governedBindingRef,request,correlationId,requestTimeout);
  }
  private byte[] fetch(String governedBindingRef,Map<String,Object> request,String correlationId,Duration maximum){
    if(governedBindingRef==null||!governedBindingRef.startsWith("gateway://"))throw failure("ING_GATEWAY_BINDING_REQUIRED",AdapterSpi.ErrorClass.CONFIGURATION,null);
    if(request==null)throw failure("ING_GATEWAY_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION,null);
    if(correlationId==null||!correlationId.matches("[A-Za-z0-9._:-]{1,128}"))throw failure("ING_GATEWAY_CORRELATION_INVALID",AdapterSpi.ErrorClass.CONFIGURATION,null);
    byte[] body;try{body=json.writeValueAsBytes(Map.of("bindingRef",governedBindingRef,"parameters",request,"correlationId",correlationId));}catch(Exception e){throw failure("ING_GATEWAY_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION,null);}
    var outbound=HttpRequest.newBuilder(endpoint).timeout(ExchangeDeadline.limit(maximum))
        .header("Content-Type","application/json").header("Accept","application/octet-stream, application/json, application/xml")
        .header("X-Correlation-ID",correlationId).POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
    var deadline=ExchangeDeadline.after(outbound.timeout().orElseThrow());
    var pending=http.sendAsync(outbound,info->info.statusCode()>=200 && info.statusCode()<300
        ?new ExecutionGatewayClient.BoundedBody(maxResponseBytes):ExecutionGatewayClient.errorBody(0));
    try{
      var response=new GatewayHttp.Reply(pending.get(Math.max(0,deadline.left()),TimeUnit.NANOSECONDS));
      int status=response.statusCode();
      if(status>=200 && status<300)return response.body();
      if(ExchangeScope.active())throw CodelistExchange.failure(status,response.headers().allValues("Retry-After"),"ING_GATEWAY_"+status);
      throw classified(status,response.headers());
    }catch(InterruptedException stopped){
      Thread.currentThread().interrupt();
      throw failure("ING_GATEWAY_INTERRUPTED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,null);
    }catch(ExecutionException | TimeoutException | CancellationException lost){
      if(lost.getCause() instanceof IOException io && "ING_RESPONSE_LIMIT".equals(io.getMessage()))
        throw failure("ING_GATEWAY_RESPONSE_TOO_LARGE",AdapterSpi.ErrorClass.DATA,null);
      String code=lost.getCause() instanceof IOException io && !(io instanceof HttpTimeoutException || io instanceof ConnectException)
          ?"ING_GATEWAY_IO_FAILURE":"ING_GATEWAY_UNAVAILABLE";
      throw failure(code,AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(null,GatewayPacing.NO_HEADERS));
    }finally{pending.cancel(true);}
  }

  private RuntimePorts.GatewayFailure classified(int status,HttpHeaders headers){
    Duration wait=RetryPolicy.waitForService(status)?pacing.retryDelay(null,headers):null;
    return RuntimePorts.GatewayFailure.http("ING_GATEWAY_",status,wait,null);
  }

  private static RuntimePorts.GatewayFailure failure(String code,AdapterSpi.ErrorClass type,Duration retry){return new RuntimePorts.GatewayFailure(code,type,retry);}
  private static Duration positive(long millis,String code){if(millis<1)throw new IllegalArgumentException(code);return Duration.ofMillis(millis);}
  private static URI uri(String value){try{return URI.create(value);}catch(Exception e){throw new IllegalArgumentException("ING_GATEWAY_ENDPOINT_INVALID",e);}}
  private static URI validate(URI value){if(value==null||value.getUserInfo()!=null||value.getFragment()!=null||!Set.of("http","https").contains(value.getScheme())||value.getHost()==null)throw new IllegalArgumentException("ING_GATEWAY_ENDPOINT_INVALID");return value;}
}
