package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.nio.ByteBuffer;
import java.util.concurrent.*;
import java.util.concurrent.Flow;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
public class PublicationGatewayClient implements RuntimePorts.ActiveBundlePort,RuntimePorts.SemanticPort,RuntimePorts.HistoricalBundlePort {
 private final ReferenceBatch references;
 private final GatewayPacing pacing;
 private static final String CANDIDATE="ouf.onboarding.lot-candidate.read";
 private static final String HEAD_SCOPE="ouf.udp.lot.ingestion.head.read";
 // The existing verifier performs synchronous reads, including paged Semantic resolution.
 // Keep the fence local to this invocation, never to the shared client or the HTTP executor.
 private final ThreadLocal<PeriodicReads> periodicReads=new ThreadLocal<>();
 private static final class PeriodicReads {
   final Runnable renew;
   long revision;
   PeriodicReads(Runnable renew){this.renew=renew;}
 }
 record VerifiedSlot(long revision,java.time.Instant until,com.fasterxml.jackson.databind.JsonNode head) {}

 VerifiedSlot verifySlot(PublishedActivation activation,PeriodicPreflight proof,
     MappingInstallation installation,Runnable renew){
   LotJson.require(periodicReads.get()==null && tenant.equals(activation.tenantId()));
   var reads=new PeriodicReads(renew);
   periodicReads.set(reads);
   try {
     var until=installation.verifyPeriodicPublication(activation,proof);
     LotJson.require(reads.revision>0);
     var head=lotHead(proof.scope(),installation.credentials);
     installation.authority.preventive(proof);
     return new VerifiedSlot(reads.revision,until,head);
   } finally {periodicReads.remove();}
 }

 com.fasterxml.jackson.databind.JsonNode lotHead(com.fasterxml.jackson.databind.JsonNode scope,LotCredentials credentials){
   return lotHead(scope,PeriodicSlot.PARTITION,credentials);
 }
 com.fasterxml.jackson.databind.JsonNode lotHead(com.fasterxml.jackson.databind.JsonNode scope,String partition,LotCredentials credentials){
   LotJson.require(tenant.equals(LotJson.str(scope,"tenant")));
   byte[] query=LotJson.canonical(LotJson.obj().put("partitionKey",partition).set("scope",scope));
   LotJson.require(query.length<=4096);
   return LotJson.JSON.valueToTree(exchange("/api/internal/v1/udp/lot-head/INGESTION",query,200,65536,credentials,HEAD_SCOPE));
 }
 com.fasterxml.jackson.databind.JsonNode candidate(com.fasterxml.jackson.databind.JsonNode request,LotCredentials credentials){
   byte[] query=LotJson.canonical(request);
   LotJson.require(query.length<=4096 && tenant.equals(LotJson.str(request.required("scope"),"tenant")));
   return LotJson.JSON.valueToTree(exchange("/api/internal/v1/onboarding/lot-candidates/resolve",query,200,4096,
       credentials,CANDIDATE));
 }
 private static final String GRANT="ouf.onboarding.lot-grant.request", RECEIPT="ouf.source.api.run-receipt.report";

 com.fasterxml.jackson.databind.JsonNode grant(com.fasterxml.jackson.databind.JsonNode request,LotCredentials credentials){
   return periodicWrite("/api/internal/v1/onboarding/lot-grants",request,credentials,GRANT);
 }
 void receipt(String source,com.fasterxml.jackson.databind.JsonNode body,LotCredentials credentials){
   LotJson.require(!source.isBlank() && !source.equals(".") && !source.equals("..") && !source.contains("/"));
   PeriodicAssent.acknowledged(body,periodicWrite("/api/internal/v1/onboarding/source-api/run-receipts/"+escape(source),
       body,credentials,RECEIPT));
 }
 private com.fasterxml.jackson.databind.JsonNode periodicWrite(String path,com.fasterxml.jackson.databind.JsonNode body,
     LotCredentials credentials,String scope){
   byte[] bytes=LotJson.canonical(body);
   LotJson.require(bytes.length<=PeriodicPreflight.MAX_BYTES);
   boolean csvGrant=GRANT.equals(scope) && body.isObject() && body.size()==4 && body.has("publicationId")
       && body.has("lot") && body.has("commandHash") && body.has("base");
   return LotJson.JSON.valueToTree(exchange(path,bytes,200,1048576,credentials,scope,csvGrant));
 }
 private static final int MAX_RESPONSE_BYTES=2*1024*1024;
 private static final int MAX_CONFIGURATION_RESPONSE_BYTES=3*1024*1024;
 private static final int MAX_PUBLICATION_PAGE_SIZE=20;
 private static final String RESPONSE_TOO_LARGE="ING_PUBLICATION_RESPONSE_TOO_LARGE";
 private final ObjectMapper json;private final URI gateway;private final Path tokenFile;private final String tenant;private final Transport transport;
 @Autowired
 public PublicationGatewayClient(ObjectMapper json,@Value("${ouf.ingestion.activation.gateway-url}") String gateway,@Value("${ouf.ingestion.activation.token-file}") String token,@Value("${ouf.ingestion.activation.tenant-id}") String tenant,GatewayPacing pacing){
  this(json,gateway,token,tenant,HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
      .followRedirects(HttpClient.Redirect.NEVER).build()::sendAsync,pacing);
 }
 PublicationGatewayClient(ObjectMapper json,String gateway,String token,String tenant,Transport transport){
  this(json,gateway,token,tenant,transport,new GatewayPacing(key->null));
 }
 PublicationGatewayClient(ObjectMapper json,String gateway,String token,String tenant){
  this(json,gateway,token,tenant,new GatewayPacing(key->null));
 }
 PublicationGatewayClient(ObjectMapper json,String gateway,String token,String tenant,Transport transport,GatewayPacing pacing){
  this.pacing=pacing;this.references=new ReferenceBatch(json,this,pacing);
  this.json=json;this.gateway=URI.create(gateway);this.tokenFile=Path.of(token);this.tenant=tenant;this.transport=transport;
  if(!Set.of("http","https").contains(this.gateway.getScheme())||this.gateway.getHost()==null||this.gateway.getUserInfo()!=null||this.gateway.getQuery()!=null||this.gateway.getFragment()!=null||!Set.of("","/").contains(this.gateway.getPath())||tenant.isBlank())throw new IllegalArgumentException("ING_ACTIVATION_GATEWAY_INVALID");
 }
 public Page discover(String after){
  String cursorQuery="&after="+escape(after);
  for(int limit=MAX_PUBLICATION_PAGE_SIZE;;limit/=2){
   Map<String,Object> page;
   try{
    page=getConfiguration("/api/onboarding/v1/runtime/publications?limit="+limit+cursorQuery);
   }catch(PublicationResponseTooLarge oversized){
    if(limit==1)throw oversized;
    continue;
   }
   Object rows=page.get("items");
   if(!(rows instanceof List<?> list)||list.size()>limit||!(page.get("nextAfter") instanceof String cursor)
       ||cursor.length()>160||(!cursor.isEmpty()&&cursor.compareTo(after)<=0))
    throw new IllegalArgumentException("ING_PUBLICATION_PAGE_INVALID");
   var items=new ArrayList<Map<String,Object>>();
   for(Object row:list){
    if(!(row instanceof Map<?,?> raw))throw new IllegalArgumentException("ING_PUBLICATION_PAGE_INVALID");
    @SuppressWarnings("unchecked")var item=(Map<String,Object>)raw;
    items.add(item);
   }
   return new Page(items,cursor);
  }
 }
 public PublishedActivation decode(Map<String,Object> row){return PublishedActivation.decode(row,tenant,json);}
 @Override public ExecutionBundle loadAndVerify(String source){return active(source).execution();}
 @Override public ExecutionBundle loadAndVerify(RunStateRepository.ScheduleClaim claim){var a=active(claim.sourceId());if(!a.enabled()||claim.publicationId()==null||!a.publicationId().equals(claim.publicationId())||!a.execution().checksum().equals(claim.publicationChecksum()))throw new IllegalArgumentException("ING_ACTIVE_PUBLICATION_CHANGED");return a.execution();}
 public void verifyForRetry(ExecutionBundle snapshot){
  var published=active(snapshot.sourceId());
  if(!published.enabled() || !published.publicationId().toString().equals(snapshot.configuration().get("publicationId"))
      || !published.execution().checksum().equals(snapshot.checksum()))throw new IllegalArgumentException("ING_ACTIVE_PUBLICATION_CHANGED");
  preflight(published.execution());
 }
 private PublishedActivation active(String source){return decode(getConfiguration("/api/onboarding/v1/runtime/publications/"+escape(source)+"/active"));}
 com.fasterxml.jackson.databind.JsonNode mappingDocument(String path,LotCredentials credentials,String scope){
   int limit=MAX_CONFIGURATION_RESPONSE_BYTES;
   if(scope.endsWith(".ingestion-decision.read")){
     String owner=switch(scope){
       case "ouf.onboarding.ingestion-decision.read" -> "onboarding";
       case "ouf.authorization.ingestion-decision.read" -> "authorization";
       default -> throw LotJson.invalid();
     };
     LotJson.require(path.matches("/api/internal/v1/"+owner+"/ingestion-decision[?]scopeHash=[a-f0-9]{64}"));
     limit=4096;
   }
   com.fasterxml.jackson.databind.JsonNode document=LotJson.JSON.valueToTree(exchange(path,null,200,limit,credentials,scope));
   var reads=periodicReads.get();
   if(reads!=null && path.startsWith("/api/internal/v1/onboarding/mapping-bundles/resolve?"))
     reads.revision=LotFeed.position(document.at("/model/revision"));
   return document;
 }
 PublishedActivation mappingPublication(com.fasterxml.jackson.databind.JsonNode document){
   if(periodicReads.get()!=null){
     String id=LotJson.str(document,"publicationId");
     LotJson.require("ENABLED".equals(LotJson.str(document,"sourceStatus"))
         && UUID.fromString(id).toString().equals(id) && !new UUID(0,0).toString().equals(id));
   }
   return decode(json.convertValue(document,new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>(){}));
 }
 void mappingPins(ExecutionBundle nativeBundle){
   var bindings=PublishedActivation.map(nativeBundle.configuration(),"publishedBundle").get("semanticReferenceBindings");
   if(!(bindings instanceof List<?> pins) || pins.isEmpty())throw LotJson.invalid();
   ValuePins.embedded(pins);
   references.verify(pins,(Collection<?>)nativeBundle.configuration().get("pinnedReferences"),Resolution.PREPARATION);
 }
 @Override public void preflight(Collection<String> refs){throw new IllegalArgumentException("ING_EXACT_SEMANTIC_BINDINGS_REQUIRED");}
 @Override public ExecutionBundle loadHistoricalAndVerify(String source,String reference){
  if(reference==null||reference.isBlank()||reference.length()>2048)throw new IllegalArgumentException("ING_HISTORICAL_REFERENCE_REQUIRED");
  var result=decode(getConfiguration("/api/onboarding/v1/runtime/publications/resolve?bundleRef="+escape(reference))).execution();
  if(!source.equals(result.sourceId())||!reference.equals(result.bundleId()+":"+result.bundleVersion()+":"+result.checksum()))throw new IllegalArgumentException("ING_HISTORICAL_REFERENCE_MISMATCH");
  verifyReferences(result,Resolution.HISTORICAL);return result;
 }
 @org.springframework.beans.factory.annotation.Autowired private org.springframework.beans.factory.ObjectProvider<VerticalPollWorker> vertical;
 @Override public void preflight(ExecutionBundle bundle){
  if("PULL".equals(bundle.acquisitionMode()) && bundle.configuration().get("extractionProfile") instanceof Map<?,?> extraction
     && extraction.get("runtime") instanceof Map<?,?> runtime && runtime.get("execution") instanceof Map<?,?> execution
     && (VerticalSourceAdapter.MODE.equals(execution.get("acquisitionMode")) || VerticalSourceAdapter.ID.equals(execution.get("adapterId")))){
    if(!VerticalSourceAdapter.MODE.equals(PublishedExecutionMapper.map(bundle).acquisitionMode()))throw VerticalSourceAdapter.invalid();
    VerticalPollWorker.requireEnabled(vertical);
  }
  verifyReferences(bundle,Resolution.PUBLISHED);
 }
 @Override public void prepare(ExecutionBundle bundle){verifyReferences(bundle,Resolution.PREPARATION);}
 enum Resolution {
  HISTORICAL, PUBLISHED, PREPARATION;
  boolean accepts(Map<?,?> resolved) {
   Object status=resolved.get("status");
   Object kind=resolved.get("artifact_type");
   return "ACTIVE".equals(status) || ((this==HISTORICAL || this==PUBLISHED && ("DATATYPE".equals(kind) || "VALUE_MAP".equals(kind)))
       && ("DEPRECATED".equals(status) || "RETIRED".equals(status)));
  }
 }
 private void verifyReferences(ExecutionBundle bundle,Resolution mode){
  var published=PublishedActivation.map(bundle.configuration(),"publishedBundle");Object raw=published.get("semanticReferenceBindings");if(!(raw instanceof List<?> bindings)||bindings.isEmpty())throw new IllegalArgumentException("ING_EXACT_SEMANTIC_BINDINGS_REQUIRED");
  var pins=ValuePins.embedded(bindings);
  references.verify(bindings,(Collection<?>)bundle.configuration().get("pinnedReferences"),mode);
  if(published.get("semanticMapping") instanceof Map<?,?> mapping
      && (mapping.containsKey("compositions") || mapping.get("propertyMappings") instanceof List<?> properties
          && properties.stream().anyMatch(p -> p instanceof Map<?,?> field
              && (field.containsKey("transformParams") || "VALUE_MAP_V1".equals(field.get("transform"))))))
    new ConfiguredValueMapping(PublishedExecutionMapper.map(bundle).configuration(),pins);
 }
 Map<String,Object> resolveBatch(byte[] body){return exchange(ReferenceBatch.PATH,body,200);}
 Map<String,Object> resolveOne(ReferenceBatch.Pin pin){
  return get("/api/semantic/v1/references:resolve?semanticId="+escape(pin.id())+"&revisionId="+pin.revision()+"&publicationSetId="+pin.publication());
 }
 public Map<String,Object> frozenConfiguration(String source,UUID version,String hash){return getConfiguration("/api/internal/v1/onboarding/ingestion-configuration?sourceId="+escape(source)+"&onboardingVersionId="+version+"&configurationHash="+escape(hash));}
 public Map<String,Object> compatibility(String source,UUID version,String hash){return get("/api/internal/v1/onboarding/compatibility/ingestion-runtime?sourceId="+escape(source)+"&onboardingVersionId="+version+"&configurationHash="+escape(hash));}
 public Map<String,Object> attestCompatibility(String source,UUID version,String hash,long rows){return exchange("/api/internal/v1/onboarding/compatibility/ingestion-runtime",Map.of("sourceId",source,"onboardingVersionId",version.toString(),"configurationHash",hash,"compatible",true,"detail","Bounded frozen managed configuration probe PASS; validatedRows="+rows),201);}
 private Map<String,Object> get(String path){return exchange(path,null,200);}
 private Map<String,Object> getConfiguration(String path){return exchange(path,null,200,MAX_CONFIGURATION_RESPONSE_BYTES);}
 private Map<String,Object> exchange(String path,Object body,int expected){return exchange(path,body,expected,MAX_RESPONSE_BYTES);}
 @SuppressWarnings("unchecked") private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes){
  return exchange(path,body,expected,maxResponseBytes,null,null);
 }
 private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes,LotCredentials credentials,String scope){
   return exchange(path,body,expected,maxResponseBytes,credentials,scope,false);
 }
 private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes,LotCredentials credentials,
     String scope,boolean csvGrant){
  boolean batch=path.equals(ReferenceBatch.PATH);
  boolean semantic=batch || path.startsWith("/api/semantic/v1/references:resolve?");
  GatewayPacing.Lane lane=semantic?pacing.references:null;
  if(lane!=null)lane.acquireForRead();
  var reads=periodicReads.get();
  if(reads!=null)reads.renew.run();
  try{String token=credentials==null?WorkloadTokenFile.read(tokenFile):credentials.read(gateway,scope);
   if(Thread.currentThread().isInterrupted())throw new InterruptedException();
   var builder=HttpRequest.newBuilder(gateway.resolve(path)).timeout(Duration.ofSeconds(4)).header("Authorization","Bearer "+token).header("Accept","application/json").header("X-Correlation-ID",UUID.randomUUID().toString());
   boolean writing=GRANT.equals(scope)||RECEIPT.equals(scope);
   boolean periodic=writing || HEAD_SCOPE.equals(scope) || reads!=null
       || scope!=null && scope.endsWith(".ingestion-decision.read");
   if(writing)builder.header("Idempotency-Key",LotJson.digest((byte[])body));
   if(body==null)builder.GET();else builder.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body instanceof byte[] encoded?encoded:json.writeValueAsBytes(body)));
   var request=builder.build();
   // The CSV contract guarantees deduplication by H(body). An I/O error
   // in the 200 body subscriber is distinct from a malformed, complete reply.
   var grantBody=csvGrant?new BoundedBody(maxResponseBytes):null;
   var pending=LotCredentials.send(credentials,()->transport.send(request,info->info.statusCode()==expected
       ?(csvGrant?grantBody:new BoundedBody(maxResponseBytes)):batch && info.statusCode()==413?new BoundedBody(8192)
       :HttpResponse.BodySubscribers.replacing(new byte[0])));
   HttpResponse<byte[]> response;
   try{response=pending.get(5,TimeUnit.SECONDS);}catch(TimeoutException timeout){pending.cancel(true);throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_TIMEOUT",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));}catch(ExecutionException failed){pending.cancel(true);
     if(failed.getCause() instanceof IOException io && RESPONSE_TOO_LARGE.equals(io.getMessage()))
       throw new PublicationResponseTooLarge();
     if(csvGrant){
       if(!retryCsvGrant(failed.getCause(),grantBody.result.isCompletedExceptionally()))throw LotJson.invalid();
       throw new RuntimePorts.GatewayFailure("ING_CSV_GRANT_UNCONFIRMED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,
           pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));
     }
     if((credentials!=null || reads!=null) && !(failed.getCause() instanceof HttpTimeoutException || failed.getCause() instanceof ConnectException))
       throw LotJson.invalid();
     String code=failed.getCause() instanceof HttpTimeoutException?"ING_ACTIVATION_TIMEOUT":"ING_ACTIVATION_RESPONSE_FAILED";
     throw new RuntimePorts.GatewayFailure(code,AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));}catch(InterruptedException cancelled){pending.cancel(true);throw cancelled;}
   if(credentials!=null)credentials.verify(response);
   if(reads!=null)reads.renew.run();
   int status=response.statusCode();
   // Reads can always be repeated: a restarting peer answers 502 or 504 through the Gateway.
   // Only a write without proven deduplication keeps the narrower set.
   boolean serverError=status>=500 && status<600;
   boolean csv=credentials!=null && credentials.tenant()!=null;
   boolean retry=(!writing || csvGrant)
       ?Set.of(429,502,503,504).contains(status) || csv && serverError
       :Set.of(429,503).contains(status);
   if(lane!=null && !retry)lane.observeQuota(response.headers());
   if(batch && (status==404 || status==405))throw new ReferenceBatch.EndpointUnavailable();
   if(batch && status==413){
    try{
     var error=json.readTree(response.body());
     if(error!=null && "SEM_REFERENCE_BATCH_TOO_LARGE".equals(error.path("code").asText()))throw new ReferenceBatch.TooLarge();
    }catch(com.fasterxml.jackson.core.JsonProcessingException ignored){ /* Preserve the HTTP failure. */ }
   }
   if(status!=expected){
    Duration wait=retry?pacing.retryDelay(lane,response.headers()):null;
    if(retry && (periodic || CANDIDATE.equals(scope)) && response.headers().firstValue("Retry-After").isPresent()){
      Duration server=RetryPolicy.serverWait(response.headers(),java.time.Instant.now(),1,Duration.ofHours(24).toNanos());
      if(server.compareTo(wait)>0)wait=server;
    }
    Duration csvReadDelay=semantic && serverError && !retry
        ?RetryPolicy.serverWait(response.headers(),java.time.Instant.now(),Duration.ofSeconds(5).toNanos(),Duration.ofHours(24).toNanos())
        :null;
    throw RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",status,wait,csvReadDelay);
   }
   if((periodic || CANDIDATE.equals(scope)) && credentials!=null)PeriodicPreflight.parseObject(response.body());
   if(batch){
    try{
     Map<String,Object> decoded=json.readerFor(Map.class)
         .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
         .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(response.body());
     if(decoded==null)throw new ReferenceBatch.InvalidReply();
     return decoded;
    }catch(com.fasterxml.jackson.core.JsonProcessingException invalid){throw new ReferenceBatch.InvalidReply();}
   }
   Map<String,Object> decoded=json.readerFor(Map.class)
       .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
       .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(response.body());
   if(decoded==null)throw new IllegalArgumentException("ING_PUBLICATION_RESPONSE_INVALID");
   return decoded;
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_INTERRUPTED",AdapterSpi.ErrorClass.CONFIGURATION);}catch(IOException e){throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_IO_FAILED",AdapterSpi.ErrorClass.CONFIGURATION);}
 }
 // RFC 9113 §7. The public JDK 21 HttpClient only exposes IOException, with the
 // ErrorFrame label (Stream.handleReset special-cases REFUSED_STREAM).
 // Both transient outcomes reuse REQUESTED and its budget: even a refusal
 // of this attempt says nothing about an earlier attempt with the same key.
 private enum GrantOutcome { UNCONFIRMED, UNPROCESSED, BLOCK }
 private enum GrantReset {
   // Code, JDK label, disposition and reason for this POST.
   NO_ERROR("Not an error",GrantOutcome.UNCONFIRMED),                         // 0x0 early close without a complete reply
   PROTOCOL_ERROR("Protocol error",GrantOutcome.BLOCK),                       // 0x1 protocol violation
   INTERNAL_ERROR("Internal error",GrantOutcome.UNCONFIRMED),                 // 0x2 peer failure, possibly after commit
   FLOW_CONTROL_ERROR("Flow control error",GrantOutcome.BLOCK),               // 0x3 invalid flow-control state
   SETTINGS_TIMEOUT("Settings timeout",GrantOutcome.UNCONFIRMED),             // 0x4 settings ACK timed out, no grant verdict
   STREAM_CLOSED("Stream is closed",GrantOutcome.BLOCK),                      // 0x5 frame violates stream state
   FRAME_SIZE_ERROR("Frame size error",GrantOutcome.BLOCK),                   // 0x6 invalid framing
   REFUSED_STREAM("Stream not processed",GrantOutcome.UNPROCESSED),           // 0x7 refused before processing
   CANCEL("Stream cancelled",GrantOutcome.UNCONFIRMED),                       // 0x8 peer cancelled, no rollback guarantee
   COMPRESSION_ERROR("Compression state not updated",GrantOutcome.BLOCK),     // 0x9 invalid header compression state
   CONNECT_ERROR("TCP Connection error on CONNECT",GrantOutcome.BLOCK),       // 0xa unexpected tunnel error on a direct POST
   ENHANCE_YOUR_CALM("Processing capacity exceeded",GrantOutcome.UNCONFIRMED),// 0xb overload, back off
   INADEQUATE_SECURITY("Negotiated TLS parameters not acceptable",GrantOutcome.BLOCK), // 0xc TLS policy
   HTTP_1_1_REQUIRED("Use HTTP/1.1 for request",GrantOutcome.BLOCK);          // 0xd requires protocol reconfiguration

   private static final String PREFIX="Received RST_STREAM: ";
   private final String label;
   private final GrantOutcome outcome;
   GrantReset(String label,GrantOutcome outcome){this.label=label;this.outcome=outcome;}

   static GrantOutcome classify(String message){
     if("request not processed by peer".equals(message))return REFUSED_STREAM.outcome;
     if(message==null || !message.startsWith(PREFIX))return null;
     String label=message.substring(PREFIX.length());
     for(var reset:values())if(reset.label.equals(label))return reset.outcome;
     return GrantOutcome.BLOCK;
   }
 }

 private static boolean retryCsvGrant(Throwable failure,boolean readingBody){
   boolean lost=false;
   for(Throwable cause=failure;cause!=null;cause=cause.getCause()){
     if(cause instanceof javax.net.ssl.SSLException || cause instanceof java.security.GeneralSecurityException
         || cause instanceof ProtocolException || RESPONSE_TOO_LARGE.equals(cause.getMessage()))return false;
     if(!(cause instanceof IOException))continue;
     var reset=GrantReset.classify(cause.getMessage());
     if(reset==GrantOutcome.BLOCK)return false;
     if(reset!=null || readingBody || cause instanceof HttpTimeoutException || cause instanceof ConnectException
         || cause instanceof EOFException || cause instanceof SocketTimeoutException
         || cause.getClass()==SocketException.class || cause instanceof java.nio.channels.ClosedChannelException)
       lost=true;
   }
   return lost;
 }
 @FunctionalInterface
 interface Transport {
  CompletableFuture<HttpResponse<byte[]>> send(HttpRequest request,HttpResponse.BodyHandler<byte[]> handler);
 }
 private static final class PublicationResponseTooLarge extends IllegalArgumentException {
  PublicationResponseTooLarge(){super(RESPONSE_TOO_LARGE);}
 }
 private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
  private final int maxBytes;
  private final CompletableFuture<byte[]> result=new CompletableFuture<>();private ByteArrayOutputStream bytes=new ByteArrayOutputStream();private Flow.Subscription subscription;
  BoundedBody(int maxBytes){this.maxBytes=maxBytes;}
  public CompletionStage<byte[]> getBody(){return result;}
  public void onSubscribe(Flow.Subscription s){subscription=s;s.request(1);}
  public void onNext(List<ByteBuffer> buffers){
   if(bytes==null)return;
   for(var buffer:buffers){
    if(buffer.remaining()>maxBytes-bytes.size()){
     bytes=null;
     result.completeExceptionally(new IOException(RESPONSE_TOO_LARGE));
     subscription.cancel();
     return;
    }
    byte[] chunk=new byte[buffer.remaining()];buffer.get(chunk);bytes.writeBytes(chunk);
   }
   subscription.request(1);
  }
  public void onError(Throwable error){bytes=null;result.completeExceptionally(error);}
  public void onComplete(){
   if(bytes==null)return;
   byte[] body=bytes.toByteArray();
   bytes=null;
   result.complete(body);
  }
 }
 private static String escape(String s){return URLEncoder.encode(s,java.nio.charset.StandardCharsets.UTF_8);}
 public record Page(List<Map<String,Object>> items,String nextAfter){}
}
