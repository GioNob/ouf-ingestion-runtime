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
 private final ThreadLocal<Boolean> answering=new ThreadLocal<>();
 /**
  * References read to answer another module. That module can be answering a lot of ours: these reads have
  * their own turns and give up in time to answer it, instead of queueing behind the loading that waits for them.
  */
 <T> T answering(java.util.function.Supplier<T> check){
  answering.set(true);
  try{return check.get();}finally{answering.remove();}
 }
 /** The reads of this thread renew a fence one after the other: they cannot leave it. */
 boolean renewing(){return periodicReads.get()!=null;}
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
     return ExchangeScope.run(installation.exchange(proof.body()),()->{
       var until=installation.verifyPeriodicPublication(activation,proof);
       LotJson.require(reads.revision>0);
       var head=lotHead(proof.scope(),installation.credentials);
       installation.authority.preventive(proof);
       return new VerifiedSlot(reads.revision,until,head);
     });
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
 com.fasterxml.jackson.databind.JsonNode csvLists(com.fasterxml.jackson.databind.JsonNode query,LotCredentials credentials){
   return LotJson.JSON.valueToTree(exchange(CsvLists.PATH,LotJson.canonical(query),
       200,CsvLists.LIMIT,credentials,LotRuntime.WRITE));
 }
 com.fasterxml.jackson.databind.JsonNode candidate(com.fasterxml.jackson.databind.JsonNode request,LotCredentials credentials){
   byte[] query=LotJson.canonical(request);
   LotJson.require(query.length<=4096 && tenant.equals(LotJson.str(request.required("scope"),"tenant")));
   return LotJson.JSON.valueToTree(exchange("/api/internal/v1/onboarding/lot-candidates/resolve",query,200,4096,
       credentials,CANDIDATE));
 }
 private static final String GRANT="ouf.onboarding.lot-grant.request", RECEIPT="ouf.source.api.run-receipt.report";
 private static final String COMPATIBILITY="/api/internal/v1/onboarding/compatibility/ingestion-runtime";
 // A wait schedules another owner operation, never an HTTP resend. Onboarding deduplicates
 // grants and run receipts by H(canonical request) (CONFIGURATION_REGISTER, PeriodicPeers).
 // Only OnboardingReadinessService.attempt may issue the attestation, after GET == ABSENT.
 private enum Recovery { READ, SAME_KEY, CHECK_COMPATIBILITY }
 private static Recovery recovery(String path,Object body,String scope){
   if(body==null || path.equals(ReferenceBatch.PATH) || path.equals(CsvLists.PATH)
       || path.equals("/api/internal/v1/udp/lot-head/INGESTION")
       || path.equals("/api/internal/v1/onboarding/lot-candidates/resolve"))return Recovery.READ;
   if(path.equals(COMPATIBILITY))return Recovery.CHECK_COMPATIBILITY;
   if(GRANT.equals(scope) && path.equals("/api/internal/v1/onboarding/lot-grants")
       || RECEIPT.equals(scope) && path.startsWith("/api/internal/v1/onboarding/source-api/run-receipts/"))
     return Recovery.SAME_KEY;
   throw new IllegalArgumentException("ING_ACTIVATION_WRITE_CONTRACT_REQUIRED");
 }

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
   return LotJson.JSON.valueToTree(exchange(path,bytes,200,1048576,credentials,scope,csvGrant,null));
 }
 private static final int MAX_RESPONSE_BYTES=2*1024*1024;
 private static final int MAX_CONFIGURATION_RESPONSE_BYTES=3*1024*1024;
 private static final int MAX_PUBLICATION_PAGE_SIZE=20;
 private static final String RESPONSE_TOO_LARGE="ING_PUBLICATION_RESPONSE_TOO_LARGE";
 private final ObjectMapper json;private final URI gateway;private final Path tokenFile;private final String tenant;private volatile Transport transport;
 @Autowired(required=false)
 void gatewayTls(org.springframework.boot.ssl.SslBundles bundles){
  GatewayHttp.watch(bundles,bundle->transport=new HttpTransport(GatewayHttp.client(Duration.ofSeconds(3),bundle)));
 }
 @Autowired
 public PublicationGatewayClient(ObjectMapper json,@Value("${ouf.ingestion.activation.gateway-url}") String gateway,@Value("${ouf.ingestion.activation.token-file}") String token,@Value("${ouf.ingestion.activation.tenant-id}") String tenant,GatewayPacing pacing){
  this(json,gateway,token,tenant,new HttpTransport(GatewayHttp.client(Duration.ofSeconds(3),null)),pacing);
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
    if(!(row instanceof Map<?,?> raw)){
      org.slf4j.LoggerFactory.getLogger(getClass()).warn("ING_ACTIVATION_PUBLICATION_REJECTED");
      continue;
    }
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
 /**
  * The owner leaves out a source it cannot resolve now, and answers 403 for it alone: that proves nothing about the
  * publication, so the reading is repeated. A withdrawn one is answered DISABLED, replaced or missing: that is final.
  */
 private PublishedActivation active(String source){
  try{return decode(getConfiguration("/api/onboarding/v1/runtime/publications/"+escape(source)+"/active"));}
  catch(RuntimePorts.GatewayFailure refused){
   if(refused.httpStatus()!=403)throw refused;
   throw new RuntimePorts.GatewayFailure("ING_PUBLICATION_OMITTED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,refused.retryAfter().orElse(null));
  }
 }
 com.fasterxml.jackson.databind.JsonNode mappingDocument(String path,LotCredentials credentials,String scope){
   return mappingDocument(path,credentials,scope,null);
 }
 com.fasterxml.jackson.databind.JsonNode mappingDocument(String path,LotCredentials credentials,String scope,String lotState){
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
   com.fasterxml.jackson.databind.JsonNode document=LotJson.JSON.valueToTree(exchange(path,null,200,limit,credentials,scope,false,lotState));
   return document;
 }
 void verifiedRevision(com.fasterxml.jackson.databind.JsonNode mapping){
   var reads=periodicReads.get();
   if(reads!=null)reads.revision=LotFeed.position(mapping.at("/model/revision"));
 }
 PublishedActivation mappingPublication(com.fasterxml.jackson.databind.JsonNode document){
   if(periodicReads.get()!=null){
     String id=LotJson.str(document,"publicationId");
     LotJson.require("ENABLED".equals(LotJson.str(document,"sourceStatus"))
         && UUID.fromString(id).toString().equals(id) && !new UUID(0,0).toString().equals(id));
   }
   return decode(json.convertValue(document,new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>(){}));
 }
 // Only reuse the exact frozen publication instance. Never cache ACTIVE or a registry version.
 private final Map<ExecutionBundle,List<ReferenceBatch.Pin>> preparedPins=new IdentityHashMap<>();
 void mappingPins(ExecutionBundle nativeBundle){
   List<ReferenceBatch.Pin> prepared;
   synchronized(preparedPins){prepared=preparedPins.get(nativeBundle);}
   if(prepared==null){
     prepared=compileMappingPins(nativeBundle);
     synchronized(preparedPins){
       if(preparedPins.size()>=8)preparedPins.clear();
       preparedPins.put(nativeBundle,prepared);
     }
   }
   references.verifyPins(prepared,Resolution.PREPARATION);
 }
 private List<ReferenceBatch.Pin> compileMappingPins(ExecutionBundle nativeBundle){
   var bindings=PublishedActivation.map(nativeBundle.configuration(),"publishedBundle").get("semanticReferenceBindings");
   if(!(bindings instanceof List<?> pins) || pins.isEmpty())throw LotJson.invalid();
   ValuePins.embedded(pins);
   return references.compile(pins,(Collection<?>)nativeBundle.configuration().get("pinnedReferences"));
 }
 @Override public void preflight(Collection<String> refs){throw new IllegalArgumentException("ING_EXACT_SEMANTIC_BINDINGS_REQUIRED");}
 @Override public ExecutionBundle loadHistoricalAndVerify(String source,String reference){
  if(reference==null||reference.isBlank()||reference.length()>2048)throw new IllegalArgumentException("ING_HISTORICAL_REFERENCE_REQUIRED");
  var result=decode(getConfiguration("/api/onboarding/v1/runtime/publications/resolve?bundleRef="+escape(reference))).execution();
  if(!source.equals(result.sourceId())||!reference.equals(result.bundleId()+":"+result.bundleVersion()+":"+result.checksum()))throw new IllegalArgumentException("ING_HISTORICAL_REFERENCE_MISMATCH");
  verifyReferences(result,Resolution.HISTORICAL);return result;
 }
 @Autowired(required=false) private CodelistIndexCache codelists;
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
              && (field.containsKey("transformParams") || field.containsKey("codelist")
                  || "VALUE_MAP_V2".equals(field.get("transform")) || "VALUE_MAP_V1".equals(field.get("transform")))))){
    var mapped=PublishedExecutionMapper.map(bundle);
    if(CodelistIndexCache.vertical(mapped)){
      LotJson.require(VerticalSourceAdapter.MODE.equals(mapped.acquisitionMode()) && codelists!=null
          && (mode!=Resolution.PREPARATION || codelists.enabled));
    }
    new ConfiguredValueMapping(mapped.configuration(),pins,List.of(),codelists,bundle.sourceId());
  }
 }
 Map<String,Object> resolveBatch(byte[] body){return exchange(ReferenceBatch.PATH,body,200);}
 Map<String,Object> resolveOne(ReferenceBatch.Pin pin){
  return get("/api/semantic/v1/references:resolve?semanticId="+escape(pin.id())+"&revisionId="+pin.revision()+"&publicationSetId="+pin.publication());
 }
 public Map<String,Object> frozenConfiguration(String source,UUID version,String hash){return getConfiguration("/api/internal/v1/onboarding/ingestion-configuration?sourceId="+escape(source)+"&onboardingVersionId="+version+"&configurationHash="+escape(hash));}
 public Map<String,Object> compatibility(String source,UUID version,String hash){return get(COMPATIBILITY+"?sourceId="+escape(source)+"&onboardingVersionId="+version+"&configurationHash="+escape(hash));}
 Map<String,Object> attestCompatibility(String source,UUID version,String hash,long rows){return exchange(COMPATIBILITY,Map.of("sourceId",source,"onboardingVersionId",version.toString(),"configurationHash",hash,"compatible",true,"detail","Bounded frozen managed configuration probe PASS; validatedRows="+rows),201);}
 private Map<String,Object> get(String path){return exchange(path,null,200);}
 private Map<String,Object> getConfiguration(String path){return exchange(path,null,200,MAX_CONFIGURATION_RESPONSE_BYTES);}
 private Map<String,Object> exchange(String path,Object body,int expected){return exchange(path,body,expected,MAX_RESPONSE_BYTES);}
 @SuppressWarnings("unchecked") private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes){
  return exchange(path,body,expected,maxResponseBytes,null,null);
 }
 private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes,LotCredentials credentials,String scope){
   return exchange(path,body,expected,maxResponseBytes,credentials,scope,false,null);
 }
 private Map<String,Object> exchange(String path,Object body,int expected,int maxResponseBytes,LotCredentials credentials,
     String scope,boolean csvGrant,String lotState){
  boolean batch=path.equals(ReferenceBatch.PATH);
  boolean lists=CsvLists.PATH.equals(path);
  boolean semantic=batch || path.startsWith("/api/semantic/v1/references:resolve?");
  boolean answer=answering.get()!=null;
  GatewayPacing.Lane lane=!semantic?null:answer?pacing.checks:pacing.references;
  if(lane!=null && answer)lane.acquire();
  else if(lane!=null)lane.acquireForRead();
  var reads=periodicReads.get();
  if(reads!=null)reads.renew.run();
  // The row-model exchange shares publication paths with R2B, but uses its own credentials and route.
  Duration maximum=path.equals(COMPATIBILITY) || path.startsWith("/api/internal/v1/onboarding/ingestion-configuration?")
      ?ExchangeDeadline.CONFIGURATION
      :scope!=null || lists?ExchangeDeadline.CSV:ExchangeDeadline.R2B;
  try{String token=credentials==null?WorkloadTokenFile.read(tokenFile):credentials.read(gateway,scope);
   if(Thread.currentThread().isInterrupted())throw new InterruptedException();
   var builder=HttpRequest.newBuilder(gateway.resolve(path)).timeout(ExchangeDeadline.limit(maximum)).header("Authorization","Bearer "+token).header("Accept","application/json").header("X-Correlation-ID",UUID.randomUUID().toString());
   var recovery=recovery(path,body,scope);
   boolean periodic=recovery==Recovery.SAME_KEY || HEAD_SCOPE.equals(scope) || reads!=null
       || scope!=null && scope.endsWith(".ingestion-decision.read");
   if(recovery==Recovery.SAME_KEY)builder.header("Idempotency-Key",LotJson.digest((byte[])body));
   if(lotState!=null)builder.header(LotNotice.HEADER,lotState);
   if(body==null)builder.GET();else builder.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body instanceof byte[] encoded?encoded:json.writeValueAsBytes(body)));
   var request=builder.build();
   boolean exchange=ExchangeScope.active();
   boolean csv=credentials!=null && credentials.tenant()!=null;
   boolean csvHead=HEAD_SCOPE.equals(scope) && csv;
   var deadline=ExchangeDeadline.after(request.timeout().orElseThrow());
   var pending=LotCredentials.send(credentials,request,scope,()->transport.send(request,info->info.statusCode()==expected
       ?new BoundedBody(maxResponseBytes):lists || csv && info.statusCode()>=400?ExecutionGatewayClient.errorBody(4096,info)
       :exchange?ExecutionGatewayClient.errorBody(batch && info.statusCode()==413?8192:0)
       :batch && info.statusCode()==413?new BoundedBody(8192)
       :HttpResponse.BodySubscribers.replacing(new byte[0])));
   HttpResponse<byte[]> received;
   try{received=pending.get(Math.max(0,deadline.left()),TimeUnit.NANOSECONDS);}
   catch(TimeoutException | CancellationException lost){
     pending.cancel(true);
     throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_TIMEOUT",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));
   }catch(ExecutionException failed){pending.cancel(true);
     if(failed.getCause() instanceof LotRuntime.Transient wait)throw wait;
     if(failed.getCause() instanceof IOException io && RESPONSE_TOO_LARGE.equals(io.getMessage()))
       throw credentials==null?new PublicationResponseTooLarge()
           :new RuntimePorts.GatewayFailure(RESPONSE_TOO_LARGE,AdapterSpi.ErrorClass.CONFIGURATION);
     // No transport failure says what the peer did. The read is repeated, the grant is replayed with the same H(body).
     String code=tls(failed.getCause())?"ING_ACTIVATION_TLS_FAILED":csvGrant?"ING_CSV_GRANT_UNCONFIRMED"
         :failed.getCause() instanceof HttpTimeoutException || failed.getCause() instanceof TimeoutException
             ?"ING_ACTIVATION_TIMEOUT":"ING_ACTIVATION_RESPONSE_FAILED";
     throw new RuntimePorts.GatewayFailure(code,AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));}catch(InterruptedException cancelled){pending.cancel(true);throw cancelled;}
   if(credentials!=null)credentials.verify(received);
   var response=new GatewayHttp.Reply(received);
   if(reads!=null)reads.renew.run();
   int status=response.statusCode();
   boolean waiting=RetryPolicy.waitForService(status);
   if(lane!=null && !waiting)lane.observeQuota(response.headers());
   if(batch && (status==404 || status==405))throw new ReferenceBatch.EndpointUnavailable();
   if(batch && status==413){
    try{
     var error=json.readTree(response.body());
     if(error!=null && "SEM_REFERENCE_BATCH_TOO_LARGE".equals(error.path("code").asText()))throw new ReferenceBatch.TooLarge();
    }catch(com.fasterxml.jackson.core.JsonProcessingException ignored){ /* Preserve the HTTP failure. */ }
   }
   if(lists && status!=expected)
    throw CsvLists.refusal(status,(byte[])body,response.body(),response.headers().allValues("Retry-After"));
   if(csvHead && status==409){
     // This read has no submitted content to conflict with. Only UDP can declare the installation closed.
     CsvPublication.checkInstallation(response.body());
   }
   if(status!=expected){
    if(csv && status>=400 && status<500 && status!=408 && status!=425 && status!=429){
      String service=csvHead || path.contains("/udp/")?"UDP":path.contains("/authorization/")?"Authorization":"Onboarding";
      throw LotFailure.csvHttp(csvHead?"head":scope,service,status,csvHead?null:response.body(),
          CodelistExchange.retryAfter(response.headers().allValues("Retry-After")));
    }
    if(ExchangeScope.active() && !lists){
      var failure=CodelistExchange.failure(status,response.headers().allValues("Retry-After"),"ING_ACTIVATION_GATEWAY_"+status);
      if(failure instanceof LotRuntime.Transient wait)pacing.exchangeWait(lane,response.headers(),wait);
      throw failure;
    }
    Duration wait=waiting?pacing.retryDelay(lane,response.headers()):null;
    throw RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",status,wait,null);
   }
   if(lists || ExchangeScope.active() || (periodic || CANDIDATE.equals(scope)) && credentials!=null){
    try{PeriodicPreflight.parseObject(response.body());}
    catch(IllegalArgumentException malformed){
      throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    }
   }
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
   if(decoded==null){
    if(credentials!=null)throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    throw new IllegalArgumentException("ING_PUBLICATION_RESPONSE_INVALID");
   }
   return decoded;
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_INTERRUPTED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);}catch(IOException e){throw new RuntimePorts.GatewayFailure("ING_ACTIVATION_IO_FAILED",AdapterSpi.ErrorClass.CONFIGURATION);}
 }
 private static boolean tls(Throwable failure){
   for(Throwable cause=failure;cause!=null;cause=cause.getCause())
     if(cause instanceof javax.net.ssl.SSLException || cause instanceof java.security.GeneralSecurityException)return true;
   return false;
 }
 record HttpTransport(HttpClient client) implements Transport {
  public CompletableFuture<HttpResponse<byte[]>> send(HttpRequest request,HttpResponse.BodyHandler<byte[]> handler){
   return client.sendAsync(request,handler);
  }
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
