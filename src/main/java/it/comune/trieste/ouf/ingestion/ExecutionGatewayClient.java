package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.Flow;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/** Authenticated Gateway-only execution transport with bounded complete exchanges. */
@Component @Primary
@ConditionalOnProperty(name="ouf.ingestion.execution.enabled",havingValue="true")
public class ExecutionGatewayClient implements RuntimePorts.ManagedObjectPort,RuntimePorts.GatewaySourcePort,RuntimePorts.DataLakePort,RuntimePorts.DurableHandoffPort,RuntimePorts.UdpOutcomePort {
  private static final String LEGACY_HANDOFF_PATH="/api/internal/v1/handoffs";
  private static final String ROW_HANDOFF_PATH="/rc3/row/v1/handoff";
  private static final String HANDOFF_CONTRACT="/contracts/rc3/handoff-payload-v1.json";
  private final ObjectMapper json;private final RunExecutionRepository runs;private final URI gateway;private final Path token;private volatile HttpClient http;
  private final GatewayPacing pacing;
  final FileReadSettings files;
  private URI exchangeGateway;
  void configureExchange(String origin){
    var uri=URI.create(origin);
    LotJson.require("https".equals(uri.getScheme()) && uri.getHost()!=null && uri.getRawUserInfo()==null
        && uri.getRawQuery()==null && uri.getRawFragment()==null && Set.of("","/").contains(uri.getRawPath())
        && uri.getPort()!=0 && uri.getPort()<=65535 && !uri.getHost().equalsIgnoreCase(gateway.getHost()));
    exchangeGateway=uri;
  }
  private final boolean rowDeliveryEnabled;
  private final FrozenContractValidator contracts;
  private volatile HttpClient sourceHttp=GatewayHttp.client(null,null);
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void gatewayTls(org.springframework.boot.ssl.SslBundles bundles){
    GatewayHttp.watch(bundles,bundle->{
      http=GatewayHttp.client(files.connect(),bundle);
      sourceHttp=GatewayHttp.client(null,bundle);
    });
  }
  ExecutionGatewayClient(ObjectMapper json,RunExecutionRepository runs,String url,String token){
    this(json,runs,url,token,new GatewayPacing(key->null));
  }
  public ExecutionGatewayClient(ObjectMapper json,RunExecutionRepository runs,String url,String token,GatewayPacing pacing){
    this(json,runs,url,token,pacing,false);
  }
  public ExecutionGatewayClient(ObjectMapper json,RunExecutionRepository runs,String url,String token,GatewayPacing pacing,boolean rowDeliveryEnabled){
    this(json,runs,url,token,pacing,rowDeliveryEnabled,FileReadSettings.DEFAULT);
  }
  @org.springframework.beans.factory.annotation.Autowired
  ExecutionGatewayClient(ObjectMapper json,RunExecutionRepository runs,@Value("${ouf.ingestion.activation.gateway-url}") String url,@Value("${ouf.ingestion.activation.token-file}") String token,GatewayPacing pacing,
      @Value("${ouf.ingestion.provenance.row.enabled:false}") boolean rowDeliveryEnabled,FileReadSettings files){
    this.files=files;
    this.pacing=pacing;this.json=json;this.runs=runs;this.gateway=URI.create(url);this.token=Path.of(token);
    this.rowDeliveryEnabled=rowDeliveryEnabled;this.contracts=new FrozenContractValidator(json);
    if(!Set.of("http","https").contains(gateway.getScheme())||gateway.getHost()==null||gateway.getUserInfo()!=null||gateway.getQuery()!=null||gateway.getFragment()!=null||!Set.of("","/").contains(gateway.getPath()))throw new IllegalArgumentException("ING_EXECUTION_GATEWAY_INVALID");
    http=GatewayHttp.client(files.connect(),null);
  }
  public byte[] read(String ref,long size,String hash){
    if(size<1||!ref.matches("object://[a-z0-9._/-]+")||!hash.matches("sha256:[a-f0-9]{64}"))throw new IllegalArgumentException("ING_MANAGED_REFERENCE_INVALID");
    byte[] data=file(ref,size,null,null);
    if(data.length!=size||!hash.equals(hash(data)))throw new IllegalArgumentException("ING_MANAGED_INTEGRITY_MISMATCH");return data;
  }
  /** Silence and duration have their own limits: a large file on a slow network arrives, a mute peer frees its worker. */
  private byte[] file(String ref,long size,LotCredentials credentials,String scope){
    FileReadSettings.check(size,files.maxBytes());
    return start("/internal/object-storage/v1/content?ref="+escape(ref),null,Math.toIntExact(size),200,files.call(),false,null,
        credentials,scope,Map.of(),new Heard()).get().body();
  }
  private static final class Heard {
    private volatile long at=System.nanoTime();
    void now(){at=System.nanoTime();}
  }
  private <T> T await(CompletableFuture<T> pending,Heard heard)throws InterruptedException,ExecutionException,TimeoutException{
    while(true){
      long left=heard.at+files.idle().toNanos()-System.nanoTime();
      if(pending.isDone() || left<=0)return pending.get(0,TimeUnit.NANOSECONDS);
      try{return pending.get(left,TimeUnit.NANOSECONDS);}
      catch(TimeoutException quiet){} // Perhaps something arrived in the meantime.
    }
  }
  public byte[] fetch(String binding,Map<String,Object> parameters,String correlation){
    if(binding==null||!binding.startsWith("gateway://"))throw new IllegalArgumentException("ING_GATEWAY_BINDING_REQUIRED");
    return exchange("/internal/sources/v1/fetch",Map.of("bindingRef",binding,"parameters",parameters,"correlationId",correlation),50_000_000,200);
  }
  static Map<String,Object> sourceRequest(String binding,Map<String,Object> parameters,String correlation){
    // Keep the projection in plan order and the token opaque. Only Gateway encodes them into a URL.
    if(parameters.containsKey("fields") && (!"ITEMS".equals(parameters.get("resource"))
        || !validFields(parameters.get("fields"))))
      throw failure("ING_SOURCE_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    if(parameters.containsKey("cursor") && !validCursor(parameters.get("cursor")))
      throw failure("ING_SOURCE_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    return Map.of("bindingRef",binding,"parameters",parameters,"correlationId",correlation);
  }
  static boolean validCursor(Object value){
    // Opaque source position, same rule as the Gateway adapter, which owns its encoding.
    if(!(value instanceof String cursor) || cursor.isEmpty() || cursor.codePointCount(0,cursor.length())>4096)return false;
    return cursor.codePoints().noneMatch(c->Character.isISOControl(c) || c>=0xD800 && c<=0xDFFF);
  }
  private static boolean validFields(Object value){
    if(!(value instanceof List<?> fields) || fields.isEmpty() || fields.size()>1024)return false;
    var seen=new HashSet<String>();
    for(Object field:fields){
      if(!(field instanceof String name) || name.length()>256 || name.contains(",") || !seen.add(name)
          || name.codePoints().allMatch(c->Character.isWhitespace(c) || Character.isSpaceChar(c))
          || name.codePoints().anyMatch(c->Character.isISOControl(c) || Character.getType(c)==Character.SURROGATE))
        return false;
    }
    return true;
  }
  @Override public RuntimePorts.SourcePage fetchPage(String binding,Map<String,Object> parameters,String correlation,Duration timeout){
    if(binding==null || !binding.matches("gateway://sources/[a-z0-9][a-z0-9-]{0,62}"))
      throw failure("ING_GATEWAY_BINDING_REQUIRED",AdapterSpi.ErrorClass.CONFIGURATION);
    var response=exchangeResponse("/internal/sources/v1/fetch",sourceRequest(binding,parameters,correlation),
        50_000_000,200,timeout,true);
    return new RuntimePorts.SourcePage(response.body(),response.headers().firstValue("X-Ouf-Source-Schema-Version").orElse(null),
        response.headers().firstValue("X-Ouf-Source-Epoch").orElse(null));
  }
  public RuntimePorts.DataLakePort.Receipt persist(RuntimePorts.DataLakePort.Zone zone,UUID run,String object,byte[] content,String hash,String key){
    Map<String,Object> body;
    try {
      var bundle=PublishedExecutionMapper.map(runs.bundle(run));
      if(content.length>50_000_000 || !hash.equals(hash(content)))
        throw failure("ING_LAKE_CONTENT_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
      body=Map.of("runId",run.toString(),"sourceId",bundle.sourceId(),"typeCode",PublishedActivation.text(bundle.configuration(),"typeCode"),
          "sourceObjectId",object,"zone",zone.name(),"contentBase64",Base64.getEncoder().encodeToString(content),"contentHash",hash,"idempotencyKey",key);
    } catch(RuntimePorts.GatewayFailure classified){throw classified;}
      catch(RuntimeException invalid){throw failure("ING_LAKE_REQUEST_CONFIG_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    byte[] reply=exchange(LAKE_PATH,body,65536,201);
    Map<?,?> response;
    try{
      response=json.readerFor(Map.class).with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(reply);
    }catch(IOException malformed){throw failure("ING_EXECUTION_RECEIPT_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);}
    if(response==null || !(response.get("durable") instanceof Boolean durable))
      throw failure("ING_EXECUTION_RECEIPT_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    if(response.get("contentHash") instanceof String receivedHash && !hash.equals(receivedHash))
      throw failure("ING_LAKE_CONTENT_DIVERGED",AdapterSpi.ErrorClass.CONFIGURATION);
    if(!durable)throw failure("ING_DATALAKE_NOT_DURABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    if(!hash.equals(response.get("contentHash")) || !(response.get("objectRef") instanceof String ref) || ref.isBlank())
      throw failure("ING_EXECUTION_RECEIPT_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    return new RuntimePorts.DataLakePort.Receipt(ref,true);
  }
  public RuntimePorts.DurableHandoffPort.Receipt deliver(UUID handoff,Map<String,Object> payload,String key){
    boolean vertical=payload.containsKey("apiObservation");
    String wireId=vertical && key!=null && key.matches("api:[a-f0-9]{64}")?key:handoff.toString();
    if((vertical && wireId.equals(handoff.toString())) || !wireId.equals(payload.get("handoffId")))throw new IllegalArgumentException("ING_HANDOFF_ID_MISMATCH");
    String expected="udp://handoffs/"+wireId;
    if(!vertical && payload.containsKey(RowProvenance.FIELD)){
      if(!rowDeliveryEnabled)throw failure("ING_PROVENANCE_ROW_DISABLED",AdapterSpi.ErrorClass.CONFIGURATION);
      contracts.validate(HANDOFF_CONTRACT,payload);
      if(key==null||key.isBlank())throw failure("ING_HANDOFF_KEY_REQUIRED",AdapterSpi.ErrorClass.CONFIGURATION);
      verifyRowReceipt(exchange(ROW_HANDOFF_PATH,payload,65536,201,key),expected);
      return new RuntimePorts.DurableHandoffPort.Receipt(expected,true);
    }
    var receipt=decode(exchange(LEGACY_HANDOFF_PATH,payload,65536,201));
    if(!Boolean.TRUE.equals(receipt.get("durable"))||!expected.equals(receipt.get("receiptRef")))throw new IllegalArgumentException("ING_ACK_NOT_DURABLE");
    return new RuntimePorts.DurableHandoffPort.Receipt(expected,true);
  }

  private void verifyRowReceipt(byte[] body,String expected){
    JsonNode receipt;
    try {
      receipt=json.readerFor(JsonNode.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .without(JsonParser.Feature.INCLUDE_SOURCE_IN_LOCATION)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(body);
    }catch(IOException malformed){
      throw failure("ING_ROW_ACK_UNCONFIRMED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    }
    if(receipt!=null){
      var reference=receipt.path("receiptRef");
      if(reference.isTextual()&&!reference.asText().isBlank()&&!expected.equals(reference.asText()))
        throw failure("ING_HANDOFF_RECEIPT_MISMATCH",AdapterSpi.ErrorClass.CONFIGURATION);
      if(receipt.path("durable").booleanValue()&&expected.equals(reference.asText()))return;
    }
    throw failure("ING_ROW_ACK_UNCONFIRMED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
  }

  /** ouf.delta-position.v1 §14. The original envelope fixes source and run; a different owner row is never accepted. */
  @Override public Optional<RuntimePorts.UdpOutcomePort.Outcome> read(String tenant,String sourceId,UUID originalRun,String handoffId){
    return status(tenant,sourceId,originalRun,handoffId).outcome();
  }
  @Override public void reportConflict(String sourceId,UUID originalRun,String handoffId,ConflictEvidence evidence){
    if(!handoffId.matches("api:[a-f0-9]{64}") || !evidence.itemSha256().matches("[a-f0-9]{64}")
        || !evidence.occurrenceRef().matches("api-page:[a-f0-9-]{36}/[0-9]+/[0-9]+"))
      throw failure("ING_UDP_CONFLICT_EVIDENCE_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    var payload=Map.of("sourceId",sourceId,"ingestionRunId",originalRun.toString(),"handoffId",handoffId,
      "occurrenceRef",evidence.occurrenceRef(),"itemSha256",evidence.itemSha256());
    byte[] response=exchange(LEGACY_HANDOFF_PATH+"/"+handoffId+"/conflicts",payload,65536,201);
    com.fasterxml.jackson.databind.JsonNode receipt;
    try{receipt=json.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readTree(response);}
    catch(IOException malformed){throw failure("ING_UDP_CONFLICT_RECEIPT_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    if(receipt==null || !receipt.path("durable").booleanValue() || !handoffId.equals(receipt.path("handoffId").textValue())
        || !evidence.occurrenceRef().equals(receipt.path("occurrenceRef").textValue())
        || !evidence.itemSha256().equals(receipt.path("itemSha256").textValue()))
      throw failure("ING_UDP_CONFLICT_RECEIPT_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
  }
  @Override public RuntimePorts.UdpOutcomePort.Status status(String tenant,String sourceId,UUID originalRun,String handoffId){
    if(handoffId==null || !handoffId.matches("api:[a-f0-9]{64}") || tenant==null || tenant.isBlank() || sourceId==null || originalRun==null)
      throw failure("ING_API_OUTCOME_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    byte[] body=exchange("/api/internal/v1/handoffs/"+handoffId,null,65536,200);
    Map<?,?> row;
    try{row=json.readerFor(Map.class).with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(body);}
    catch(IOException invalid){throw failure("ING_API_OUTCOME_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    if(row==null)throw failure("ING_API_OUTCOME_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    if(!handoffId.equals(row.get("handoff_id")) || !sourceId.equals(row.get("source_id"))
        || !originalRun.toString().equals(row.get("ingestion_run_id")))
      throw failure("ING_API_OUTCOME_MISMATCH",AdapterSpi.ErrorClass.CONFIGURATION);
    try{
      var outcome=row.containsKey("outcome")
          ?Optional.of(RuntimePorts.UdpOutcomePort.Outcome.valueOf((String)row.get("outcome"))):Optional.<RuntimePorts.UdpOutcomePort.Outcome>empty();
      var conclusions=new ArrayList<RuntimePorts.UdpOutcomePort.Conclusion>();
      if(row.containsKey("conclusions")){
        if(!(row.get("conclusions") instanceof List<?> list))throw new IllegalArgumentException();
        for(var entry:list){
          if(!(entry instanceof Map<?,?> conclusion))throw new IllegalArgumentException();
          String decision=(String)conclusion.get("decisionRef"),disposition=(String)conclusion.get("disposition");
          String occurrence=(String)conclusion.get("occurrenceRef"),digest=(String)conclusion.get("itemSha256");
          if(decision==null || decision.isBlank() || decision.length()>512
              || !Set.of("TERMINAL_DISCARD","RETRY_AUTHORIZED","APPLIED").contains(disposition)
              || (occurrence==null)!=(digest==null) || digest!=null && !digest.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException();
          conclusions.add(new RuntimePorts.UdpOutcomePort.Conclusion(decision,disposition,occurrence,digest));
        }
      }
      return new RuntimePorts.UdpOutcomePort.Status(outcome,(String)row.get("state"),(String)row.get("failure_code"),List.copyOf(conclusions));
    }catch(RuntimeException invalid){throw failure("ING_API_OUTCOME_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
  }
  private static final String LAKE_PATH="/api/internal/v1/lake/objects";
  /** How many RAW writes or handoffs can start now within the quota of their route. */
  int available(boolean raw){return (raw?pacing.lake:pacing.handoff).available();}
  JsonNode postLot(String route,JsonNode document,String key,LotCredentials credentials,String fileHash){
    return startLot(route,document,key,credentials,fileHash).get();
  }
  Supplier<JsonNode> startLot(String route,JsonNode document,String key,LotCredentials credentials,String fileHash){
    String scope=switch(route){
      case LotRuntime.HANDOFF -> LotRuntime.WRITE;
      case LotRuntime.UDP -> LotRuntime.UDP_WRITE;
      case LotRuntime.ONBOARDING -> LotRuntime.ONBOARDING_WRITE;
      default -> throw LotJson.invalid();
    };
    LotJson.require(key!=null && !key.isBlank() && (outcome(route) || LotJson.canonical(document).length<=2097152));
    var response=start(route,document,65536,LotRuntime.HANDOFF.equals(route)?201:200,
        ExchangeDeadline.CSV,false,key,credentials,scope,lotHeaders(route,document,key,fileHash));
    return ()->{
      var answer=response.get();
      if(answer.statusCode()==409 && LotRuntime.ONBOARDING.equals(route))
        return LotBulkContract.onboardingConflict(key,answer.body(),
            CodelistExchange.retryAfter(answer.headers().allValues("Retry-After")));
      return reply(answer.body());
    };
  }
  /** Requests of the bulk delivery that can start now within the quota of their route. */
  int availableGroups(){return pacing.lotGroups.available();}
  /** Sends a body already written, inside the fence of its credentials. Whatever happens, the same request can be sent again. */
  Supplier<JsonNode> startBulk(LotBulkContract.Request sent,LotCredentials credentials,Duration timeout){
    var lane=sent.route()==LotBulkContract.Route.GROUP?pacing.lotGroups:null;
    HttpRequest request;
    try{
      var builder=HttpRequest.newBuilder(gateway.resolve(sent.path())).timeout(ExchangeDeadline.limit(timeout))
          .header("X-Correlation-ID",UUID.randomUUID().toString())
          .method(sent.route().method,HttpRequest.BodyPublishers.ofByteArray(sent.body()));
      sent.headers().forEach(builder::header);
      if(lane!=null)lane.acquire();
      request=builder.header("Authorization","Bearer "+credentials.read(gateway,sent.route().scope)).build();
    }catch(RuntimePorts.GatewayFailure classified){throw classified;}
    catch(RuntimeException invalid){throw failure("ING_EXECUTION_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    var pending=LotCredentials.send(credentials,request,sent.route().scope,()->
        ExchangeDeadline.after(request.timeout().orElseThrow()).bound(http.sendAsync(request,
        info->info.statusCode()==200 || info.statusCode()==201?new BoundedBody(2_097_152):errorBody(65536,info))));
    return ()->{
      HttpResponse<byte[]> received;
      try{received=pending.get();}
      catch(InterruptedException interrupted){
        pending.cancel(true);
        Thread.currentThread().interrupt();
        throw new LotRuntime.Transient(null);
      }catch(ExecutionException|CancellationException lost){
        // The effect may have happened: only the same request, with its key, can tell.
        pending.cancel(true);
        if(lost.getCause() instanceof LotRuntime.Transient wait)throw wait;
        for(Throwable cause=lost;cause!=null;cause=cause.getCause())
          if(cause instanceof javax.net.ssl.SSLHandshakeException)
            throw failure("ING_EXECUTION_TLS_FAILED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
        throw failure("ING_LOT_OUTCOME_UNKNOWN",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      }
      credentials.verify(received);
      var response=new GatewayHttp.Reply(received);
      int status=response.statusCode();
      if(lane!=null)lane.observeQuota(response.headers());
      if(status==200 || status==201)return LotBulkContract.reply(sent,response.body());
      if(status==409 && sent.route()==LotBulkContract.Route.ONBOARDING)
        return LotBulkContract.onboardingConflict(sent.key(),response.body(),
            CodelistExchange.retryAfter(response.headers().allValues("Retry-After")));
      if(status==409 && credentials.tenant()!=null && sent.route()!=LotBulkContract.Route.ONBOARDING)
        CsvPublication.checkInstallation(response.body());
      // A malformed Retry-After is no wait at all: the local ladder decides.
      throw LotBulkContract.refused(sent.route(),status,response.body(),
          CodelistExchange.retryAfter(response.headers().allValues("Retry-After")));
    };
  }
  // A truncated or foreign reply does not prove a failure of the effect, nor invalid data of the lot.
  private static JsonNode reply(byte[] body){
    try{return LotJson.parse(body);}
    catch(IllegalArgumentException malformed){throw failure("ING_LOT_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);}
  }
  JsonNode lotOutcomes(JsonNode lot,String after,LotCredentials credentials){
    String path=feedPath(lot,after);
    return reply(exchangeResponse(path,null,2097152,200,ExchangeDeadline.CSV,false,null,
        credentials,LotRuntime.WRITE).body());
  }
  static String feedPath(JsonNode lot,String after){
    LotJson.require(after.matches("0|[1-9][0-9]*"));
    return LotRuntime.FEED+"?sourceId="+escape(LotJson.str(lot.path("scope"),"sourceId"))
        +"&ingestionRunId="+escape(LotJson.str(lot,"ingestionRunId"))+"&after="+after+"&limit=100";
  }
  JsonNode lotConclusions(String id,LotCredentials credentials){
    LotJson.require(exchangeGateway!=null && credentials!=null
        && (id.matches("api:[0-9a-f]{64}") || UUID.fromString(id).toString().equals(id)));
    return reply(exchangeResponse(LEGACY_HANDOFF_PATH+"/"+id,null,65536,200,ExchangeDeadline.CSV,
        false,null,credentials,LotRuntime.WRITE).body());
  }
  byte[] lotCsv(ExecutionBundle bundle,LotCredentials credentials,String scope){
    if(credentials!=null && credentials.tenant()!=null)LotJson.require(CsvPublication.CONTENT_SCOPE.equals(scope));
    String ref=bundle.bindingRef();
    var config=bundle.configuration();
    int size=Math.toIntExact(PublishedActivation.number(config,"expectedSize"));
    LotJson.require(ref.matches("object://[a-z0-9._/-]+") && size>0);
    byte[] data=file(ref,size,credentials,scope);
    verifyCsv(data,size,PublishedActivation.text(config,"expectedHash"));
    return data;
  }
  static void verifyCsv(byte[] data,int size,String hash){
    LotJson.require(data.length==size && hash(data).equals(hash));
  }
  static Map<String,String> lotHeaders(String path,JsonNode document,String key,String fileHash){
    if(LAKE_PATH.equals(path)){
      LotJson.require(fileHash==null && key.matches("raw:[0-9a-f]{64}")
          && key.equals(LotJson.str(document,"idempotencyKey")) && "RAW".equals(LotJson.str(document,"zone")));
      return Map.of("X-OUF-Lake-Receipt","ouf.raw-receipt.v2");
    }
    if(LotRuntime.HANDOFF.equals(path)){
      String id=LotJson.str(document.required("item"),"handoffId");
      boolean api=document.required("payload").has("apiObservation");
      LotJson.require(id.equals(document.at("/payload/handoffId").textValue())
          && (api?id.equals(key) && key.matches("api:[a-f0-9]{64}"):
              key.matches("handoff:[a-f0-9]{64}") && fileHash!=null && fileHash.matches("sha256:[a-f0-9]{64}")));
      if(!api)return Map.of("X-OUF-File-Hash",fileHash);
    }
    LotJson.require(fileHash==null);
    return Map.of();
  }
  RuntimePorts.SourcePage lotSnapshot(String binding,Map<String,Object> parameters,LotCredentials credentials,String scope){
    LotJson.require(binding.matches("gateway://sources/[a-z0-9][a-z0-9-]{0,62}"));
    var response=exchangeResponse("/internal/sources/v1/fetch",sourceRequest(binding,parameters,UUID.randomUUID().toString()),
        50_000_000,200,ExchangeDeadline.SOURCE,true,null,credentials,scope);
    return new RuntimePorts.SourcePage(response.body(),response.headers().firstValue("X-Ouf-Source-Schema-Version").orElse(null),
        response.headers().firstValue("X-Ouf-Source-Epoch").orElse(null));
  }
  JsonNode lotRaw(JsonNode lot,String type,String object,byte[] content,String key,LotCredentials credentials,String scope){
    return startRaw(lot,type,object,content,key,credentials,scope).get();
  }
  Supplier<JsonNode> startRaw(JsonNode lot,String type,String object,byte[] content,String key,LotCredentials credentials,String scope){
    String digest=hash(content);
    var body=Map.of("runId",LotJson.str(lot,"ingestionRunId"),"sourceId",LotJson.str(lot.path("scope"),"sourceId"),
        "typeCode",type,"sourceObjectId",object,"zone","RAW","contentBase64",Base64.getEncoder().encodeToString(content),
        "contentHash",digest,"idempotencyKey",key);
    LotJson.require("datalake.write".equals(scope));
    var headers=lotHeaders(LAKE_PATH,LotJson.JSON.valueToTree(body),key,null);
    var response=start(LAKE_PATH,body,65536,201,ExchangeDeadline.CSV,false,key,credentials,scope,headers);
    return ()->{
      var receipt=reply(response.get().body());
      try{LotSource.verifiedRaw(receipt,type,digest);}
      catch(IllegalArgumentException unusable){
        String stored=receipt.path("contentHash").textValue();
        if(stored!=null && !digest.equals(stored))throw failure("ING_LAKE_CONTENT_DIVERGED",AdapterSpi.ErrorClass.CONFIGURATION);
        throw failure("ING_LOT_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      }
      return receipt;
    };
  }
  private byte[] exchange(String path,Object body,int limit,int expected){
    return exchange(path,body,limit,expected,null);
  }
  private byte[] exchange(String path,Object body,int limit,int expected,String idempotencyKey){
    Duration timeout=LAKE_PATH.equals(path)?ExchangeDeadline.CSV:
        path.equals("/internal/sources/v1/fetch")?ExchangeDeadline.SOURCE:ExchangeDeadline.R2B;
    return exchangeResponse(path,body,limit,expected,timeout,false,idempotencyKey).body();
  }
  void schemaNotice(String source,Map<String,Object> body){
    var report=new LinkedHashMap<String,Object>();
    var observed=body.get("observedSchema") instanceof Map<?,?> schema?schema:Map.of();
    report.put("observedSchemaRef",body.getOrDefault("observedSchemaRef",body.get("frozenCheckpointRef")));
    report.put("previousFingerprint",body.get("previousFingerprint"));
    report.put("observedFingerprint",body.getOrDefault("observedFingerprint",
      observed.get("fieldsSha256") instanceof String hash?hash:"unverified"));
    report.put("classification",body.getOrDefault("classification","UNKNOWN"));
    report.put("detail",body);
    var response=exchangeResponse("/api/onboarding/v1/sources/"+escape(source)+"/schema-surveillance",
      report,65536,201,ExchangeDeadline.NOTICE,false);
    try{
      var receipt=noticeReceipt(response.body());
      if(response.statusCode()==200 && ownerNoticeId(receipt)!=null)return;
      String key=receipt.path("incidentKey").asText(receipt.path("detail").path("incidentKey").textValue());
      if(!(body.get("incidentKey") instanceof String incident) || !incident.equals(key))throw new IOException();
    }catch(IOException invalid){
      throw failure("ING_SCHEMA_NOTICE_RECEIPT_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    }
  }
  String schemaNoticeV4(String source,Map<String,Object> body){
    var signal=new LinkedHashMap<String,Object>();
    for(String key:List.of("incidentKey","state","expectedSchemaRef","observedSchema","differences","frozenCheckpointRef",
        "observationPolls","observedAt","collection","publicationRef","parentVersionId","unitProfileRef","observedSchemaRef",
        "positionExpiresAt","positionState","gapFromCheckpointRef","previousFingerprint","observedFingerprint","classification","reason")){
      if(body.get(key)!=null)signal.put(key,body.get(key));
    }
    if(!"RESOLVED".equals(signal.get("state")))signal.remove("reason");
    var response=exchangeResponse("/api/onboarding/v1/sources/"+escape(source)+"/schema-surveillance",
      signal,65536,200,ExchangeDeadline.NOTICE,false);
    try{
      String id=ownerNoticeId(noticeReceipt(response.body()));
      if(id==null)throw new IOException();
      return id;
    }catch(IOException invalid){
      throw failure("ING_SCHEMA_NOTICE_RECEIPT_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);
    }
  }
  private com.fasterxml.jackson.databind.JsonNode noticeReceipt(byte[] body)throws IOException{
    var receipt=json.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readTree(body);
    if(receipt==null || !receipt.isObject())throw new IOException();
    return receipt;
  }
  private static String ownerNoticeId(com.fasterxml.jackson.databind.JsonNode receipt){
    String id=receipt.path("noticeId").textValue();
    return receipt.size()==1 && id!=null && id.matches("[A-Za-z0-9._:-]{1,200}")?id:null;
  }
  private GatewayHttp.Reply exchangeResponse(String path,Object body,int limit,int expected,Duration timeout,boolean source){
    return exchangeResponse(path,body,limit,expected,timeout,source,null);
  }
  private GatewayHttp.Reply exchangeResponse(String path,Object body,int limit,int expected,Duration timeout,boolean source,String idempotencyKey){
    return exchangeResponse(path,body,limit,expected,timeout,source,idempotencyKey,null,null);
  }
  private GatewayHttp.Reply exchangeResponse(String path,Object body,int limit,int expected,Duration timeout,boolean source,
      String idempotencyKey,LotCredentials credentials,String scope){
    return exchangeResponse(path,body,limit,expected,timeout,source,idempotencyKey,credentials,scope,Map.of());
  }
  private GatewayHttp.Reply exchangeResponse(String path,Object body,int limit,int expected,Duration timeout,boolean source,
      String idempotencyKey,LotCredentials credentials,String scope,Map<String,String> headers){
    return start(path,body,limit,expected,timeout,source,idempotencyKey,credentials,scope,headers).get();
  }
  /** The outcome of a lot was measured against the limit of the installation when it was written. */
  private static boolean outcome(String path){return LotRuntime.UDP.equals(path) || LotRuntime.ONBOARDING.equals(path);}
  /** Sends the request on the calling thread, inside the fence of its credentials. The supplier waits and classifies the reply. */
  private Supplier<GatewayHttp.Reply> start(String path,Object body,int limit,int expected,Duration timeout,boolean source,
      String idempotencyKey,LotCredentials credentials,String scope,Map<String,String> headers){
    return start(path,body,limit,expected,timeout,source,idempotencyKey,credentials,scope,headers,null);
  }
  private Supplier<GatewayHttp.Reply> start(String path,Object body,int limit,int expected,Duration timeout,boolean source,
      String idempotencyKey,LotCredentials credentials,String scope,Map<String,String> headers,Heard heard){
    boolean lake=LAKE_PATH.equals(path);
    boolean row=ROW_HANDOFF_PATH.equals(path);
    boolean csvHandoff=LotRuntime.HANDOFF.equals(path) && headers.containsKey("X-OUF-File-Hash")
        && credentials!=null && credentials.tenant()!=null;
    boolean outcomeRead=body==null && path.startsWith("/api/internal/v1/handoffs/");
    boolean notice=path.endsWith("/schema-surveillance");
    boolean conflictReport=body!=null && path.startsWith("/api/internal/v1/handoffs/") && path.endsWith("/conflicts");
    GatewayPacing.Lane lane=lake?pacing.lake:row?pacing.rowHandoff:
      (LEGACY_HANDOFF_PATH.equals(path)||LotRuntime.HANDOFF.equals(path) && !csvHandoff||conflictReport)?pacing.handoff:null;
    // One quota for the whole route. A single CSV row's retry delay stays local to its job.
    var quota=csvHandoff?pacing.handoff:lane;
    HttpRequest request;
    try {
      URI origin=outcomeRead && credentials!=null?exchangeGateway:gateway;
      var builder=HttpRequest.newBuilder(origin.resolve(path)).timeout(ExchangeDeadline.limit(timeout))
          .header("X-Correlation-ID",UUID.randomUUID().toString());
      if(body==null)builder.GET();
      else {
        // A new POST needs an owner replay contract before the first send. The source POST
        // reads only. Lake checks the body key, UDP the original handoffId (including api:).
        // Row, lot, conflict and schema owners use the explicit headers below.
        boolean repeatable=path.equals("/internal/sources/v1/fetch")
            || lake && body instanceof Map<?,?> object && object.get("idempotencyKey") instanceof String key && !key.isBlank()
            || LEGACY_HANDOFF_PATH.equals(path) && body instanceof Map<?,?> envelope && envelope.get("handoffId")!=null
            || (row || LotRuntime.HANDOFF.equals(path) || outcome(path)) && idempotencyKey!=null && !idempotencyKey.isBlank()
            || conflictReport && body instanceof Map<?,?> evidence && evidence.get("occurrenceRef")!=null
            || notice && path.startsWith("/api/onboarding/v1/sources/");
        if(!repeatable)throw failure("ING_EXECUTION_WRITE_CONTRACT_REQUIRED",AdapterSpi.ErrorClass.CONFIGURATION);
        byte[] encoded=json.writeValueAsBytes(body);
        if(!outcome(path) && (encoded.length>10_485_760 || credentials!=null && !lake && encoded.length>2097152))throw failure("ING_EXECUTION_REQUEST_TOO_LARGE",AdapterSpi.ErrorClass.CONFIGURATION);
        if(notice)builder.header("Idempotency-Key","schema-notice:"+hash(encoded));
        if(conflictReport && body instanceof Map<?,?> proof)
          builder.header("Idempotency-Key",(String)proof.get("occurrenceRef"));
        builder.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofByteArray(encoded));
      }
      headers.forEach(builder::header);
      if(idempotencyKey!=null)builder.header("Idempotency-Key",idempotencyKey);
      if(quota!=null)quota.acquire();
      request=builder.header("Authorization","Bearer "+(credentials==null?WorkloadTokenFile.read(token):credentials.read(origin,scope))).build();
    }catch(IOException invalid){throw failure("ING_EXECUTION_SERIALIZATION_FAILED",AdapterSpi.ErrorClass.CONFIGURATION);}
     catch(RuntimePorts.GatewayFailure classified){throw classified;}
     catch(RuntimeException invalid){throw failure("ING_EXECUTION_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    boolean rawRoute=credentials!=null && (lake || LotRuntime.HANDOFF.equals(path));
    boolean exchange=ExchangeScope.active();
    var deadline=ExchangeDeadline.after(request.timeout().orElseThrow());
    CompletableFuture<HttpResponse<byte[]>> pending;
    try{
      pending=LotCredentials.send(credentials,request,scope,()->
          deadline.bound((source?sourceHttp:http).sendAsync(request,info->{
        int status=info.statusCode();
        if(heard!=null){
          heard.now();
          if(status==expected)return new BoundedBody(limit,false,heard::now);
        }
        if(status==expected || ((notice||conflictReport) && status==200))return new BoundedBody(limit);
        if(credentials!=null && credentials.tenant()!=null && status>=400)
          return errorBody(lake && status>=500 || outcomeRead && status==404?65536:4096,info);
        if(exchange){
          boolean details=source && (status==401 || status==403 || status==410 || status==429 || status==502 || status==503)
              || rawRoute && status==409 || outcomeRead && status==404;
          return errorBody(details?65536:0);
        }
        return lake && status>=500 || source || rawRoute && status==409 || outcomeRead && status==404
          ?errorBody(65536):HttpResponse.BodySubscribers.replacing(new byte[0]);
      })));
    }catch(IllegalArgumentException invalid){throw failure("ING_EXECUTION_REQUEST_INVALID",AdapterSpi.ErrorClass.CONFIGURATION);}
    return ()->receive(path,body,expected,source,credentials,deadline,pending,lane,quota,heard);
  }
  private GatewayHttp.Reply receive(String path,Object body,int expected,boolean source,
      LotCredentials credentials,ExchangeDeadline deadline,CompletableFuture<HttpResponse<byte[]>> pending,GatewayPacing.Lane lane,GatewayPacing.Lane quota,Heard heard){
    boolean lake=LAKE_PATH.equals(path);
    boolean row=ROW_HANDOFF_PATH.equals(path);
    boolean csvHandoff=quota!=null && lane==null;
    boolean outcomeRead=body==null && path.startsWith("/api/internal/v1/handoffs/");
    boolean notice=path.endsWith("/schema-surveillance");
    boolean conflictReport=body!=null && path.startsWith("/api/internal/v1/handoffs/") && path.endsWith("/conflicts");
    boolean rawRoute=credentials!=null && (lake || LotRuntime.HANDOFF.equals(path));
    HttpResponse<byte[]> received;
    try{received=heard!=null?await(pending,heard):pending.get(Math.max(0,deadline.left()),TimeUnit.NANOSECONDS);}
    catch(InterruptedException interrupted){
      pending.cancel(true);Thread.currentThread().interrupt();
      if(row)throw failure("ING_ROW_ACK_UNCONFIRMED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      throw failure("ING_EXECUTION_INTERRUPTED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    }catch(TimeoutException|ExecutionException|CancellationException e){
      pending.cancel(true);
      if(e.getCause() instanceof LotRuntime.Transient wait)throw wait;
      boolean transportFailure=false;
      for(Throwable cause=e;cause!=null;cause=cause.getCause()){
        if(cause instanceof HttpConnectTimeoutException || cause instanceof ConnectException || cause instanceof UnknownHostException)
          throw new RuntimePorts.GatewayFailure("ING_EXECUTION_CONNECT_FAILED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));
        if(cause instanceof HttpTimeoutException || cause instanceof TimeoutException || cause instanceof CancellationException)
          throw new RuntimePorts.GatewayFailure(lake?"ING_LAKE_RESPONSE_TIMEOUT":"ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));
        if(cause instanceof IOException && "ING_RESPONSE_LIMIT".equals(cause.getMessage()))
          throw failure(row?"ING_ROW_ACK_UNCONFIRMED":"ING_RESPONSE_LIMIT",(lake||row)?AdapterSpi.ErrorClass.TRANSIENT_SOURCE:AdapterSpi.ErrorClass.CONFIGURATION);
        if(cause instanceof javax.net.ssl.SSLHandshakeException)
          throw failure("ING_EXECUTION_TLS_FAILED",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
        transportFailure|=cause instanceof IOException;
      }
      if(credentials!=null && !transportFailure)throw failure("ING_LOT_OUTCOME_UNKNOWN",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      if(lake && !(e.getCause() instanceof IOException))
        throw failure("ING_LAKE_OUTCOME_UNKNOWN",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      if(row && !transportFailure)
        throw failure("ING_HANDOFF_OUTCOME_UNKNOWN",AdapterSpi.ErrorClass.CONFIGURATION);
      throw new RuntimePorts.GatewayFailure(lake?"ING_LAKE_TRANSPORT_UNCONFIRMED":"ING_EXECUTION_GATEWAY_UNAVAILABLE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,pacing.retryDelay(lane,GatewayPacing.NO_HEADERS));
    }
    if(credentials!=null)credentials.verify(received);
    var response=new GatewayHttp.Reply(received);
    int status=response.statusCode();
    if(csvHandoff){
      quota.observeQuota(response.headers());
      if(status==202)throw new LotRuntime.Announced(pacing.announcementWait(response.headers()));
    }
    boolean lotPost=LotRuntime.HANDOFF.equals(path)||LotRuntime.UDP.equals(path)||LotRuntime.ONBOARDING.equals(path);
    boolean retry=RetryPolicy.waitForService(status) || (lotPost && status==202)
        || (status==202 && (row||LEGACY_HANDOFF_PATH.equals(path))) || (row && (status==404 || status==405));
    if(lane!=null && !retry)lane.observeQuota(response.headers());
    if(status!=expected && !((notice||conflictReport) && status==200)){
      if(status==409 && credentials!=null && credentials.tenant()!=null
          && (LotRuntime.UDP.equals(path) || LotRuntime.HANDOFF.equals(path)))CsvPublication.checkInstallation(response.body());
      if(outcomeRead && status==404 && unknownHandoff(response.body()))throw new RuntimePorts.UdpOutcomePort.UnknownHandoff();
      if(credentials!=null && credentials.tenant()!=null && status>=400 && status<500
          && status!=408 && status!=425 && status!=429){
        if(status==409 && LotRuntime.ONBOARDING.equals(path))return response;
        boolean file=path.startsWith("/internal/object-storage/");
        String service=file?"ObjectStorage":LotRuntime.ONBOARDING.equals(path)?"Onboarding":"UDP";
        String phase=lake?"original":LotRuntime.HANDOFF.equals(path)?"handoff":lotPost?"outcome":file?"file":"read";
        throw LotFailure.csvHttp(phase,service,status,response.body(),
            CodelistExchange.retryAfter(response.headers().allValues("Retry-After")));
      }
      if(ExchangeScope.active()){
        if(rawRoute && status==409 && rawChanging(false,response.body()))
          throw new LotRuntime.Transient(CodelistExchange.retryAfter(response.headers().allValues("Retry-After")));
        if(source && sourceError(response) instanceof RuntimePorts.SourceFailure typed
            && (RuntimePorts.SourceFailure.refused(status,typed.code)
                || status==410 && typed.code==RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED))throw typed;
        var failure=CodelistExchange.failure(status,response.headers().allValues("Retry-After"),"ING_EXECUTION_GATEWAY_"+status);
        if(failure instanceof LotRuntime.Transient wait){
          pacing.exchangeWait(lane,response.headers(),wait);
          if(source && (status==429 || status==503)){
            var declared=sourceError(response).retryAfter().orElse(null);
            if(declared!=null && declared.getSeconds()<253402300799L-java.time.Instant.now().getEpochSecond()
                && (wait.after==null || declared.compareTo(wait.after)>0))throw new LotRuntime.Transient(declared);
          }
        }
        throw failure;
      }
      if(source)throw sourceError(response);
      // UDP names an entry that can never be used again: waiting would hide it.
      if(lake && status>=500 && duplicateNotUsable(response.body()))
        throw failure("ING_LAKE_OBJECT_UNUSABLE",AdapterSpi.ErrorClass.CONFIGURATION);
      if(rawRoute && status==409 && rawChanging(lake,response.body()))
        throw new RuntimePorts.GatewayFailure(LotFailure.RAW_CHANGING,AdapterSpi.ErrorClass.TRANSIENT_SOURCE,
            pacing.retryDelay(lane,response.headers()));
      Duration wait=retry?pacing.retryDelay(lane,response.headers()):null;
      throw RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,wait,null);
    }
    return response;
  }

  private boolean unknownHandoff(byte[] body){
    try{
      var row=json.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body);
      return row!=null && List.of("code","message","detail").stream()
          .anyMatch(key->"UDP_HANDOFF_NOT_FOUND".equals(row.path(key).textValue()));
    }catch(IOException malformed){return false;}
  }

  /** ouf.source-api.v1 §2.2: typed source errors keep code, reason, schema, epoch and retryAfter. */
  private RuntimePorts.GatewayFailure sourceError(GatewayHttp.Reply response){
    int status=response.statusCode();
    boolean transientError=RetryPolicy.waitForService(status);
    Duration header=CodelistExchange.retryAfter(response.headers().allValues("Retry-After"));
    RuntimePorts.SourceCode code;
    com.fasterxml.jackson.databind.JsonNode node=null;
    try{
      node=json.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(response.body());
      code=RuntimePorts.SourceCode.valueOf(node.path("code").asText());
    }catch(IOException|RuntimeException untyped){
      return RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,transientError?header:null,null);
    }
    if(RuntimePorts.SourceFailure.refused(status,code))transientError=false;
    Duration wait=null;
    if(transientError){
      var declared=node.path("retryAfter");
      String text=declared.isIntegralNumber()?declared.asText():declared.isTextual()?declared.textValue():"";
      Duration body=text.matches("[0-9]+")?CodelistExchange.retryAfter(List.of(text)):null;
      wait=body!=null && (header==null || body.compareTo(header)>0)?body:header;
    }
    return new RuntimePorts.SourceFailure(status,code,node.path("reason").textValue(),
        node.path("schemaVersion").asText(response.headers().firstValue("X-Ouf-Source-Schema-Version").orElse(null)),
        node.path("epoch").asText(response.headers().firstValue("X-Ouf-Source-Epoch").orElse(null)),response.body(),
        transientError?AdapterSpi.ErrorClass.TRANSIENT_SOURCE:
            status==401 || status==403?AdapterSpi.ErrorClass.AUTH_ROUTE:AdapterSpi.ErrorClass.CONFIGURATION,wait);
  }


  // Conflicts that end alone: the RAW reference is read again, the previous lot can still be promoted.
  private static final java.util.Set<String> UDP_WAITS=java.util.Set.of("UDP_RAW_REFERENCE_CHANGED","UDP_LOT_PREDECESSOR_PENDING");

  // The store gives a code to the conflicts that it proves. Without one, the same key is simply sent again.
  // On the rows a 409 without a code is a recorded, different content.
  private boolean rawChanging(boolean lake,byte[] body){
    String code=null;
    if(body!=null)try{
      var error=json.readTree(body);
      if(error!=null)code=error.path("code").textValue();
    }catch(IOException malformed){/* The same as a missing code. */}
    return code==null?lake:UDP_WAITS.contains(code);
  }

  @SuppressWarnings("unchecked") private Map<String,Object> decode(byte[] value){try{return json.readValue(value,Map.class);}catch(IOException e){throw new IllegalArgumentException("ING_EXECUTION_RECEIPT_INVALID");}}
  static String hash(byte[] content){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));}catch(Exception e){throw new IllegalStateException("ING_HASH_FAILED",e);}}
  private static String escape(String text){return URLEncoder.encode(text,StandardCharsets.UTF_8);}
  private static RuntimePorts.GatewayFailure failure(String code,AdapterSpi.ErrorClass type){return new RuntimePorts.GatewayFailure(code,type);}
  private boolean duplicateNotUsable(byte[] body){
    try {
      var error=json.readTree(body);
      if(error!=null)for(String field:List.of("code","errorCode","message","detail"))
        if("UDP_LAKE_DUPLICATE_NOT_USABLE".equals(error.path(field).asText()))return true;
    }catch(IOException malformed){/* Keep the classified HTTP status. */}
    return false;
  }
  // Error details may refine the status, but a failed read must never replace it.
  static HttpResponse.BodySubscriber<byte[]> errorBody(int limit){
    return new BoundedBody(limit,true);
  }
  // A partial reply cannot prove a refusal of the lot. Keep any delay already received.
  static HttpResponse.BodySubscriber<byte[]> errorBody(int limit,HttpResponse.ResponseInfo info){
    var body=new BoundedBody(limit,true);
    body.refusal=info;
    return body;
  }
  static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]>{
    private final int limit;private final CompletableFuture<byte[]> result=new CompletableFuture<>();private final ByteArrayOutputStream bytes=new ByteArrayOutputStream();private Flow.Subscription subscription;
    private final boolean optional;
    private HttpResponse.ResponseInfo refusal;
    BoundedBody(int limit){this(limit,false);}
    private final Runnable heard;
    private BoundedBody(int limit,boolean optional){this(limit,optional,()->{});}
    private BoundedBody(int limit,boolean optional,Runnable heard){this.limit=limit;this.optional=optional;this.heard=heard;}
    public CompletionStage<byte[]> getBody(){return result;}
    public void onSubscribe(Flow.Subscription s){subscription=s;s.request(1);}
    public void onNext(List<ByteBuffer> buffers){
      heard.run();
      for(var b:buffers){
        if((long)bytes.size()+b.remaining()>limit){
          if(optional)result.complete(new byte[0]);
          subscription.cancel();
          if(!optional)result.completeExceptionally(new IOException("ING_RESPONSE_LIMIT"));
          return;
        }
        byte[] chunk=new byte[b.remaining()];b.get(chunk);bytes.writeBytes(chunk);
      }
      subscription.request(1);
    }
    public void onError(Throwable e){
      if(refusal!=null){
        int status=refusal.statusCode();
        result.completeExceptionally(new LotRuntime.Transient(
            CodelistExchange.retryAfter(GatewayHttp.headers(refusal.headers()).allValues("Retry-After")),null,
            status==401 || status==403?status:0));
      }
      else if(optional)result.complete(new byte[0]);
      else result.completeExceptionally(e);
    }
    public void onComplete(){result.complete(bytes.toByteArray());}
  }
}
