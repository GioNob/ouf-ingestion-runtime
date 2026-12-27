package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

/** HTTP boundary of vertical-source-v1: §14 outcome read, §2.2 typed fetch errors, RFC 8785 vectors and closed wiring. */
class VerticalSourceClientTest {
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"VERIFIED","MISSING_EPOCH","OTHER_EPOCH","MUTABLE_VERSION","BAD_FIELDS_HASH"})
  void digestlessEnvelopeRequiresTheSameEpochAndContentAddressedSchema(String evidence)throws Exception{
    var descriptors=json.createArrayNode();
    descriptors.addObject().put("name","id").put("type","string").put("description","Key").put("nullable",false);
    var key=json.createArrayNode().add("id");
    var schema=json.createObjectNode().put("collection","places");
    String digest=VerticalCanonicalJson.hash(descriptors);
    String version=VerticalCanonicalJson.hash(json.createArrayNode().add(descriptors).add(key).addNull());
    if("MUTABLE_VERSION".equals(evidence))version="approved";
    schema.put("schemaVersion",version).put("fieldsSha256","BAD_FIELDS_HASH".equals(evidence)?"0".repeat(64):digest);
    schema.set("fields",descriptors);schema.set("key",key);schema.putNull("geometry");
    if(!"MISSING_EPOCH".equals(evidence))schema.put("epoch","OTHER_EPOCH".equals(evidence)?"other":"epoch");
    var body=json.createObjectNode().put("collection","places").put("mode","CURSOR").put("epoch","epoch").put("schemaVersion",version);
    body.putArray("items");
    var gateway=mock(RuntimePorts.GatewaySourcePort.class);
    var b=new ExecutionBundle("bundle","1","fixture","source",VerticalSourceAdapter.MODE,"gateway://sources/fixture",Map.of());
    var p=new VerticalSourceAdapter.Profile("places",version,digest,"epoch",10,4,Duration.ofDays(1),Duration.ofSeconds(5),
      false,"CURSOR",false,false,true,Duration.ZERO,20,null);
    when(gateway.fetchPage(eq(b.bindingRef()),argThat(m->"ITEMS".equals(m.get("resource"))),eq("corr"),eq(p.timeout())))
      .thenReturn(new RuntimePorts.SourcePage(json.writeValueAsBytes(body),null,null));
    when(gateway.fetchPage(eq(b.bindingRef()),eq(Map.of("resource","SCHEMA","collection","places")),eq("corr"),eq(p.timeout())))
      .thenReturn(new RuntimePorts.SourcePage(json.writeValueAsBytes(schema),null,null));
    var adapter=new VerticalSourceAdapter(gateway,json,null);
    var page=adapter.fetch(b,p,"CURSOR",null,null,"corr",10,true);
    assertThat(page.approved(p)).isEqualTo("VERIFIED".equals(evidence));
    assertThat(page.epoch()).isEqualTo("epoch");
  }
  @TempDir Path directory;
  private final ObjectMapper json=new ObjectMapper();
  private HttpServer server;
  private ExecutionGatewayClient client;
  private final List<String> requests=new CopyOnWriteArrayList<>();
  private final List<String> conflictBodies=new CopyOnWriteArrayList<>(),conflictKeys=new CopyOnWriteArrayList<>();
  private final List<String> noticeBodies=new CopyOnWriteArrayList<>(),noticeKeys=new CopyOnWriteArrayList<>();
  private final AtomicReference<Reply> reply=new AtomicReference<>();
  private record Reply(int status,String body,Map<String,String> headers){}
  private static final String HANDOFF="api:"+"a".repeat(64);
  private final UUID run=UUID.randomUUID();

  @BeforeEach void start()throws Exception{
    Path token=directory.resolve("token");Files.writeString(token,"test-token");
    server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/",exchange->{
      try{
        requests.add(exchange.getRequestMethod()+" "+exchange.getRequestURI().getRawPath());
        if(exchange.getRequestURI().getRawPath().endsWith("/conflicts")){
          conflictBodies.add(new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8));
          conflictKeys.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
        }
        if(exchange.getRequestURI().getRawPath().endsWith("/schema-surveillance")){
          noticeBodies.add(new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8));
          noticeKeys.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
        }
        var r=reply.get();
        r.headers().forEach((k,v)->exchange.getResponseHeaders().add(k,v));
        byte[] body=r.body().getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(r.status(),body.length==0?-1:body.length);
        if(body.length>0)exchange.getResponseBody().write(body);
      }finally{exchange.close();}
    });
    server.start();
    client=gatewayClient(new GatewayPacing(key->null));
  }
  @AfterEach void stop(){server.stop(0);}
  private ExecutionGatewayClient gatewayClient(GatewayPacing pacing){
    return new ExecutionGatewayClient(json,mock(RunExecutionRepository.class),
        "http://127.0.0.1:"+server.getAddress().getPort(),directory.resolve("token").toString(),pacing);
  }
  private void answer(int status,Object body,Map<String,String> headers)throws Exception{
    reply.set(new Reply(status,body==null?"":body instanceof String s?s:json.writeValueAsString(body),headers));
  }
  private Map<String,Object> row(Object outcome){
    var row=new LinkedHashMap<String,Object>(Map.of("handoff_id",HANDOFF,"source_id","src","ingestion_run_id",run.toString(),"state","PROCESSED"));
    if(outcome!=null)row.put("outcome",outcome);
    return row;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"OPEN","UPDATE","RESOLVED"})
  void schemaNoticeUsesSharedWireAndAStableIdempotencyKey(String state)throws Exception{
    var body=Map.<String,Object>of("incidentKey","ingestion:tenant:src:fixture","state",state,
      "reason","SCHEMA_RETURNED","observationPolls",2,"frozenCheckpointRef","api-position:fixture/1");
    answer(200,Map.of("noticeId","owner-notice"),Map.of());
    assertThat(client.schemaNoticeV4("src",body)).isEqualTo("owner-notice");
    assertThat(client.schemaNoticeV4("src",body)).isEqualTo("owner-notice");
    assertThat(noticeBodies).hasSize(2).containsOnly(noticeBodies.getFirst());
    var wire=json.readTree(noticeBodies.getFirst());
    assertThat(wire.path("state").textValue()).isEqualTo(state);
    assertThat(wire.has("detail")).isFalse();
    assertThat(wire.has("reason")).isEqualTo("RESOLVED".equals(state));
    assertThat(noticeKeys).hasSize(2).containsOnly(noticeKeys.getFirst());
    assertThat(requests).hasSize(2).containsOnly("POST /api/onboarding/v1/sources/src/schema-surveillance");
    answer(201,Map.of("noticeId","owner-notice"),Map.of());
    assertThatThrownBy(()->client.schemaNoticeV4("src",body)).hasMessage("ING_EXECUTION_GATEWAY_201");
  }

  @Test void outcomeIsReadOnlyWhenDefinitiveAndFromTheExactRow()throws Exception{
    answer(200,row("RETIRED"),Map.of());
    assertThat(client.read("t","src",run,HANDOFF)).contains(RuntimePorts.UdpOutcomePort.Outcome.RETIRED);
    assertThat(requests).containsExactly("GET /api/internal/v1/handoffs/"+HANDOFF);
    answer(200,row(null),Map.of());
    assertThat(client.read("t","src",run,HANDOFF)).isEmpty();
    answer(200,row("ACCEPTED"),Map.of());
    assertThatThrownBy(()->client.read("t","src",run,HANDOFF)).hasMessage("ING_API_OUTCOME_INVALID");
    answer(200,row("APPLIED"),Map.of());
    assertThatThrownBy(()->client.read("t","other",run,HANDOFF)).hasMessage("ING_API_OUTCOME_MISMATCH");
    assertThatThrownBy(()->client.read("t","src",UUID.randomUUID(),HANDOFF)).hasMessage("ING_API_OUTCOME_MISMATCH");
    assertThatThrownBy(()->client.read("t","src",run,"api:../x")).hasMessage("ING_API_OUTCOME_REQUEST_INVALID");
  }
  @Test void unknownHandoffAndTransientOwnerAreDistinct()throws Exception{
    answer(404,"",Map.of());
    assertThatThrownBy(()->client.read("t","src",run,HANDOFF)).isInstanceOf(RuntimePorts.GatewayFailure.class)
        .hasMessage("ING_EXECUTION_GATEWAY_404");
    answer(404,Map.of("code","UDP_HANDOFF_NOT_FOUND"),Map.of());
    assertThatThrownBy(()->client.read("t","src",run,HANDOFF)).isInstanceOf(RuntimePorts.UdpOutcomePort.UnknownHandoff.class);
    answer(503,"",Map.of("Retry-After","7"));
    assertThatThrownBy(()->client.read("t","src",run,HANDOFF)).isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,
        f->assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE));
    answer(403,"",Map.of());
    assertThatThrownBy(()->client.read("t","src",run,HANDOFF)).isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,
        f->assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE));
  }
  @Test void rejectedOccurrenceHasItsOwnIdempotentRequestAndExactDurableReceipt()throws Exception{
    String reference="api-page:"+UUID.randomUUID()+"/2/0",digest="b".repeat(64);
    var evidence=new RuntimePorts.UdpOutcomePort.ConflictEvidence(reference,digest);
    // Retry-After reaches the cap even with jitter. The 500 ms fallback stays below it.
    var pacing=new GatewayPacing(Map.of("ouf.ingestion.gateway.handoff-per-minute","120",
      "ouf.ingestion.gateway.server-wait-max-seconds","1")::get);
    var conflictClient=gatewayClient(pacing);
    answer(503,"",Map.of("Retry-After","1"));
    assertThatThrownBy(()->conflictClient.reportConflict("src",run,HANDOFF,evidence))
      .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,f->{
        assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
        assertThat(f.retryAfter()).contains(Duration.ofSeconds(1));
      });
    answer(200,Map.of("handoffId",HANDOFF,"durable",true,"occurrenceRef",reference,"itemSha256",digest),Map.of());
    conflictClient.reportConflict("src",run,HANDOFF,evidence);
    assertThat(requests).containsExactly("POST /api/internal/v1/handoffs/"+HANDOFF+"/conflicts",
      "POST /api/internal/v1/handoffs/"+HANDOFF+"/conflicts");
    assertThat(conflictKeys).containsExactly(reference,reference);
    var payload=json.valueToTree(Map.of("sourceId","src","ingestionRunId",run.toString(),"handoffId",HANDOFF,
      "occurrenceRef",reference,"itemSha256",digest));
    assertThat(json.readTree(conflictBodies.getFirst())).isEqualTo(payload);
    assertThat(json.readTree(conflictBodies.getLast())).isEqualTo(payload);
    answer(201,Map.of("handoffId",HANDOFF,"durable",true,"occurrenceRef",reference,"itemSha256","0".repeat(64)),Map.of());
    assertThatThrownBy(()->conflictClient.reportConflict("src",run,HANDOFF,evidence)).hasMessage("ING_UDP_CONFLICT_RECEIPT_INVALID");
  }
  @Test void fetchKeepsBodyHeadersAndTypedErrors()throws Exception{
    answer(200,"{\"items\":[]}",Map.of("X-Ouf-Source-Schema-Version","v1","X-Ouf-Source-Epoch","e1"));
    var page=client.fetchPage("gateway://sources/fixture",Map.of("resource","ITEMS"),"corr",Duration.ofSeconds(5));
    assertThat(new String(page.body(),StandardCharsets.UTF_8)).isEqualTo("{\"items\":[]}");
    assertThat(page.schemaVersion()).isEqualTo("v1");assertThat(page.epoch()).isEqualTo("e1");
    assertThat(requests).containsExactly("POST /internal/sources/v1/fetch");

    answer(429,Map.of("code","SOURCE_RATE_LIMITED","retryAfter",30,"schemaVersion","v1"),Map.of("Retry-After","12"));
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,f->{
          assertThat(f.code).isEqualTo(RuntimePorts.SourceCode.SOURCE_RATE_LIMITED);
          assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
          assertThat(f.retryAfter()).contains(Duration.ofSeconds(30));
          assertThat(f.schemaVersion).isEqualTo("v1");
        });
    answer(410,Map.of("code","SOURCE_CURSOR_EXPIRED","reason","EPOCH_CHANGED","epoch","e2"),Map.of());
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,f->{
          assertThat(f.status).isEqualTo(410);assertThat(f.reason).isEqualTo("EPOCH_CHANGED");assertThat(f.epoch).isEqualTo("e2");
          assertThat(f.errorClass()).isNotEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
        });
    answer(503,"<html>upstream</html>",Map.of("Retry-After","9"));
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,f->{
          assertThat(f).isNotInstanceOf(RuntimePorts.SourceFailure.class);
          assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
          assertThat(f.retryAfter()).contains(Duration.ofSeconds(9));
        });
    answer(401,Map.of("code","SOURCE_CREDENTIAL_REJECTED"),Map.of());
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,f->assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE));
    assertThatThrownBy(()->client.fetchPage("gateway://other/x",Map.of(),"corr",Duration.ofSeconds(5)))
        .hasMessage("ING_GATEWAY_BINDING_REQUIRED");
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
    "410,SOURCE_CURSOR_EXPIRED,CONFIGURATION", "429,SOURCE_RATE_LIMITED,TRANSIENT_SOURCE",
    "503,SOURCE_UNAVAILABLE,TRANSIENT_SOURCE", "502,SOURCE_CREDENTIAL_REJECTED,TRANSIENT_SOURCE",
    "502,SOURCE_RESPONSE_TOO_LARGE,TRANSIENT_SOURCE", "403,SOURCE_BINDING_NOT_ALLOWED,TRANSIENT_SOURCE",
    "502,SOURCE_RESPONSE_INVALID,TRANSIENT_SOURCE", "422,SOURCE_REQUEST_REJECTED,CONFIGURATION",
    "403,SOURCE_ADMISSION_DENIED,TRANSIENT_SOURCE", "400,SOURCE_REQUEST_INVALID,CONFIGURATION"})
  void typedSourceErrorsKeepOwnerEvidence(int status,RuntimePorts.SourceCode code,AdapterSpi.ErrorClass classification)throws Exception{
    var body=Map.of("code",code.name(),"reason","owner-reason");
    byte[] expected=json.writeValueAsBytes(body);
    answer(status,body,Map.of("X-Ouf-Source-Schema-Version","v3","X-Ouf-Source-Epoch","epoch-1"));
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,f->{
          assertThat(f.code).isEqualTo(code);assertThat(f.status).isEqualTo(status);
          assertThat(f.errorClass()).isEqualTo(classification);assertThat(f.reason).isEqualTo("owner-reason");
          assertThat(f.schemaVersion).isEqualTo("v3");assertThat(f.epoch).isEqualTo("epoch-1");
          assertThat(f.body).isEqualTo(expected);
        });
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"401,TRANSIENT_SOURCE","403,TRANSIENT_SOURCE","408,TRANSIENT_SOURCE",
    "500,TRANSIENT_SOURCE","400,CONFIGURATION","404,CONFIGURATION","410,CONFIGURATION"})
  void anAnswerWithoutASourceCodeIsOfTheGateway(int status,AdapterSpi.ErrorClass classification)throws Exception{
    answer(status,"<html>gateway</html>",Map.of());
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,f->{
          assertThat(f).isNotInstanceOf(RuntimePorts.SourceFailure.class);
          assertThat(f.safeCode()).isEqualTo("ING_EXECUTION_GATEWAY_"+status);
          assertThat(RunCoordinator.classify(f).errorClass()).isEqualTo(classification);
        });
  }
  @Test void unrecognizedSourceCodeUsesGatewayStatus()throws Exception{
    answer(502,Map.of("code","SOURCE_FUTURE_CODE"),Map.of("Retry-After","31"));
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,f->{
          assertThat(f.safeCode()).isEqualTo("ING_EXECUTION_GATEWAY_502");
          assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
          assertThat(f.retryAfter()).contains(Duration.ofSeconds(31));
        });
  }

  @Test void wireIdentityIsUsedOnlyForApiObservations()throws Exception{
    answer(201,Map.of("durable",true,"receiptRef","udp://handoffs/"+HANDOFF),Map.of());
    var receipt=client.deliver(UUID.randomUUID(),Map.of("handoffId",HANDOFF,"apiObservation",Map.of()),HANDOFF);
    assertThat(receipt.reference()).isEqualTo("udp://handoffs/"+HANDOFF);
    assertThatThrownBy(()->client.deliver(UUID.randomUUID(),Map.of("handoffId",HANDOFF),HANDOFF)).hasMessage("ING_HANDOFF_ID_MISMATCH");
  }

  @Test void retryAfterMayBeAnHttpDateOrExceedTheIncidentBudget()throws Exception{
    String future=java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(
        java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusHours(2));
    answer(503,Map.of("code","SOURCE_UNAVAILABLE"),Map.of("Retry-After",future));
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,
          f->assertThat(f.retryAfter().orElseThrow()).isBetween(Duration.ofMinutes(119),Duration.ofHours(2)));
    answer(429,Map.of("code","SOURCE_RATE_LIMITED","retryAfter","100000000000000000000"),Map.of());
    assertThatThrownBy(()->client.fetchPage("gateway://sources/fixture",Map.of(),"corr",Duration.ofSeconds(5)))
        .isInstanceOfSatisfying(RuntimePorts.SourceFailure.class,
          f->assertThat(f.retryAfter().orElseThrow()).isGreaterThan(Duration.ofDays(1)));
  }

  /** Vectors produced by canonical.go of ouf-vertical-mock (contentSha256 of the arrival ledger). */
  @Test void itemFingerprintMatchesTheMockLedger()throws Exception{
    var vectors=Map.of(
      "{\"id\":\"E-000042\",\"revision\":7,\"op\":\"UPSERT\",\"changedAt\":\"2026-11-24T22:15:02Z\",\"properties\":{\"id\":\"E-000042\",\"nome\":\"Caffè €\",\"quota\":12.5,\"piccolo\":1e-7,\"grande\":1e21,\"intero\":3,\"negativo\":-0.000001,\"nullo\":null,\"vero\":true,\"geo\":{\"type\":\"Point\",\"coordinates\":[13.7768,45.6495]}}}",
      "d27371cff67a6cf121b0df68452cc33f26cf21048cd6bba4bdc6823f634146de",
      "{\"id\":\"x\\u0001\\t\\\"\\\\\",\"revision\":9007199254740993,\"op\":\"DELETE\",\"changedAt\":\"2026-11-24T22:15:03.5Z\"}",
      "6f6b58e616a62e4a47c449b2c4c8332e5f0ad3e8cebaec883d74d72ac6523d27",
      "{\"properties\":{\"é\":1,\"e\":2,\"😀\":3,\"ｚ\":4,\"Z\":5,\"a\":[1.0,2.50,100,0.1,123456789012345680000]},\"id\":\"u\",\"revision\":2,\"op\":\"UPSERT\",\"changedAt\":\"2026-11-24T22:15:04Z\"}",
      "7907347077b9ef69c954f2e11a23e37eb6b0f23c5f3c3b92a1dd173f8e2152ec");
    for(var vector:vectors.entrySet())
      assertThat(VerticalCanonicalJson.hash(json.readTree(vector.getKey()))).as(vector.getKey()).isEqualTo(vector.getValue());
  }

  static ExecutionBundle publishedVertical(Map<String,Object> runtimeExtra,String acquisition){
    var read=Map.<String,Object>of("api",Map.of("collection","places","schemaVersion","approved","fieldsSha256","1".repeat(64),
        "deltaMode","CURSOR","pageSize",10));
    var execution=new LinkedHashMap<String,Object>(Map.of("acquisitionMode",VerticalSourceAdapter.MODE,"adapterId",VerticalSourceAdapter.ID,
        "adapterRuntimeVersion","1.0.0","sourceSchemaRef","schema:1","sourceSchemaId","places","sourceSchemaVersion","1",
        "semanticPublicationSetRef","semantic:1","adapterProfileRef","adapter://vertical-source/1","observationPolicy","PROVENANCE_OBSERVED_AT"));
    execution.put("readParameters",read);
    var runtime=new LinkedHashMap<String,Object>(Map.of("execution",execution));
    runtime.putAll(runtimeExtra);
    var sync=new HashMap<String,Object>(Map.of("mode","CURSOR","deltaModes",List.of("CURSOR"),"pageSize",10,"bootstrap","CURSOR_FROM_START",
        "deletions","EXPLICIT","maxLateness","PT10M","epoch","journal-A","retention","P7D"));
    sync.put("retainedFrom",null);
    var extraction=Map.<String,Object>of("runtime",runtime,"projection",Map.of("PLACE",List.of("id","name")),"sync",sync);
    var syncProfile=Map.<String,Object>of("bootstrap","FULL_SNAPSHOT","incremental","CHANGE_TOKEN","pageSize",10,"pollInterval","PT1M",
        "operationalPolicy",Map.of("sourceTimeoutSeconds",20));
    var published=Map.<String,Object>of("dataAccessPolicies",List.of(Map.of("target","urn:name","label","OPEN","scope","PROPERTY")),
        "extractionProfile",extraction,"semanticMapping",Map.of("sourceType",Map.of("sourceId","source","typeCode","PLACE"),
          "propertyMappings",List.of(Map.of("sourceField","name","targetPropertyIri","urn:name","transform","IDENTITY"))),
        "changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"),"sourceObjectIdentityPolicy",Map.of("sourceFields",List.of("id")));
    return new ExecutionBundle("bundle","1","sha256:pinned","source",acquisition,"gateway://sources/fixture",
        Map.of("publishedBundle",published,"syncProfile",syncProfile,"extractionProfile",extraction));
  }
  @Test void publishedBundleMapsTheApprovedCollectionAndFailsClosedOtherwise(){
    var mapped=PublishedExecutionMapper.map(publishedVertical(Map.of(),"PULL"));
    assertThat(mapped.acquisitionMode()).isEqualTo(VerticalSourceAdapter.MODE);
    var profile=VerticalSourceAdapter.profile(mapped);
    assertThat(profile.collection()).isEqualTo("places");assertThat(profile.maxPages()).isEqualTo(4);
    assertThat(profile.retention()).isEqualTo(Duration.ofDays(8).plusMinutes(10));
    var same=PublishedActivation.map(PublishedActivation.map(PublishedActivation.map(PublishedActivation.map(
        mapped.configuration(),"publishedBundle"),"extractionProfile"),"runtime"),"execution").get("readParameters");
    assertThat(PublishedExecutionMapper.map(publishedVertical(Map.of("readParameters",same),"PULL")).acquisitionMode())
        .isEqualTo(VerticalSourceAdapter.MODE);
    assertThatThrownBy(()->PublishedExecutionMapper.map(publishedVertical(Map.of("readParameters",Map.of("api",Map.of())),"PULL")))
        .hasMessage("ING_EXECUTION_PROFILE_INVALID");
    assertThatThrownBy(()->PublishedExecutionMapper.map(publishedVertical(Map.of(),"MANAGED"))).hasMessage("ING_EXECUTION_PROFILE_INVALID");
  }

  @Test void verticalBundleFailsClosedWhileTheAdapterIsDisabled(){
    var disabled=new StaticListableBeanFactory().getBeanProvider(VerticalPollWorker.class);
    var resolver=new ExecutionRuntimeConfiguration().executionAdapters(client,json,disabled);
    var bundle=new ExecutionBundle("b","1","sha256:x","src",VerticalSourceAdapter.MODE,"gateway://sources/fixture",Map.of());
    assertThatThrownBy(()->resolver.resolve(bundle)).hasMessage("ING_API_OUTCOMES_REQUIRED");
  }

  @Test void incompatibleBootstrapOrConflictingSchemaPinsFailBeforeFetch(){
    var bundle=PublishedExecutionMapper.map(publishedVertical(Map.of(),"PULL"));
    var original=PublishedActivation.map(PublishedActivation.map(bundle.configuration(),"extractionProfile"),"sync");
    for(var change:List.of(Map.of("bootstrap","SNAPSHOT"),Map.of("deletions","SNAPSHOT_ABSENCE"),
        Map.of("retainedFrom","yesterday"),Map.of("mode","WATERMARK"),Map.of("schemaVersion","other"),
        Map.of("fieldsSha256","2".repeat(64)),Map.of("maxInFlightPages",17),Map.of("retention","invalid"))){
      var sync=new HashMap<String,Object>(original);sync.putAll(change);
      var config=new HashMap<>(bundle.configuration());config.put("extractionProfile",Map.of("sync",sync));
      var invalid=new ExecutionBundle("b","1","test",bundle.sourceId(),bundle.acquisitionMode(),bundle.bindingRef(),config);
      assertThatThrownBy(()->VerticalSourceAdapter.profile(invalid)).hasMessage("ING_EXECUTION_PROFILE_INVALID");
    }
    var missing=new HashMap<>(original);missing.remove("retainedFrom");
    var config=new HashMap<>(bundle.configuration());config.put("extractionProfile",Map.of("sync",missing));
    assertThatThrownBy(()->VerticalSourceAdapter.profile(new ExecutionBundle("b","1","test",
        bundle.sourceId(),bundle.acquisitionMode(),bundle.bindingRef(),config))).hasMessage("ING_EXECUTION_PROFILE_INVALID");
    assertThat(requests).isEmpty();
  }

  @Test void fallbackSchemaMustMatchTheItemsPageAndItsHeaders()throws Exception{
    var b=PublishedExecutionMapper.map(publishedVertical(Map.of(),"PULL"));
    var p=VerticalSourceAdapter.profile(b);
    var gateway=mock(RuntimePorts.GatewaySourcePort.class);
    var adapter=new VerticalSourceAdapter(gateway,json,null);
    Map<String,Object> items=Map.of("resource","ITEMS","mode","CURSOR","collection","places","limit",10);
    Map<String,Object> schema=Map.of("resource","SCHEMA","collection","places");
    byte[] page=json.writeValueAsBytes(Map.of("mode","CURSOR","collection","places","schemaVersion",p.version(),"epoch",p.epoch()));
    when(gateway.fetchPage(eq(b.bindingRef()),eq(items),eq("corr"),eq(p.timeout())))
        .thenReturn(new RuntimePorts.SourcePage(page,p.version(),p.epoch()));
    byte[] approved=json.writeValueAsBytes(Map.of("collection","places","schemaVersion",p.version(),"fieldsSha256",p.fields()));
    byte[] changed=json.writeValueAsBytes(Map.of("collection","places","schemaVersion","next","fieldsSha256",p.fields()));
    when(gateway.fetchPage(eq(b.bindingRef()),eq(schema),eq("corr"),eq(p.timeout())))
        .thenReturn(new RuntimePorts.SourcePage(approved,p.version(),p.epoch()),
          new RuntimePorts.SourcePage(changed,"next",p.epoch()),new RuntimePorts.SourcePage(approved,"other",p.epoch()));
    assertThat(adapter.fetch(b,p,null,"corr").approved(p)).isTrue();
    assertThat(adapter.fetch(b,p,null,"corr").approved(p)).isFalse();
    assertThatThrownBy(()->adapter.fetch(b,p,null,"corr")).hasMessage("ING_API_RESPONSE_INVALID");
  }

  @Test void theSameExactIdentityInTwoEpochsHasDifferentHandoffs()throws Exception{
    var bundle=PublishedExecutionMapper.map(publishedVertical(Map.of(),"PULL"));
    var profile=VerticalSourceAdapter.profile(bundle);
    var configuration=new LinkedHashMap<>(bundle.configuration());
    var extraction=new LinkedHashMap<>(PublishedActivation.map(configuration,"extractionProfile"));
    var sync=new LinkedHashMap<>(PublishedActivation.map(extraction,"sync"));
    sync.put("epoch","next-epoch");
    extraction.put("sync",sync);configuration.put("extractionProfile",extraction);
    var changed=new ExecutionBundle(bundle.bundleId(),bundle.bundleVersion(),bundle.checksum(),
      bundle.sourceId(),bundle.acquisitionMode(),bundle.bindingRef(),configuration);
    var adapter=new VerticalSourceAdapter(mock(RuntimePorts.GatewaySourcePort.class),json,null);
    var item=json.readTree("{\"id\":\" x \",\"op\":\"DELETE\",\"changedAt\":\"2026-11-29T08:00:00Z\",\"revision\":9223372036854775807}");
    var first=adapter.event(item,null,profile,"tenant",bundle,0);
    var second=adapter.event(item,null,VerticalSourceAdapter.profile(changed),"tenant",changed,0);
    var vector=json.valueToTree(Arrays.asList("tenant",bundle.sourceId(),profile.collection(),profile.epoch(),
      "EVENT"," x ","9223372036854775807",null,CanonicalRecordPipeline.bundleRef(bundle)));
    assertThat(first.wireId()).isEqualTo("api:"+VerticalCanonicalJson.hash(vector)).isNotEqualTo(second.wireId());
    assertThat(first.digest()).isEqualTo(second.digest());
  }

  @Test void revisionInputKeepsConsecutiveIntegersAboveBinary64Distinct()throws Exception{
    var first=json.readTree("{\"id\":\"x\",\"op\":\"DELETE\",\"changedAt\":\"2026-11-29T08:00:00Z\",\"revision\":9007199254740992}");
    var second=json.readTree("{\"id\":\"x\",\"op\":\"DELETE\",\"changedAt\":\"2026-11-29T08:00:00Z\",\"revision\":9007199254740993}");
    assertThat(VerticalSourceAdapter.itemDigest(first)).isNotEqualTo(VerticalSourceAdapter.itemDigest(second));
    assertThat(VerticalSourceAdapter.itemDigest(second)).isEqualTo(VerticalCanonicalJson.hash(json.readTree(
      "{\"id\":\"x\",\"op\":\"DELETE\",\"changedAt\":\"2026-11-29T08:00:00Z\",\"revision\":\"9007199254740993\"}")));
  }
}
