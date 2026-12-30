package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ExecutionGatewayClientTest {
  @TempDir Path directory;

  @Test void singleOriginalAndLotOutcomesWaitBeyondTheGateway()throws Exception{
    var token=Files.writeString(directory.resolve("token"),"test-token");
    var client=new ExecutionGatewayClient(new ObjectMapper(),null,"https://gateway.invalid",token.toString());
    var http=mock(java.net.http.HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(client,"http",http);
    var calls=new ArrayList<java.net.http.HttpRequest>();
    when(http.<byte[]>sendAsync(any(),any())).thenAnswer(invocation->{
      calls.add(invocation.getArgument(0));
      return java.util.concurrent.CompletableFuture.failedFuture(new java.net.http.HttpTimeoutException("lost"));
    });
    var lot=LotJson.obj().put("ingestionRunId",UUID.randomUUID().toString());
    lot.putObject("scope").put("sourceId","s");
    String key="raw:"+"a".repeat(64);
    assertThatThrownBy(()->client.lotRaw(lot,"type","object",new byte[]{1},key,null,"datalake.write"))
        .isInstanceOf(RuntimePorts.GatewayFailure.class).hasMessage("ING_LAKE_RESPONSE_TIMEOUT");
    assertThat(calls.getFirst().headers().firstValue("Idempotency-Key")).contains(key);
    assertThatThrownBy(()->client.lotOutcomes(lot,"0",null)).isInstanceOf(RuntimePorts.GatewayFailure.class);
    for(String route:List.of(LotRuntime.UDP,LotRuntime.ONBOARDING))
      assertThatThrownBy(()->client.startLot(route,lot,key,null,null).get()).isInstanceOf(RuntimePorts.GatewayFailure.class);
    assertThat(calls).hasSize(4).allSatisfy(call->assertThat(call.timeout()).contains(Duration.ofSeconds(40)));
  }

  @Test void reservationsAndFileSilenceCoverTheExchange(){
    assertThat(CodelistIndexReading.LEASE_SECONDS).isGreaterThan(40);
    assertThat(FileReadSettings.DEFAULT.call()).isEqualTo(Duration.ofSeconds(40));
    assertThat(FileReadSettings.DEFAULT.idle()).isGreaterThanOrEqualTo(Duration.ofSeconds(40));
  }

  @Test void rereadsTheTokenFileAcrossRotation()throws Exception{
    Path token=directory.resolve("token");
    Files.writeString(token,"");
    var waits=new ArrayList<Long>();
    String value=WorkloadTokenFile.read(token,millis->{
      waits.add(millis);
      String replacement=waits.size()==1?"eyJhbGciOiJSUzI1NiJ9.":"complete-token";
      assertThatCode(()->Files.writeString(token,replacement)).doesNotThrowAnyException();
    });
    assertThat(waits).containsExactly(25L,50L);
    assertThat(value).isEqualTo("complete-token");
  }

  @ParameterizedTest @ValueSource(strings={"", "eyJhbGciOiJSUzI1NiJ9.", "partial token"})
  void incompleteTokenStopsBeforePostAndRotationRecovers(String incomplete)throws Exception{
    Path token=directory.resolve("token");
    Files.writeString(token,incomplete);
    var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    var requests=new AtomicInteger();
    server.createContext("/",exchange->{
      requests.incrementAndGet();
      try{exchange.sendResponseHeaders(200,-1);}finally{exchange.close();}
    });
    server.start();
    try{
      var client=new ExecutionGatewayClient(new ObjectMapper(),mock(RunExecutionRepository.class),
          "http://127.0.0.1:"+server.getAddress().getPort(),token.toString());
      assertThatThrownBy(()->client.fetch("gateway://fixture",Map.of(),"corr"))
          .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,f->{
            assertThat(f.safeCode()).isEqualTo("ING_WORKLOAD_TOKEN_INVALID");
            assertThat(f.errorClass()).isEqualTo(AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
          });
      assertThat(requests).hasValue(0);
      Files.writeString(token,"rotated-token");
      client.fetch("gateway://fixture",Map.of(),"corr");
      assertThat(requests).hasValue(1);
    }finally{server.stop(0);}
  }

  @Test void rejectsAcceptedWithoutDurableAckAndChecksManagedBytes()throws Exception{
    var json=new ObjectMapper();var mode=new AtomicInteger();UUID handoff=UUID.randomUUID();
    Path token=Files.createTempFile("execution-client-",".token");Files.writeString(token,"test-token");
    var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/",exchange->{try{
      if(!"Bearer test-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))){exchange.sendResponseHeaders(403,-1);return;}
      byte[] response=exchange.getRequestURI().getPath().contains("content")?new byte[]{1,2,4}:json.writeValueAsBytes(Map.of("durable",true,"receiptRef","udp://handoffs/"+handoff));
      exchange.sendResponseHeaders(mode.get()==0?202:exchange.getRequestURI().getPath().contains("content")?200:201,response.length);exchange.getResponseBody().write(response);
    }finally{exchange.close();}});server.start();
    try{
      var client=new ExecutionGatewayClient(json,mock(RunExecutionRepository.class),"http://127.0.0.1:"+server.getAddress().getPort(),token.toString());
      assertThatThrownBy(()->client.deliver(handoff,Map.of("handoffId",handoff.toString()),"key")).hasMessage("ING_EXECUTION_GATEWAY_202");
      mode.set(1);assertThat(client.deliver(handoff,Map.of("handoffId",handoff.toString()),"key").durable()).isTrue();
      assertThatThrownBy(()->client.read("object://file/asset",3,ExecutionGatewayClient.hash(new byte[]{1,2,3}))).hasMessage("ING_MANAGED_INTEGRITY_MISMATCH");
      Files.writeString(token,"rotated-token");assertThatThrownBy(()->client.deliver(handoff,Map.of("handoffId",handoff.toString()),"key")).hasMessage("ING_EXECUTION_GATEWAY_403");
    }finally{server.stop(0);Files.deleteIfExists(token);}
  }

  @ParameterizedTest
  @ValueSource(ints={404,405,422,307,201})
  void rowDeliveryUsesOnlyDedicatedPathAndClassifiesResponse(int status)throws Exception{
    Path token=directory.resolve("token");
    Files.writeString(token,"fixture-token");
    var json=new ObjectMapper();
    var handoff=UUID.randomUUID();
    var payload=rowPayload(handoff);
    String key="fixture-"+handoff;
    var requests=Collections.synchronizedList(new ArrayList<String>());
    var keys=Collections.synchronizedList(new ArrayList<String>());
    var server=HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(),0),0);
    server.createContext("/",exchange->{
      try{
        requests.add(exchange.getRequestURI().getPath());
        keys.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
        exchange.getRequestBody().readAllBytes();
        exchange.getResponseHeaders().set("Location","/api/internal/v1/handoffs");
        exchange.getResponseHeaders().set("Retry-After","30");
        byte[] response=json.writeValueAsBytes(Map.of("durable",false,"receiptRef","udp://handoffs/"+handoff));
        exchange.sendResponseHeaders(status,response.length);
        exchange.getResponseBody().write(response);
      }finally{exchange.close();}
    });
    server.start();
    try {
      String endpoint="http://localhost:"+server.getAddress().getPort();
      var runs=mock(RunExecutionRepository.class);
      var disabled=new ExecutionGatewayClient(json,runs,endpoint,token.toString());
      assertThatThrownBy(()->disabled.deliver(handoff,payload,key)).hasMessage("ING_PROVENANCE_ROW_DISABLED");
      var enabled=new ExecutionGatewayClient(json,runs,endpoint,token.toString(),new GatewayPacing(k->null),true);
      var invalid=new LinkedHashMap<>(payload);
      invalid.put(RowProvenance.FIELD,Map.of("version",2,"row",Map.of()));
      assertThatThrownBy(()->enabled.deliver(handoff,invalid,key)).hasMessage("ING_CONTRACT_INVALID");
      assertThat(requests).isEmpty();
      assertThatThrownBy(()->enabled.deliver(handoff,payload,key))
          .isInstanceOfSatisfying(RuntimePorts.GatewayFailure.class,failure->{
            assertThat(failure.safeCode()).isEqualTo(status==201?"ING_ROW_ACK_UNCONFIRMED":"ING_EXECUTION_GATEWAY_"+status);
            assertThat(failure.errorClass()).isEqualTo(status==307||status==422
                ?AdapterSpi.ErrorClass.CONFIGURATION:AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
            if(status==404||status==405)assertThat(failure.retryAfter()).hasValueSatisfying(
                wait->assertThat(wait).isGreaterThanOrEqualTo(java.time.Duration.ofSeconds(30)));
          });
      assertThat(requests).containsExactly("/rc3/row/v1/handoff");
      assertThat(keys).containsExactly(key);
    } finally {server.stop(0);}
  }

  @Test void lotHandoffsShareTheHandoffLimiter() throws Exception {
    var pacing=new GatewayPacing(k->k.endsWith(".handoff-per-minute")?"1":null);
    pacing.handoff.acquire();
    var client=new ExecutionGatewayClient(new com.fasterxml.jackson.databind.ObjectMapper(),null,"http://127.0.0.1:1","unused",pacing,true);
    var document=LotJson.obj();
    document.set("lot",LotVectors.fixture("esempi/esito").required("lot"));
    document.putObject("item").put("handoffId","one");
    document.putObject("payload").put("handoffId","one");
    assertThatThrownBy(()->client.postLot(LotRuntime.HANDOFF,document,"handoff:"+"0".repeat(64),null,"sha256:"+"0".repeat(64))).hasMessage("ING_GATEWAY_PACING_WAIT");
  }

  @Test void interruptedRowAckIsRetriedWithTheSameRequest() throws Exception {
    Path token=directory.resolve("token");
    Files.writeString(token,"fixture-token");
    var json=new ObjectMapper();
    UUID handoff=UUID.randomUUID();
    var payload=rowPayload(handoff);
    String key="fixture-"+handoff;
    String receiptRef="udp://handoffs/"+handoff;
    var accepted=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    record Request(String path,String key,String body) {}
    var requests=Collections.synchronizedList(new ArrayList<Request>());
    var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/",exchange->{
      try {
        String body=new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8);
        requests.add(new Request(exchange.getRequestURI().getPath(),
            exchange.getRequestHeaders().getFirst("Idempotency-Key"),body));
        if(requests.size()==1){
          accepted.countDown();
          release.await(10,TimeUnit.SECONDS);
        }else{
          byte[] response=json.writeValueAsBytes(Map.of("durable",true,"receiptRef",receiptRef));
          exchange.sendResponseHeaders(201,response.length);
          exchange.getResponseBody().write(response);
        }
      }catch(InterruptedException stopped){
        Thread.currentThread().interrupt();
      }finally{exchange.close();}
    });
    var repository=mock(DurablePipelineRepository.class);
    when(repository.claim(anyString(),any(),eq(true)))
        .thenReturn(Optional.of(new DurablePipelineRepository.ClaimedHandoff(handoff,payload,key,1)))
        .thenReturn(Optional.of(new DurablePipelineRepository.ClaimedHandoff(handoff,payload,key,2)));
    doAnswer(call->{
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
      return null;
    }).when(repository).retry(eq(handoff),anyString(),eq("ING_ROW_ACK_UNCONFIRMED"),any(),eq(false));
    var client=new ExecutionGatewayClient(json,mock(RunExecutionRepository.class),
        "http://127.0.0.1:"+server.getAddress().getPort(),token.toString(),new GatewayPacing(k->null),true);
    var outbox=new OutboxDispatcher(repository,client,mock(IngestionMetrics.class),true);
    var dispatch=new FutureTask<>(()->{
      assertThat(outbox.dispatchOne("first")).isTrue();
      return Thread.currentThread().isInterrupted();
    });
    server.start();
    Thread worker=Thread.ofVirtual().start(dispatch);
    try {
      assertThat(accepted.await(5,TimeUnit.SECONDS)).isTrue();
      worker.interrupt();
      assertThat(dispatch.get(5,TimeUnit.SECONDS)).isTrue();
      verify(repository).retry(eq(handoff),startsWith("first:"),eq("ING_ROW_ACK_UNCONFIRMED"),
          argThat(delay->delay.compareTo(Duration.ZERO)>0),eq(false));
      verify(repository,never()).acknowledge(any(),anyString(),anyString());

      release.countDown();
      assertThat(outbox.dispatchOne("retry")).isTrue();
      verify(repository).acknowledge(eq(handoff),startsWith("retry:"),eq(receiptRef));
      var first=new Request("/rc3/row/v1/handoff",key,json.writeValueAsString(payload));
      assertThat(requests).containsExactly(first,first);
    }finally{
      worker.interrupt();
      release.countDown();
      server.stop(0);
    }
  }

  private static Map<String,Object> rowPayload(UUID handoff){
    return Map.ofEntries(
        Map.entry("handoffId",handoff.toString()), Map.entry("ingestionRunId",UUID.randomUUID().toString()),
        Map.entry("ingestionId","fixture-ingestion"),Map.entry("lineageId",UUID.randomUUID().toString()),
        Map.entry("sourceIdentity",Map.of("sourceId","fixture-source","typeCode","PLACE","sourceObjectId","row-1")),
        Map.entry("operation","UPSERT"),Map.entry("canonicalPayload",Map.of()),
        Map.entry("contentHash","sha256:fixture"),Map.entry("acquiredAt","2026-11-26T15:30:00Z"),
        Map.entry("contractRefs",Map.of("sourceSchemaRef","schema:1","bundleRef","bundle:1",
            "semanticPublicationSetRef","semantic:1","adapterProfileRef","adapter:1")),
        Map.entry("changeRepresentation",Map.of("mode","FULL_SNAPSHOT")),
        Map.entry("publicationRef","bundle:1"),
        Map.entry(RowProvenance.FIELD,Map.of("version",1,"row",Map.of("consultedOn",
            Map.of("value","2026-11-26","sourceField","data_consultazione")))));
  }

  @Test void schemaNoticePostsOwnerReportAndRequiresMatchingReceipt()throws Exception{
    var json=new ObjectMapper();
    var expected=new java.util.concurrent.atomic.AtomicReference<Map<String,Object>>();
    var status=new AtomicInteger(201);
    var sharedReceipt=new java.util.concurrent.atomic.AtomicBoolean();
    var key=UUID.randomUUID().toString();
    Path token=directory.resolve("workload-token");
    Files.writeString(token,UUID.randomUUID().toString());
    var server=HttpServer.create(new InetSocketAddress(java.net.InetAddress.getLoopbackAddress(),0),0);
    server.createContext("/",exchange->{try{
      expected.set(json.readValue(exchange.getRequestBody(),new com.fasterxml.jackson.core.type.TypeReference<>(){}));
      String receiptKey=status.get()==202?"different":key;
      byte[] response=json.writeValueAsBytes(sharedReceipt.get()?Map.of("noticeId","owner-notice"):
        Map.of("detail",Map.of("incidentKey",receiptKey)));
      exchange.sendResponseHeaders(status.get()==202?201:status.get(),response.length);
      exchange.getResponseBody().write(response);
    }finally{exchange.close();}});
    server.start();
    try{
      var address=new java.net.URI("http",null,server.getAddress().getAddress().getHostAddress(),
        server.getAddress().getPort(),null,null,null);
      var client=new ExecutionGatewayClient(json,mock(RunExecutionRepository.class),address.toString(),token.toString());
      var opening=Map.<String,Object>of("incidentKey",key,"state","OPEN","observedSchemaRef","api-schema:fixture",
          "previousFingerprint","previous","observedFingerprint","observed","classification","UNKNOWN");
      client.schemaNotice("edicole",opening);
      assertThat(expected.get()).containsEntry("observedSchemaRef","api-schema:fixture").containsEntry("detail",opening);
      status.set(200);
      client.schemaNotice("edicole",opening);
      sharedReceipt.set(true);
      client.schemaNotice("edicole",opening);
      sharedReceipt.set(false);
      status.set(202);
      assertThatThrownBy(()->client.schemaNotice("edicole",opening)).hasMessage("ING_SCHEMA_NOTICE_RECEIPT_INVALID");
    }finally{server.stop(0);}
  }
}
