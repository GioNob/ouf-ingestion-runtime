package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.MockHttpServletRequest;

/** An approved file read from Onboarding: slow is not silent, and its size is the one that Onboarding admits. */
class FileReadTest {
  @TempDir Path dir;
  private static final String REF="object://staging/file";
  private final ExecutorService pool=Executors.newCachedThreadPool();
  private final AtomicInteger requests=new AtomicInteger();
  private HttpServer server;

  @FunctionalInterface private interface Answer{void send(HttpExchange exchange)throws Exception;}

  private ExecutionGatewayClient client(FileReadSettings files,Answer answer)throws Exception{
    server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.setExecutor(pool);
    server.createContext("/",exchange->{
      requests.incrementAndGet();
      try(exchange){answer.send(exchange);}
      catch(Exception closed){Thread.currentThread().interrupt();}
    });
    server.start();
    var token=Files.writeString(dir.resolve("token"),"synthetic-token");
    return new ExecutionGatewayClient(JSON,null,"http://127.0.0.1:"+server.getAddress().getPort(),token.toString(),
        new GatewayPacing(key->null),false,files);
  }
  @AfterEach void stop(){
    pool.shutdownNow();
    if(server!=null)server.stop(0);
  }
  private static FileReadSettings settings(long idle,long call,int bytes){
    return new FileReadSettings(Duration.ofSeconds(3),Duration.ofMillis(idle),Duration.ofMillis(call),bytes);
  }
  // Exercise the two transport clocks independently at a shorter timescale.
  private static FileReadSettings transportClocks(long idle,long call){
    var limits=org.mockito.Mockito.mock(FileReadSettings.class);
    org.mockito.Mockito.when(limits.connect()).thenReturn(Duration.ofSeconds(3));
    org.mockito.Mockito.when(limits.idle()).thenReturn(Duration.ofMillis(idle));
    org.mockito.Mockito.when(limits.call()).thenReturn(Duration.ofMillis(call));
    org.mockito.Mockito.when(limits.maxBytes()).thenReturn(1000);
    return limits;
  }
  /** One byte at a time. */
  private static Answer drip(int bytes,long every){
    return exchange->{
      exchange.sendResponseHeaders(200,bytes);
      for(int i=0;i<bytes;i++){
        exchange.getResponseBody().write(1);
        exchange.getResponseBody().flush();
        Thread.sleep(every);
      }
    };
  }
  private static byte[] ones(int bytes){
    var content=new byte[bytes];
    java.util.Arrays.fill(content,(byte)1);
    return content;
  }
  private void waits(ExecutionGatewayClient client,int bytes){
    long start=System.nanoTime();
    var failure=assertThrows(RuntimePorts.GatewayFailure.class,()->client.read(REF,bytes,digest(ones(bytes))));
    assertTrue(Duration.ofNanos(System.nanoTime()-start).toSeconds()<5);
    assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,failure.errorClass());
    assertFalse(LotFailure.of(failure).definitive());
  }

  @Test void aSlowDownloadThatGoesOnArrives()throws Exception{
    var client=client(FileReadSettings.DEFAULT,drip(15,1000));
    assertArrayEquals(ones(15),client.read(REF,15,digest(ones(15))));
  }
  @Test void aPeerThatFallsSilentFreesItsWorker()throws Exception{
    waits(client(transportClocks(500,60_000),exchange->{
      exchange.sendResponseHeaders(200,2);
      exchange.getResponseBody().write(1);
      exchange.getResponseBody().flush();
      Thread.sleep(30_000);
    }),2);
  }
  @Test void aPeerThatNeverAnswersFreesItsWorker()throws Exception{
    waits(client(transportClocks(500,60_000),exchange->Thread.sleep(30_000)),2);
  }
  @Test void aDownloadThatNeverEndsHasATotal()throws Exception{
    waits(client(transportClocks(1000,1500),drip(300,100)),300);
  }

  @Test void aFileThatOnboardingAdmitsIsNotTooLargeHere()throws Exception{
    byte[] content=ones(52_428_800);
    var client=client(FileReadSettings.DEFAULT,exchange->{
      exchange.sendResponseHeaders(200,content.length);
      exchange.getResponseBody().write(content);
    });
    assertEquals(content.length,client.read(REF,content.length,digest(content)).length);
  }

  @Test void approvedWorkWaitsForALargerLimit()throws Exception{
    var client=client(settings(500,1000,10),drip(11,0));
    var refused=assertThrows(RuntimePorts.GatewayFailure.class,()->client.read(REF,11,digest(ones(11))));
    assertEquals("ING_FILE_TOO_LARGE",refused.safeCode());
    assertEquals(LotFailure.Reason.CONFIGURATION,LotFailure.of(refused).reason());
    assertEquals(0,requests.get());
  }

  private void refusedBeforeTheApproval(ThrowingCheck check){
    var refused=assertThrows(RuntimePorts.GatewayFailure.class,check::run);
    var answer=new MappingApi(null,null).refused(refused,new MockHttpServletRequest());
    assertEquals(422,answer.getStatusCode().value());
    assertEquals(Map.of("code","ING_FILE_TOO_LARGE"),answer.getBody());
  }
  @FunctionalInterface private interface ThrowingCheck{void run()throws Exception;}

  @Test void aFileLargerThanTheInstallationReadsIsRefusedInTheCheck(){
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.files=settings(500,1000,10);
    refusedBeforeTheApproval(()->csv.setupCandidate(null,null));
    assertFalse(csv.installation.journal.<Boolean>control(csv.scope,s->s.has("attestation")));
  }
  /** With so many rows only the delivery in groups is possible, and it does not take such a file. */
  @Test void aFileTooLargeForTheDeliveryInGroupsIsRefusedInTheCheck(){
    refusedBeforeTheApproval(()->LotBulkRuntimeTest.file(dir,LotBulkSettings.SINGLE_ROWS+1,
        new LotBulkSettings(true,100_000,1000,1000,2_097_152,4,0,2,2_097_152,16_777_216,40)));
  }

  @Test void theInstallationSetsTheLimits(){
    var context=new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withInitializer(c->c.getBeanFactory().setConversionService(
            org.springframework.boot.convert.ApplicationConversionService.getSharedInstance()))
        .withUserConfiguration(FileReadSettings.class);
    context.run(c->assertEquals(FileReadSettings.DEFAULT,c.getBean(FileReadSettings.class)));
    context.withPropertyValues("ouf.ingestion.file-read.connect-timeout=PT1S","ouf.ingestion.file-read.idle-timeout=PT2S",
            "ouf.ingestion.file-read.call-timeout=PT30S","ouf.ingestion.file-read.max-bytes=20")
        .run(c->assertEquals(new FileReadSettings(Duration.ofSeconds(1),Duration.ofSeconds(40),Duration.ofSeconds(40),20),
            c.getBean(FileReadSettings.class)));
    context.withPropertyValues("ouf.ingestion.file-read.idle-timeout=PT0S").run(c->assertNotNull(c.getStartupFailure()));
  }
  @Test void legacyTimeoutOverridesCannotChangeTheCsvExchange(){
    for(int seconds:new int[]{10,60}){
      var files=settings(seconds*1000,seconds*1000,1000);
      var bulk=new LotBulkSettings(true,100_000,1000,1000,2_097_152,4,0,2,2_097_152,16_777_216,seconds);
      assertAll(()->assertEquals(Duration.ofSeconds(40),files.call()),
          ()->assertEquals(Duration.ofSeconds(40),files.idle()),
          ()->assertEquals(40,bulk.requestSeconds()));
    }
  }
  @Test void theLimitsAreCheckedAtTheStart(){
    for(long wrong:new long[]{0,-1,80_001}){
      assertThrows(IllegalArgumentException.class,()->settings(wrong,1000,10));
      assertThrows(IllegalArgumentException.class,()->settings(1000,wrong,10));
    }
    assertThrows(IllegalArgumentException.class,()->settings(1000,1000,0));
    assertThrows(IllegalArgumentException.class,()->settings(1000,1000,FileReadSettings.CEILING+1));
  }
}
