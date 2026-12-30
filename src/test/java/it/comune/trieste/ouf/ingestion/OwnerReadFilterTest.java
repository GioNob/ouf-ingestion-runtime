package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.*;

class OwnerReadFilterTest {
  @Test void timeoutWinsWhileTheChainIsStillBusyAndNoLateBodyCanEscape()throws Exception{
    var filter=new OwnerReadFilter();
    String path=GatewayReadReceiptVerifier.ACQUISITION_PATH;
    var request=new MockHttpServletRequest("POST",path);
    var flushed=new CountDownLatch(1);
    var response=new MockHttpServletResponse(){
      @Override public void flushBuffer(){super.flushBuffer();flushed.countDown();}
    };
    try(var outer=ExchangeDeadline.enter(ExchangeDeadline.after(Duration.ofMillis(350)))){
      filter.doFilter(request,response,(in,out)->{
        out.getOutputStream().write("private".getBytes());
        try{assertTrue(flushed.await(3,TimeUnit.SECONDS));}
        catch(InterruptedException stopped){throw new AssertionError(stopped);}
        assertEquals(503,response.getStatus());
        ((jakarta.servlet.http.HttpServletResponse)out).setStatus(200);
        out.getOutputStream().write("late".getBytes());
      });
    }
    assertEquals("5",response.getHeader("Retry-After"));
    assertEquals("no-store",response.getHeader("Cache-Control"));
    assertEquals(503,response.getStatus());
    assertEquals("{\"code\":\"ING_ACQUISITION_UNAVAILABLE\",\"state\":\"WAITING\"}",response.getContentAsString());
    assertEquals(Duration.ofSeconds(40),ExchangeDeadline.limit(ExchangeDeadline.CSV));
  }

  @Test void nestedReadsIncludingParallelWorkShareTheTimeRemaining()throws Exception{
    String path="/api/internal/v1/ingestion/mapping-compatibility";
    assertEquals(Duration.ofSeconds(19),OwnerReadFilter.budget(GatewayReadReceiptVerifier.ACQUISITION_PATH,"POST"));
    assertEquals(Duration.ofSeconds(29),OwnerReadFilter.budget(path,"POST"));
    assertEquals(Duration.ofSeconds(9),OwnerReadFilter.budget("/api/internal/v1/ingestion/operations/quarantines","POST"));
    var response=new MockHttpServletResponse();
    new OwnerReadFilter().doFilter(new MockHttpServletRequest("POST",path),response,(in,out)->{
      var first=ExchangeDeadline.limit(ExchangeDeadline.CSV);
      var next=CompletableFuture.supplyAsync(ExchangeDeadline.capture(()->ExchangeDeadline.limit(ExchangeDeadline.CONFIGURATION)),
          Thread::startVirtualThread).join();
      assertTrue(first.compareTo(Duration.ofSeconds(29))<=0);
      assertTrue(next.compareTo(first)<0);
      assertEquals(ExchangeDeadline.R2B,ExchangeDeadline.limit(ExchangeDeadline.R2B));
      out.getOutputStream().write("ok".getBytes());
    });
    assertEquals(200,response.getStatus());
    assertEquals("ok",response.getContentAsString());
  }

  @Test void anUncollectedBodyIsCancelledAtTheOriginalDeadline(){
    var sent=new CompletableFuture<String>();
    var pending=ExchangeDeadline.after(Duration.ofMillis(80)).bound(sent);
    assertThrows(CancellationException.class,()->pending.get(3,TimeUnit.SECONDS));
    assertTrue(sent.isCancelled());
  }

  @Test void theSemanticManifestAlsoWaitsForTheGateway(@TempDir Path dir)throws Exception{
    var token=Files.writeString(dir.resolve("token"),"test-token");
    var env=new org.springframework.mock.env.MockEnvironment()
        .withProperty("ouf.ingestion.codelist-semantic-index-url","https://gateway.invalid"+
            CodelistExchange.ROUTES.at("/MANIFEST_I/path").textValue())
        .withProperty("ouf.ingestion.codelist-semantic-token-file",token.toString());
    var client=new CodelistGateway(env);
    var http=mock(HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(client,"http",http);
    var calls=new java.util.ArrayList<Duration>();
    when(http.<byte[]>sendAsync(any(),any())).thenAnswer(invocation->{
      calls.add(invocation.<HttpRequest>getArgument(0).timeout().orElseThrow());
      return CompletableFuture.failedFuture(new HttpTimeoutException("lost"));
    });
    var body=CodelistExchangeTest.fixture("MANIFEST_I").at("/request/body");
    assertThrows(LotRuntime.Transient.class,()->client.post("MANIFEST_I",body));
    assertEquals(java.util.List.of(Duration.ofSeconds(40)),calls);
    try(var scope=ExchangeDeadline.enter(ExchangeDeadline.after(Duration.ofSeconds(3)))){
      assertThrows(LotRuntime.Transient.class,()->client.post("MANIFEST_I",body));
      assertTrue(calls.get(1).compareTo(Duration.ofSeconds(3))<0);
    }
  }
}
