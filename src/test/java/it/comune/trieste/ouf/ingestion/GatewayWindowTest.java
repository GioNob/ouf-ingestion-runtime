package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import java.net.http.HttpHeaders;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.Test;

class GatewayWindowTest {
  private long now;
  private final List<Duration> waits=new ArrayList<>();
  private final GatewayPacing pacing=new GatewayPacing(k->null,()->now,d->{
    waits.add(d);
    now+=d.toNanos();
  });

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={60,200})
  void onlyExhaustionDelaysThe48Deliveries(int limit){
    var routes=new GatewayPacing(k->k.endsWith("-per-minute")?Integer.toString(limit):null,
        ()->now,d->{waits.add(d);now+=d.toNanos();});
    var headers=HttpHeaders.of(Map.of("RateLimit-Remaining",List.of("199"),
        "RateLimit-Reset",List.of("60")),(k,v)->true);
    for(int i=0;i<48;i++){
      for(int page=0;page<3;page++){
        routes.references.acquireForRead();
        now+=5_000_000;
        routes.references.observeQuota(headers);
      }
      routes.lake.acquire();
      routes.handoff.acquire();
    }
    assertEquals(limit==60?List.of(Duration.ofMillis(59700),Duration.ofMillis(59700)):List.of(),waits);
    assertEquals(limit==60?120_120_000_000L:720_000_000L,now);
  }

  @Test void fullWindowAndServerFloorAreIndependent(){
    for(int i=0;i<60;i++)pacing.lake.acquire();
    var held=assertThrows(RuntimePorts.GatewayFailure.class,pacing.lake::acquire);
    assertEquals(Duration.ofMinutes(1),held.retryAfter().orElseThrow());
    pacing.handoff.acquire();
    now=59_000_000_000L;
    pacing.lake.acquire();
    assertEquals(List.of(Duration.ofSeconds(1)),waits);
    var delay=pacing.retryDelay(pacing.references,HttpHeaders.of(Map.of("Retry-After",List.of("12")),(k,v)->true));
    pacing.references.acquireForRead();
    assertTrue(delay.toMillis()>=12000 && delay.toMillis()<=14400);
    assertEquals(delay,waits.getLast());
  }

  @Test void advertisedCreditsAreConsumedEvenWithoutAnotherHeader(){
    pacing.lake.observeQuota(HttpHeaders.of(Map.of("RateLimit-Remaining",List.of("2"),
        "RateLimit-Reset",List.of("1")),(k,v)->true));
    pacing.lake.acquire();
    pacing.lake.acquire();
    pacing.lake.acquire();
    assertEquals(List.of(Duration.ofSeconds(1)),waits);
  }

  // Whole seconds make the old window look up to a second longer than it is.
  @Test void aNewWindowReplacesTheCreditsLeftInTheOldOne(){
    pacing.lake.observeQuota(quota(3,60));
    now=59_500_000_000L;
    pacing.lake.observeQuota(quota(199,60));
    for(int i=0;i<10;i++)pacing.lake.acquire();
    assertEquals(List.of(),waits);
  }

  @Test void aLateAnswerCannotRaiseTheCreditsOfTheSameWindow(){
    pacing.lake.observeQuota(quota(1,60));
    now=400_000_000L;
    pacing.lake.observeQuota(quota(5,60));
    pacing.lake.acquire();
    assertThrows(RuntimePorts.GatewayFailure.class,pacing.lake::acquire);
  }

  private static HttpHeaders declared(int limit,int remaining,int reset){
    return HttpHeaders.of(Map.of("X-RateLimit-Limit",List.of(Integer.toString(limit)),
        "X-RateLimit-Remaining",List.of(Integer.toString(remaining)),
        "X-RateLimit-Reset",List.of(Integer.toString(reset))),(k,v)->true);
  }

  @Test void theDeclaredQuotaReplacesTheDefaultOnly(){
    assertEquals(60,pacing.lake.available());
    pacing.lake.acquire();
    pacing.lake.observeQuota(declared(200,199,60));
    assertEquals(199,pacing.lake.available());
    for(int i=0;i<199;i++)pacing.lake.acquire();
    assertEquals(0,pacing.lake.available());
    assertThrows(RuntimePorts.GatewayFailure.class,pacing.lake::acquire);
    now=60_000_000_000L;
    assertEquals(200,pacing.lake.available());
    for(int i=0;i<200;i++)pacing.lake.acquire();
    assertThrows(RuntimePorts.GatewayFailure.class,pacing.lake::acquire);
    assertEquals(List.of(),waits);
    // What the installation has chosen stays a ceiling.
    var chosen=new GatewayPacing(k->k.endsWith("lake-per-minute")?"60":null,()->now,waits::add);
    chosen.lake.observeQuota(declared(200,199,60));
    assertEquals(60,chosen.lake.available());
  }

  @Test void requestsInFlightAcrossTheWindowAreNotCountedTwice(){
    pacing.lake.acquire();
    pacing.lake.observeQuota(declared(200,199,60));
    now=60_000_000_000L;
    for(int i=0;i<8;i++)pacing.lake.acquire();
    // The first answer knows only its own request.
    pacing.lake.observeQuota(declared(200,199,60));
    assertEquals(192,pacing.lake.available());
  }

  @Test void loadingCannotExhaustTheTurnsOfTheAnswersOwedToOthers(){
    for(int i=0;i<60;i++)pacing.references.acquireForRead();
    assertEquals(0,pacing.references.available());
    pacing.checks.acquire();
    assertEquals(List.of(),waits);
    for(int i=0;i<59;i++)pacing.checks.acquire();
    // The caller is waiting: it gets an answer with a term, never a queue of a minute.
    var busy=assertThrows(RuntimePorts.GatewayFailure.class,pacing.checks::acquire);
    assertTrue(busy.retryAfter().isPresent());
    assertEquals(List.of(),waits);
  }

  private static HttpHeaders quota(int remaining,int reset){
    return HttpHeaders.of(Map.of("RateLimit-Remaining",List.of(Integer.toString(remaining)),
        "RateLimit-Reset",List.of(Integer.toString(reset))),(k,v)->true);
  }
}
