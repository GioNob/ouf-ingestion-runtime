package it.comune.trieste.ouf.ingestion;

import java.net.http.HttpHeaders;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.function.LongSupplier;
import java.util.function.Function;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** One limiter per route class in the process. No monitor is held during a wait or exchange. */
@Component
final class GatewayPacing {
  final int batchBytes, batchItems;
  final Duration fallbackTtl;
  final Lane lake, handoff, rowHandoff, references, checks, lotGroups;
  private final long capNanos, otherInterval;
  private final LongSupplier nanos;
  private final Sleeper sleeper;
  interface Sleeper { void sleep(Duration delay) throws InterruptedException; }
  static final HttpHeaders NO_HEADERS = HttpHeaders.of(java.util.Map.of(), (k,v) -> true);

  @Autowired GatewayPacing(Environment env) { this(env::getProperty); }
  GatewayPacing(Function<String,String> properties) {
    this(properties,System::nanoTime,Thread::sleep);
  }
  GatewayPacing(Function<String,String> properties,LongSupplier nanos,Sleeper sleeper) {
    this.nanos=nanos;
    this.sleeper=sleeper;
    batchBytes = positive(properties, "reference-batch-bytes", 262144);
    batchItems = positive(properties, "reference-batch-items", 1000);
    if (batchItems > 1000) throw new IllegalArgumentException("ING_REFERENCE_BATCH_LIMIT_INVALID");
    fallbackTtl = Duration.ofSeconds(positive(properties, "reference-fallback-seconds", 300));
    capNanos = Duration.ofSeconds(positive(properties, "server-wait-max-seconds", 86400)).toNanos();
    otherInterval = interval(positive(properties, "other-retry-per-minute", 60));
    lake = lane(properties, "lake-per-minute");
    handoff = lane(properties, "handoff-per-minute");
    rowHandoff = lane(properties, "handoff-per-minute");
    references = lane(properties, "references-per-minute");
    // An owner waits for this answer inside a request that the loading itself may have caused.
    checks = lane(properties, "references-per-minute");
    // A group carries many elements. The quota declared by the Gateway replaces this default.
    lotGroups = lane(properties, "lot-groups-per-minute", 600);
  }
  private Lane lane(Function<String,String> properties, String name) { return lane(properties, name, 60); }
  private Lane lane(Function<String,String> properties, String name, int developmentDefault) {
    return new Lane(positive(properties, name, developmentDefault), properties.apply("ouf.ingestion.gateway." + name) != null);
  }
  private static int positive(Function<String,String> properties, String name, int developmentDefault) {
    String value = properties.apply("ouf.ingestion.gateway." + name);
    int limit = value == null ? developmentDefault : Integer.parseInt(value);
    if (limit < 1) throw new IllegalArgumentException("ING_GATEWAY_LIMIT_INVALID");
    return limit;
  }

  private static long interval(int perMinute) { return Math.ceilDiv(Duration.ofMinutes(1).toNanos(), perMinute); }

  // A discarded Retry-After must not silently freeze the shared lane for a day.
  void exchangeWait(Lane lane, HttpHeaders headers, LotRuntime.Transient wait) {
    if (lane == null) return;
    if (wait.after == null && headers.firstValue("Retry-After").isPresent())
      headers = HttpHeaders.of(headers.map(), (name,value) -> !name.equalsIgnoreCase("Retry-After"));
    retryDelay(lane, headers);
  }

  Duration retryDelay(Lane lane, HttpHeaders headers) {
    Instant now=Instant.now();
    Duration wait = RetryPolicy.serverWait(headers, now, lane == null ? otherInterval : lane.interval, capNanos);
    if (lane != null) lane.postpone(nanos.getAsLong(), wait.toNanos());
    // The local lane has a cap. The operation must still respect a longer server deadline.
    Duration requested=RetryPolicy.retryAfter(headers.allValues("Retry-After"),now);
    return requested!=null && requested.compareTo(wait)>0?requested:wait;
  }

  // Remaining capacity paces the lane but does not forbid replay after the first receipt.
  // Without a server wait, the local announcement ladder alone determines the next probe.
  Duration announcementWait(HttpHeaders headers) {
    if (headers.firstValue("Retry-After").isPresent()) return retryDelay(null, headers);
    for (String prefix : new String[]{"X-RateLimit-", "RateLimit-"}) {
      if (headers.firstValue(prefix + "Reset").isEmpty()) continue;
      BigDecimal remaining = RetryPolicy.decimal(headers, prefix + "Remaining");
      if (remaining == null || remaining.signum() == 0) return retryDelay(null, headers);
    }
    return null;
  }

  final class Lane {
    private final long interval;
    private static final long MINUTE=60_000_000_000L;
    private static final Duration PATIENCE=Duration.ofSeconds(2);
    private final int limit;
    private final ArrayDeque<Long> starts=new ArrayDeque<>();
    // A configured limit is a ceiling. Without one, the quota declared by the Gateway replaces the default.
    private final boolean configured;
    private long next = nanos.getAsLong(), reset = next, remaining, declared;
    Lane(int perMinute, boolean configured) {
      limit=perMinute;
      this.configured=configured;
      interval = interval(perMinute);
    }

    /**
     * Requests that a block opened now can start: the credits left, or those of the window about to open.
     * Zero when acquire would hand the wait to the durable scheduler.
     */
    synchronized int available() {
      long now=nanos.getAsLong();
      expire(now);
      if(delay(now)>PATIENCE.toNanos())return 0;
      long credits=credits(now);
      return (int)Math.min(Integer.MAX_VALUE,credits>0?credits:configured || declared==0?limit:declared);
    }
    private long delay(long now) {
      long wait=next-now;
      boolean open=reset-now>0;
      // A window ends when the Gateway says. Without its word, a minute after the oldest of our requests.
      if(open && remaining<=0)wait=Math.max(wait,reset-now);
      boolean spent=configured || declared==0?starts.size()>=limit:!open && declared<=startedSince(reset);
      return spent?Math.max(wait,MINUTE-(now-starts.getFirst())):wait;
    }
    private void expire(long now) {
      while(!starts.isEmpty() && now-starts.getFirst()>=MINUTE)starts.removeFirst();
    }
    private long credits(long now) {
      boolean open=reset-now>0;
      if(configured || declared==0){
        long local=limit-starts.size();
        return open?Math.min(local,remaining):local;
      }
      return open?remaining:declared-startedSince(reset);
    }
    private long startedSince(long from) { return starts.stream().filter(start->start-from>=0).count(); }

    void acquireForRead() { acquire(Duration.ofMinutes(1)); }
    void acquire() { acquire(PATIENCE); }
    private void acquire(Duration maxWait) {
      long deadline = nanos.getAsLong() + ExchangeDeadline.limit(maxWait).toNanos();
      while (true) {
        long wait;
        synchronized (this) {
          long now = nanos.getAsLong();
          expire(now);
          wait = delay(now);
          if (wait <= 0) {
            starts.addLast(now);
            if(reset-now>0)remaining--;
            return;
          }
        }
        // Hand longer waits to the durable scheduler, leaving time for claim fencing.
        if (wait > deadline - nanos.getAsLong())
          throw new RuntimePorts.GatewayFailure("ING_GATEWAY_PACING_WAIT", AdapterSpi.ErrorClass.TRANSIENT_SOURCE, Duration.ofNanos(wait));
        try { sleeper.sleep(Duration.ofNanos(wait)); }
        catch (InterruptedException cancelled) {
          Thread.currentThread().interrupt();
          throw new RuntimePorts.GatewayFailure("ING_GATEWAY_PACING_INTERRUPTED", AdapterSpi.ErrorClass.CONFIGURATION);
        }
      }
    }

    synchronized void observeQuota(HttpHeaders headers) {
      long now = nanos.getAsLong();
      for (String prefix : new String[]{"X-RateLimit-", "RateLimit-"}) {
        BigDecimal remaining = RetryPolicy.decimal(headers, prefix + "Remaining");
        Long window = RetryPolicy.resetNanos(headers, prefix, Instant.now(), capNanos);
        if (remaining == null || window == null || window == 0) continue;
        // Fractional credits cannot be counted as requests. Keep the previous conservative spacing.
        if(remaining.stripTrailingZeros().scale()>0){
          postpone(now,BigDecimal.valueOf(window).divide(remaining.max(BigDecimal.ONE),0,RoundingMode.CEILING).longValueExact());
          return;
        }
        long credits=remaining.min(BigDecimal.valueOf(Long.MAX_VALUE)).longValueExact();
        long end=now+window;
        BigDecimal quota=RetryPolicy.decimal(headers, prefix + "Limit");
        if(quota!=null && quota.signum()>0)declared=quota.min(BigDecimal.valueOf(Integer.MAX_VALUE)).longValue();
        // Reset is in whole seconds: an end more than a second later belongs to a new window.
        boolean same=reset-now>0 && end-reset<=1_000_000_000L;
        // The first answer of a window does not count the requests still in flight.
        if(!same && declared>0)credits=Math.min(credits,declared-startedSince(reset));
        this.remaining=same?Math.min(this.remaining,credits):Math.max(0,credits);
        reset=end;
        return;
      }
    }
    private synchronized void postpone(long now, long wait) { if (next - now < wait) next = now + wait; }
  }
}
