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
  final Lane lake, handoff, rowHandoff, references;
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
    lake = new Lane(positive(properties, "lake-per-minute", 60));
    int handoffsPerMinute = positive(properties, "handoff-per-minute", 60);
    handoff = new Lane(handoffsPerMinute);
    rowHandoff = new Lane(handoffsPerMinute);
    references = new Lane(positive(properties, "references-per-minute", 60));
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
    Duration wait = RetryPolicy.serverWait(headers, Instant.now(), lane == null ? otherInterval : lane.interval, capNanos);
    if (lane != null) lane.postpone(nanos.getAsLong(), wait.toNanos());
    return wait;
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
    private final int limit;
    private final ArrayDeque<Long> starts=new ArrayDeque<>();
    private long next = nanos.getAsLong(), reset = next, remaining;
    Lane(int perMinute) { limit=perMinute; interval = interval(perMinute); }

    void acquireForRead() { acquire(Duration.ofMinutes(1)); }
    void acquire() { acquire(Duration.ofSeconds(2)); }
    private void acquire(Duration maxWait) {
      long deadline = nanos.getAsLong() + maxWait.toNanos();
      while (true) {
        long wait;
        synchronized (this) {
          long now = nanos.getAsLong();
          while(!starts.isEmpty() && now-starts.getFirst()>=MINUTE)starts.removeFirst();
          wait = next - now;
          if(starts.size()>=limit)wait=Math.max(wait,MINUTE-(now-starts.getFirst()));
          if(reset-now>0 && remaining==0)wait=Math.max(wait,reset-now);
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
        // Reset is in whole seconds: an end more than a second later belongs to a new window.
        boolean same=reset-now>0 && end-reset<=1_000_000_000L;
        this.remaining=same?Math.min(this.remaining,credits):credits;
        reset=end;
        return;
      }
    }
    private synchronized void postpone(long now, long wait) { if (next - now < wait) next = now + wait; }
  }
}
