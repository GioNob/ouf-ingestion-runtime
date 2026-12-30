package it.comune.trieste.ouf.ingestion;

import java.net.http.HttpHeaders;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ThreadLocalRandom;

/** OUF automatic retry profile v1. Durations include time spent doing I/O. */
final class RetryPolicy {
  static final int ATTEMPTS = 128, SECONDS = 86400;
  static final int MAX_DELAY = 900;
  private static final long[] BACKOFF = {5, 15, 60, 300, MAX_DELAY};
  static final int LONGEST = BACKOFF.length;
  static long probeSeconds(Duration configured) {
    if(configured.toSeconds()<1)throw new IllegalArgumentException("ING_RECOVERY_PROBE_INTERVAL_INVALID");
    return Math.min(MAX_DELAY,configured.toSeconds());
  }

  private RetryPolicy() {}

  // Guard one scheduled pass. Durable work is claimed again only when due or after lease expiry.
  static void scheduled(String code,Runnable pass){
    try{pass.run();}
    catch(RuntimeException unavailable){
      org.slf4j.LoggerFactory.getLogger(RetryPolicy.class).warn("{}",code);
    }
  }

  // A service identity failure does not prove a withdrawal of the mandate.
  static boolean waitForService(int status) {
    return status==401 || status==403 || status==408 || status==425 || status==429 || status>=500 && status<600;
  }

  static long delay(int attempt, long minimum, Duration retryAfter) {
    long base = Math.max(minimum, BACKOFF[Math.clamp(attempt - 1, 0, BACKOFF.length - 1)]);
    long delay = base + ThreadLocalRandom.current().nextLong(base / 5 + 1);
    delay = Math.min(delay, BACKOFF[LONGEST-1]);
    if (retryAfter == null) return delay;
    return Math.max(delay, seconds(retryAfter));
  }

  static long afterProgress(Duration retryAfter) {
    return retryAfter == null ? 0 : seconds(retryAfter);
  }

  static long seconds(Duration wait) {
    if(wait.getSeconds()==Long.MAX_VALUE)return Long.MAX_VALUE;
    return wait.getSeconds()+(wait.getNano()==0?0:1);
  }

  static Duration retryAfter(java.util.List<String> values,Instant now){
    if(values==null || values.size()!=1)return null;
    if(values.getFirst()==null)return null;
    String header=values.getFirst().strip();
    try{
      Duration wait=header.matches("[0-9]+")?Duration.ofSeconds(Long.parseLong(header)):
          Duration.between(now,ZonedDateTime.parse(header,DateTimeFormatter.RFC_1123_DATE_TIME
              .withResolverStyle(java.time.format.ResolverStyle.STRICT)).toInstant());
      // An unusable date (beyond year 9999) must never overflow the durable timestamp.
      return wait.isPositive() && wait.getSeconds()<253402300799L-now.getEpochSecond()?wait:null;
    }catch(NumberFormatException | java.time.DateTimeException invalid){return null;}
  }

  // The caller uses this same sample for its lane and its durable retry.
  static Duration serverWait(HttpHeaders headers, Instant now, long fallbackNanos, long capNanos) {
    Long nanos = null;
    Duration requested=retryAfter(headers.allValues("Retry-After"),now);
    if(requested!=null)nanos=requested.compareTo(Duration.ofNanos(capNanos))>=0?capNanos:requested.toNanos();
    if (nanos == null) nanos = resetNanos(headers, "X-RateLimit-", now, capNanos);
    if (nanos == null) nanos = resetNanos(headers, "RateLimit-", now, capNanos);
    long base = Math.clamp(nanos == null ? fallbackNanos : nanos, 1L, capNanos);
    long jitter = ThreadLocalRandom.current().nextLong(base / 5 + 1);
    return Duration.ofNanos(Math.min(base + jitter, capNanos));
  }

  static Long resetNanos(HttpHeaders headers, String prefix, Instant now, long capNanos) {
    BigDecimal seconds = decimal(headers, prefix + "Reset");
    if (seconds == null) return null;
    if (seconds.compareTo(BigDecimal.valueOf(1_000_000_000L)) >= 0)
      seconds = seconds.subtract(BigDecimal.valueOf(now.getEpochSecond())).subtract(BigDecimal.valueOf(now.getNano(), 9));
    return boundedNanos(seconds, capNanos);
  }

  static BigDecimal decimal(HttpHeaders headers, String name) {
    String value = headers.firstValue(name).orElse("").strip();
    return value.matches("[0-9]+(?:\\.[0-9]+)?") ? new BigDecimal(value) : null;
  }

  private static long boundedNanos(BigDecimal seconds, long capNanos) {
    return seconds.movePointRight(9).max(BigDecimal.ZERO).min(BigDecimal.valueOf(capNanos))
        .setScale(0, RoundingMode.CEILING).longValueExact();
  }
}
