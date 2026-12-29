package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.function.Supplier;

/** Monotonic time shared by nested calls. Never used to extend a credential or a grant. */
record ExchangeDeadline(long end) {
  static final Duration CSV=Duration.ofSeconds(40);
  static final Duration R2B=Duration.ofSeconds(15);
  static final Duration CONFIGURATION=Duration.ofSeconds(65);
  // Match gateway.request-timeout-ms by default. Published source profiles have their own ceiling.
  static final Duration SOURCE=Duration.ofSeconds(30);
  static final Duration NOTICE=Duration.ofSeconds(13);
  private static final ThreadLocal<ExchangeDeadline> CURRENT=new ThreadLocal<>();

  static ExchangeDeadline reservation(long expiry,java.time.Clock clock){
    // Leave time to record the result while the same fence is still live.
    return after(Duration.ofMillis(expiry*1000-clock.instant().toEpochMilli()-1000));
  }

  static ExchangeDeadline after(Duration maximum){
    return new ExchangeDeadline(System.nanoTime()+limit(maximum).toNanos());
  }
  static Duration limit(Duration maximum){
    var parent=CURRENT.get();
    if(parent==null)return maximum;
    long left=parent.left();
    if(left<=0)throw new RuntimePorts.GatewayFailure("ING_EXECUTION_DEADLINE",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    return maximum.toNanos()<=left?maximum:Duration.ofNanos(left);
  }
  long left(){return end-System.nanoTime();}

  static Runnable capture(Runnable action){
    var parent=CURRENT.get();
    return ()->{try(var ignored=enter(parent)){action.run();}};
  }
  static <T> Supplier<T> capture(Supplier<T> action){
    var parent=CURRENT.get();
    return ()->{try(var ignored=enter(parent)){return action.get();}};
  }
  interface Scope extends AutoCloseable { @Override void close(); }
  static Scope enter(ExchangeDeadline deadline){
    var previous=CURRENT.get();
    if(deadline!=null && (previous==null || deadline.end-previous.end<0))CURRENT.set(deadline);
    return ()->{if(previous==null)CURRENT.remove();else CURRENT.set(previous);};
  }

  // HttpRequest.timeout alone does not bound a slow body. Start this clock at dispatch,
  // even when a block collects several outstanding answers in order.
  <T> CompletableFuture<T> bound(CompletableFuture<T> sent){
    if(!sent.isDone()){
      // Time out a dependent stage so the original can still be cancelled, including the body subscription.
      sent.handle((value,error)->null).orTimeout(Math.max(0,left()),TimeUnit.NANOSECONDS)
          .exceptionally(timeout->{sent.cancel(true);return null;});
    }
    return sent;
  }
}
