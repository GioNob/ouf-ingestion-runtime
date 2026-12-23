package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import java.util.function.*;

/**
 * Effects covered by one verification of the owners, the evidence and the Semantic references.
 * OPEN starts effects in order, a few in flight. DRAINING starts nothing more and collects the replies
 * of those already started. DONE returns them. The number, the age of the verification or a failure
 * closes the block. Every start still crosses the local fence for withdrawals and lost claims.
 */
record LotBlock(int effects,int inFlight,Duration age) {
  static final LotBlock STANDARD=new LotBlock(100,8,Duration.ofSeconds(5));
  /** One effect for each verification: an object that failed is retried alone. */
  static final LotBlock SINGLE=new LotBlock(1,1,Duration.ofSeconds(5));
  private enum State { OPEN, DRAINING, DONE }

  LotBlock{
    if(effects<1 || inFlight<1 || age.isNegative() || age.isZero())throw new IllegalArgumentException("ING_LOT_BLOCK_INVALID");
  }

  /** Exactly one of the two. */
  record Result<T>(T value,RuntimeException failure){}

  /**
   * The results of the effects started, in order. The tail missing from the list never left this process.
   * The first effect does not depend on the age: a slow verification still makes progress.
   */
  <T> List<Result<T>> run(int size,LongSupplier millis,IntFunction<Supplier<T>> start,Predicate<RuntimeException> closes){
    var results=new ArrayList<Result<T>>();
    var flying=new ArrayDeque<Supplier<T>>();
    long opened=millis.getAsLong();
    var state=size>0?State.OPEN:State.DONE;
    int next=0;
    while(state!=State.DONE){
      if(state==State.OPEN && (next==size || next>0 && (Thread.currentThread().isInterrupted()
          || millis.getAsLong()-opened>=age.toMillis())))state=State.DRAINING;
      if(state==State.OPEN && flying.size()<inFlight){
        Supplier<T> reply;
        try{reply=start.apply(next);}
        catch(RuntimeException failure){
          state=State.DRAINING;
          // Another route user has taken the last credit: this effect has not failed, it has not started.
          if(next>0 && failure instanceof RuntimePorts.GatewayFailure wait && "ING_GATEWAY_PACING_WAIT".equals(wait.safeCode()))
            continue;
          reply=()->{throw failure;};
        }
        flying.addLast(reply);
        next++;
      }else if(flying.isEmpty())state=State.DONE;
      else{
        Result<T> result;
        try{result=new Result<>(flying.removeFirst().get(),null);}
        catch(RuntimeException failure){result=new Result<>(null,failure);}
        results.add(result);
        if(result.failure!=null && closes.test(result.failure))state=State.DRAINING;
      }
    }
    return results;
  }
}
