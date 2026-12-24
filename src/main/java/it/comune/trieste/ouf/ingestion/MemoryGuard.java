package it.comune.trieste.ouf.ingestion;

import java.lang.management.*;
import java.util.ArrayDeque;
import org.slf4j.*;

/**
 * Ends the process when it only collects memory, so that the container starts it again.
 * The JVM does not: while each collection frees a little, no OutOfMemoryError comes and the process stays alive and useless.
 *
 * Both facts must hold for the whole window: almost all the time went into collections, and they left almost nothing
 * free. The whole heap counts: when only the long-lived part is full, every collection still gives room to work.
 * Work in progress is durable and starts again as after any other stop.
 */
final class MemoryGuard {
  // The same code as ExitOnOutOfMemoryError.
  static final int EXIT=3;
  static final long PERIOD_MILLIS=10_000;
  static final int WINDOW=12;
  static final double COLLECTING=.8,FULL=.85;
  record Sample(long nanos,long collectingMillis,double full){}
  private final ArrayDeque<Sample> window=new ArrayDeque<>();

  /** Whether the process has been useless for the whole window. */
  boolean exhausted(Sample now){
    if(now.full<FULL){
      window.clear();
      return false;
    }
    window.add(now);
    if(window.size()<=WINDOW)return false;
    var first=window.poll();
    return (now.collectingMillis-first.collectingMillis)*1e6>=COLLECTING*(now.nanos-first.nanos);
  }

  static Sample sample(){
    long collecting=0;
    for(var collector:ManagementFactory.getGarbageCollectorMXBeans())collecting+=Math.max(0,collector.getCollectionTime());
    long left=0;
    for(var pool:ManagementFactory.getMemoryPoolMXBeans()){
      var usage=pool.getType()==MemoryType.HEAP?pool.getCollectionUsage():null;
      if(usage!=null)left+=usage.getUsed();
    }
    return new Sample(System.nanoTime(),collecting,(double)left/Runtime.getRuntime().maxMemory());
  }

  static void start(long periodMillis){
    var guard=new MemoryGuard();
    var log=LoggerFactory.getLogger(MemoryGuard.class);
    Thread.ofPlatform().daemon().name("memory-guard").start(()->{
      while(true){
        try{Thread.sleep(periodMillis);}
        catch(InterruptedException stopped){return;}
        if(guard.exhausted(sample())){
          log.error("ING_MEMORY_EXHAUSTED the process ends and must be started again");
          // No orderly shutdown: it would need the memory that is missing.
          Runtime.getRuntime().halt(EXIT);
        }
      }
    });
  }
}
