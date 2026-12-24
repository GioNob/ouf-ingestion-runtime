package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.management.*;
import java.nio.file.Path;
import java.time.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Time and memory of a whole file in groups. Not part of the suite: run it by name, with the heap to prove, for
 * instance JAVA_TOOL_OPTIONS=-Xmx512m and -Dtest=LotBulkLoad. The receiver only checks the hashes and answers.
 */
class LotBulkLoad {
  @TempDir Path dir;

  /** The code and the name are different in every row, the other three columns have 100, 200 and 300 values. */
  @Test void tenThousandRows()throws Exception{wholeFile(10_000,2);}
  @Test void oneHundredThousandRows()throws Exception{wholeFile(100_000,2);}
  /** The most that the measure can keep in memory. */
  @Test void oneHundredThousandRowsWithoutTwoEqualValues()throws Exception{wholeFile(100_000,5);}
  private void wholeFile(int rows,int unique)throws Exception{
    var csv=LotBulkRuntimeTest.file(dir,rows,LotBulkRuntimeTest.settings(1000),LotBulkRuntimeTest.Shape.unique(unique));
    var udp=new LotBulkRuntimeTest.Services(csv);
    udp.keep=false;
    udp.light=true;
    var clock=Clock.offset(Clock.systemUTC(),Duration.between(Instant.now(),csv.now).plusSeconds(1));
    var worker=new MappingWorker(csv.replica(),csv.execution,null,false,clock,16,5000);
    System.gc();
    long base=used();
    var peak=new AtomicLong();
    var stop=new AtomicBoolean();
    var phases=new StringBuilder();
    var watch=Thread.ofPlatform().daemon().start(()->{
      while(!stop.get()){
        peak.accumulateAndGet(used(),Math::max);
        try{Thread.sleep(20);}catch(InterruptedException end){return;}
      }
    });
    for(var pool:ManagementFactory.getMemoryPoolMXBeans())pool.resetPeakUsage();
    long started=System.nanoTime(),before=started;
    String phase="";
    int polls=0;
    long longest=0;
    String during="";
    while(!LotBulkRuntimeTest.finished(csv) && polls++<200){
      long from=System.nanoTime();
      worker.poll();
      long pass=(System.nanoTime()-from)/1_000_000;
      String now=udp.calls.isEmpty()?"activation":udp.calls.getLast();
      if(pass>longest){
        longest=pass;
        during=now;
      }
      if(!now.equals(phase)){
        phases.append(' ').append(now).append('@').append((System.nanoTime()-started)/1_000_000);
        phase=now;
      }
    }
    long millis=(System.nanoTime()-started)/1_000_000;
    stop.set(true);
    watch.join();
    long live=ManagementFactory.getMemoryPoolMXBeans().stream().filter(p->p.getType()==MemoryType.HEAP && p.getCollectionUsage()!=null)
        .mapToLong(p->p.getCollectionUsage().getUsed()).sum();
    System.out.println("XX rows="+rows+" unique="+unique+" elements="+udp.count+" ms="+millis+" receiverMs="+udp.nanos/1_000_000+" polls="+polls
        +" longestPassMs="+longest+"("+during+")"
        +" requests="+udp.calls.size()+" maxHeapMB="+(Runtime.getRuntime().maxMemory()>>20)+" baseMB="+(base>>20)
        +" peakMB="+(peak.get()>>20)+" afterGcMB="+(live>>20)+" outcomeBytes="+udp.outcomeBytes+phases);
    assertTrue(csv.lifecycle.state().has("finished"),()->csv.lifecycle.state().path("jobs").toString());
    assertEquals(rows*4,udp.count);
  }
  private static long used(){return Runtime.getRuntime().totalMemory()-Runtime.getRuntime().freeMemory();}
}
