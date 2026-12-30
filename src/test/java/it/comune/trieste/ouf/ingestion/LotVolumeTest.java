package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.simple.JdbcClient;

class LotVolumeTest {
  @Test void pageWritesAreBounded(){
    var count=new AtomicInteger();
    var changed=new AtomicInteger(1);
    var statement=Proxy.newProxyInstance(getClass().getClassLoader(),new Class[]{JdbcClient.StatementSpec.class},
        (p,m,args)->{
          if(m.getName().equals("update")){count.incrementAndGet();return changed.get();}
          return p;
        });
    JdbcClient db=sql->(JdbcClient.StatementSpec)statement;
    var repo=new VerticalCursorRepository(db,null,null,JSON,null);
    var lease=new VerticalCursorRepository.Lease(UUID.randomUUID(),"tenant",1,
        new RunExecutionRepository.Claim(UUID.randomUUID(),"partition",Map.of(),1,"worker"));
    for(int page=0;page<100;page++){
      var state=obj();
      var rows=state.putArray("rows");
      var seen=new ArrayList<String>();
      for(int i=0;i<1000;i++){
        rows.addObject().put("quarantine","INVALID_TYPE").put("page",page).put("ordinal",i).put("offset",i).putArray("items");
        seen.add("held-"+(page*1000+i));
      }
      repo.remember(lease,1,seen,true);
      repo.finishPage(lease,state,null,null,page,0,1000,"proof",page+1,1);
    }
    System.out.println("100k seen and position SQL calls="+count);
    assertEquals(200,count.get());
    changed.set(0);
    var lost=assertThrows(IllegalStateException.class,()->repo.finishPage(lease,obj(),null,null,0,0,0,"proof",1,1));
    assertFalse(LotFailure.of(lost).definitive());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void hundredThousandDistinct(boolean whole,@TempDir Path path)throws java.io.IOException{
    var reading=new LotRowsTest();
    reading.path=path;
    var source=reading.source;
    source.whole=whole;
    source.data=List.of(MappingExchange.item(source.sample.at("/records/0"),0));
    for(int page=0;page<100;page++){
      int start=page*1000;
      source.next.add(new AbstractList<>(){
        public int size(){return 1000;}
        public byte[] get(int n){
          return canonical(obj().put("id","held-"+(100000+start+n)).put("revision",7)
              .put("op","UPSERT").put("changedAt","2026-01-01T00:00:00Z").put("properties","bad-value"));
        }
      });
    }
    assertTrue(source.next.getFirst().getFirst().length>=104);
    int limit=32*1024*1024;
    var store=new LotJournal(path,limit);
    var peak=new AtomicLong();
    var memory=ManagementFactory.getMemoryMXBean();
    long began=System.nanoTime(),longest=0;
    try(var sampler=Executors.newSingleThreadScheduledExecutor()){
      var task=sampler.scheduleAtFixedRate(()->peak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed(),Math::max),
          0,10,TimeUnit.MILLISECONDS);
      new LotRuntime(store,source,LotRecovery.clock(0),true,true).activatePeriodic(reading.grant,()->{});
      for(int hour=0;hour<150;hour++){
        var worker=new LotRuntime(store,source,LotRecovery.clock(hour),true,true,LotBlock.STANDARD);
        for(int i=0;i<40;i++){
          long start=System.nanoTime();
          boolean more=worker.tick(reading.key);
          longest=Math.max(longest,System.nanoTime()-start);
          if(!more)break;
        }
        var saved=store.read(reading.key);
        assertFalse(saved.has("full"),"32 MiB journal full after "+saved.path("rows").size());
        if(saved.has("finished"))break;
      }
      var end=new LotJournal(path,limit).read(reading.key);
      assertTrue(end.path("finished").asBoolean());
      assertEquals(100000,end.at("/outcome/heldRows/rows").asInt());
      assertEquals(10000,end.at("/outcome/heldRows/ids").size());
      assertFalse(end.at("/outcome/heldRows/complete").asBoolean());
      assertEquals(LotRuntime.checkpointProof(end),end.at("/jobs/checkpoint/receipt").asText());
      long logBytes=java.nio.file.Files.size(path.resolve(reading.key+".lot.log"));
      System.out.println("100k wholeCopy="+whole+" journal bytes="+logBytes);
      end.withObject("/rowBlocks/1").put("body","AA==");
      assertThrows(IllegalArgumentException.class,()->LotRuntime.checkpointProof(end));
      task.cancel(false);
      System.out.printf("100k heap peak bytes=%d elapsed ms=%d longest tick ms=%d%n",
          peak.get(),(System.nanoTime()-began)/1000000,longest/1000000);
      assertTrue(longest<90_000_000_000L);
    }
  }
}
