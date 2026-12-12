package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import java.util.*;
import java.util.concurrent.*;
import java.nio.file.*;
import java.time.*;
import java.io.*;

/** Opt-in microbench. Local volume and simulated peer, no site or PostgreSQL. */
public final class LotLoad {
  private static final int COUNT=3000, USERS=100;
  public static void main(String[] args)throws Exception{
    long seed=Long.parseLong(args[0]);
    Path output=Path.of(args[1]);
    try(var out=Files.newBufferedWriter(output,StandardOpenOption.CREATE_NEW)){
      out.write("enabled,id,queue_us,state_us,page_us,projection_us,ack_us,reopen_us,simulated_ms,error\n");
      for(boolean enabled:List.of(false,true))run(enabled,seed,out);
    }
  }
  private static void run(boolean enabled,long seed,BufferedWriter out)throws Exception{
    var dir=Files.createTempDirectory("ouf-lot-load");
    var store=new LotJournal(dir,65536);
    var plan=plan("decimali");
    var base=obj().put("sigla","M01").put("peso","12.50").put("titolo","luce   blu");
    for(int f=3;f<1000;f++)base.put("f"+f,f+"");
    var page=canonical(base);
    var lot=fixture("esempi/esito").required("lot");
    var timings=new long[COUNT][7];
    var errors=new boolean[COUNT];
    var ids=new String[COUNT];
    for(int i=0;i<COUNT;i++){
      var l=((com.fasterxml.jackson.databind.node.ObjectNode)lot.deepCopy()).put("partitionKey","sample-"+i);
      ids[i]=LotJournal.partition(l);
      store.update(ids[i],s->s.set("lot",l));
    }
    long begin=System.nanoTime();
    try(var pool=Executors.newFixedThreadPool(USERS)){
      var futures=new ArrayList<Future<?>>();
      for(int i=0;i<COUNT;i++){
        int id=i;
        long queued=System.nanoTime();
        futures.add(pool.submit(()->{
          var m=timings[id];
          try{
            int delay=new SplittableRandom(seed+id).nextInt(40,81);
            m[6]=delay;
            long a=System.nanoTime();
            m[0]=(a-queued)/1000;
            check(store.read(ids[id]).has("lot"));
            long b=System.nanoTime();
            Thread.sleep(delay);
            var input=parse(page);
            long c=System.nanoTime();
            var selected=obj();
            for(String key:plan.fields.keySet())selected.set(key,input.required(key));
            if(enabled)check(!new LotCells(plan,Map.of()).read(canonical(selected)).has("block"));
            long d=System.nanoTime();
            Thread.sleep(delay);
            // Common local persistence cost after a simulated durable response.
            store.update(ids[id],s->s.put("receipt","synthetic-"+id));
            long e=System.nanoTime();
            check(new LotJournal(dir,65536).read(ids[id]).has("receipt"));
            m[1]=(b-a)/1000;m[2]=(c-b)/1000;m[3]=(d-c)/1000;m[4]=(e-d)/1000;m[5]=(System.nanoTime()-e)/1000;
          }catch(Exception|AssertionError failure){errors[id]=true;}
        }));
      }
      for(var future:futures)future.get();
    }
    long elapsed=(System.nanoTime()-begin)/1000000;
    int failed=0;
    for(int i=0;i<COUNT;i++){
      if(errors[i])failed++;
      out.write(enabled+","+i);
      for(long value:timings[i])out.write(","+value);
      out.write(","+errors[i]+"\n");
      Files.deleteIfExists(dir.resolve(ids[i]+".lot"));
      Files.deleteIfExists(dir.resolve(ids[i]+".lock"));
    }
    Files.delete(dir);
    out.flush();
    System.out.println("enabled="+enabled+" drain_ms="+elapsed+" errors="+failed);
  }
}
