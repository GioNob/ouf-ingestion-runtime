package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A process that only collects memory ends by itself. A loaded one, or one with a full cache, goes on. */
class MemoryGuardTest {
  /** Samples ten seconds apart. Each has the share of time collecting and the part of the heap still full. */
  private static int stopsAt(MemoryGuard guard,int from,int samples,double share,double full){
    for(int i=from;i<from+samples;i++)
      if(guard.exhausted(new MemoryGuard.Sample(i*10_000_000_000L,(long)(i*10_000*share),full)))return i-from+1;
    return 0;
  }
  @Test void endsOnlyWhenBothFactsLastForTheWholeWindow(){
    assertEquals(MemoryGuard.WINDOW+1,stopsAt(new MemoryGuard(),0,100,.97,.99));
    assertEquals(0,stopsAt(new MemoryGuard(),0,1000,.97,.6));
    assertEquals(0,stopsAt(new MemoryGuard(),0,1000,.3,.99));
    // One collection that frees memory starts the window again.
    var guard=new MemoryGuard();
    for(int round=0;round<50;round++){
      assertEquals(0,stopsAt(guard,round*20,MemoryGuard.WINDOW,.97,.99));
      assertFalse(guard.exhausted(new MemoryGuard.Sample((round*20+15)*10_000_000_000L,0,.5)));
    }
  }

  static volatile Object[] kept;
  /** Arguments: percentage of the heap to keep alive, seconds of work. The guard looks every 250 ms. */
  public static void main(String[] args)throws Exception{
    MemoryGuard.start(250);
    long max=Runtime.getRuntime().maxMemory(),want=max/100*Long.parseLong(args[0]),got=0;
    var all=new ArrayList<Object[]>();
    while(got<want){
      var row=new Object[40];
      for(int i=0;i<40;i++)row[i]=new byte[80];
      all.add(row);
      got+=176+40*96+5;
    }
    kept=all.toArray(Object[][]::new);
    all=null;
    System.out.println("WORKING");
    long end=System.nanoTime()+Long.parseLong(args[1])*1_000_000_000L;
    while(System.nanoTime()<end){
      var made=new ArrayList<byte[]>();
      for(int i=0;i<2000;i++)made.add(new byte[1000]);
    }
    System.out.println("ALIVE "+kept.length);
    System.exit(0);
  }
  private static String run(Path dir,String collector,int percentage,int seconds,int expected)throws Exception{
    var out=dir.resolve("out");
    var options=dir.resolve("options");
    Files.writeString(options,"-cp \""+System.getProperty("java.class.path").replace("\\","/")+"\"\n");
    var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"-Xmx128m",
        "-XX:+Use"+collector+"GC","-XX:+ExitOnOutOfMemoryError","@"+options,MemoryGuardTest.class.getName(),
        ""+percentage,""+seconds).redirectErrorStream(true).redirectOutput(out.toFile()).start();
    try{
      assertTrue(process.waitFor(90,TimeUnit.SECONDS),"stuck "+Files.readString(out));
      assertEquals(expected,process.exitValue(),Files.readString(out));
      return Files.readString(out);
    }finally{process.destroyForcibly().waitFor();}
  }
  @ParameterizedTest @ValueSource(strings={"Serial","Parallel","G1"})
  void aProcessThatOnlyCollectsEnds(String collector,@TempDir Path dir)throws Exception{
    // Without the guard this process works at a hundredth of its speed for ever, and no OutOfMemoryError comes.
    var out=run(dir,collector,85,60,MemoryGuard.EXIT);
    assertTrue(out.contains("WORKING") && out.contains("ING_MEMORY_EXHAUSTED"),out);
  }
  /** The long-lived part is full and every collection is a whole one, but each of them gives room to work. */
  @ParameterizedTest @ValueSource(strings={"Serial","Parallel","G1"})
  void aLoadedProcessGoesOn(String collector,@TempDir Path dir)throws Exception{
    assertTrue(run(dir,collector,55,15,0).contains("ALIVE"));
  }
}
