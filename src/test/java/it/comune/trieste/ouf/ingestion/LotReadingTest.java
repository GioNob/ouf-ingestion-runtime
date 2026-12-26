package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

/** A periodic reading is decided at its end: neither the order of its pages nor the copy setting changes the result. */
class LotReadingTest {
  @TempDir Path directory;
  private static final long EPOCH=Instant.parse("2026-01-01T00:00:00Z").getEpochSecond(),DAY=86400;
  private static final class Crash extends Error {}
  private LotRowsTest lot;
  private LotJournal journal;
  private LotRuntime worker;
  private long now;

  private void open(boolean whole){
    try{
      lot=new LotRowsTest();
      lot.path=Files.createTempDirectory(directory,"lot");
    }catch(java.io.IOException impossible){throw new AssertionError(impossible);}
    lot.source.whole=whole;
    restart();
  }
  /** Another process: it knows only what is on disk. */
  private void restart(){
    journal=lot.journal();
    worker=new LotRuntime(journal,lot.source,new Clock(){
      @Override public ZoneId getZone(){return ZoneOffset.UTC;}
      @Override public Clock withZone(ZoneId zone){return this;}
      @Override public Instant instant(){return Instant.ofEpochSecond(EPOCH+now);}
    },true,true,LotBlock.STANDARD);
  }
  private void start(){runtime(0).activatePeriodic(lot.grant,()->{});}
  private LotRuntime runtime(long second){
    now=second;
    return worker;
  }
  private ObjectNode saved(){return journal.read(lot.key);}
  /** Moves the clock to each time the lot asks for. Returns the second at which it finished, or the first one from limit. */
  private long follow(long second,long limit){
    while(second<limit){
      for(int i=0;runtime(second).tick(lot.key);i++)assertTrue(i<2000,"unbounded loop");
      var state=saved();
      if(state.has("finished"))return second;
      long wake=Long.MAX_VALUE;
      for(var job:state.path("jobs"))wake=Math.min(wake,LotRetry.wake((ObjectNode)job,EPOCH+second));
      assertTrue(wake<Long.MAX_VALUE,state.path("jobs")::toString);
      second=Math.max(second+1,wake-EPOCH);
    }
    return second;
  }
  private void pages(List<byte[]> pages){
    lot.source.data=List.of(pages.getFirst());
    lot.source.next=new ArrayList<>(pages.stream().skip(1).map(List::of).toList());
  }

  private static byte[] row(String id,int revision,String key,boolean good){
    var properties=LotRowsTest.properties("M0"+key,"E0"+key,"Alfa");
    if(!good)properties.put("nome",123);
    return LotRowsTest.item(id,revision,properties);
  }
  private static byte[] row(String word){
    int revision=Integer.parseInt(word.substring(word.length()-1));
    return word.startsWith("delete")?canonical(obj().put("id","A-3").put("op","DELETE")
        .put("changedAt","2026-01-01T00:00:00Z").put("revision",revision)):row("A-3",revision,"3",word.startsWith("good"));
  }
  private static <T> List<List<T>> orders(List<T> all){
    if(all.isEmpty())return List.of(List.of());
    var result=new ArrayList<List<T>>();
    for(int i=0;i<all.size();i++){
      var rest=new ArrayList<>(all);
      var first=rest.remove(i);
      for(var order:orders(rest)){
        var one=new ArrayList<T>(List.of(first));
        one.addAll(order);
        result.add(one);
      }
    }
    return result;
  }

  /** What leaves for UDP, and whether the object is listed as held. One row for each page, next to a good object. */
  @ParameterizedTest @CsvSource({
      "good5 delete6 wrong7,   TOMBSTONE 6, false",
      "delete6 wrong7,         TOMBSTONE 6, true",
      "delete6 wrong5,         TOMBSTONE 6, false",
      "delete3 wrong4 delete5, TOMBSTONE 5, false",
      "good4 wrong5 delete6,   TOMBSTONE 6, false",
      "wrong5 delete6 wrong7,  TOMBSTONE 6, true",
      "delete6 good7,          UPSERT 7,    false",
      "delete6 good6,          '',          true"})
  void everyOrderOfThePagesHasOneOutcome(String words,String sent,boolean held){
    var rows=new ArrayList<>(Arrays.stream(words.split(" ")).map(LotReadingTest::row).toList());
    for(var order:orders(rows))for(boolean whole:new boolean[]{true,false}){
      open(whole);
      var pages=new ArrayList<>(List.of(row("A-1",3,"1",true)));
      pages.addAll(order);
      pages(pages);
      start();
      follow(0,DAY);
      var end=saved();
      assertTrue(end.has("finished"),end.path("jobs")::toString);
      var left=new TreeSet<String>();
      for(var message:lot.source.committed.values())
        if("A-3".equals(message.at("/payload/sourceIdentity/sourceObjectId").textValue()))
          left.add(message.at("/payload/operation").textValue()+" "+message.at("/payload/sourceIdentity/sourceRevision").textValue());
      assertEquals(sent.isEmpty()?Set.of():Set.of(sent),left);
      assertEquals(held?1:0,end.at("/outcome/heldRows/ids").size());
    }
  }

  /** The rival of a key counts only if it is still there at the end: withdrawn, or changed key. */
  @ParameterizedTest @ValueSource(strings={"withdrawn","changed key","still there"})
  void theRivalOfAKeyIsDecidedAtTheEnd(String fate){
    var gone=canonical(obj().put("id","A-3").put("op","DELETE").put("changedAt","2026-01-01T00:00:00Z").put("revision",6));
    var rows=new ArrayList<>(List.of(row("A-3",5,"3",true),row("B-3",3,"3",true)));
    if("withdrawn".equals(fate))rows.add(gone);
    if("changed key".equals(fate))rows.add(row("A-3",6,"5",true));
    boolean rivals="still there".equals(fate);
    for(var order:orders(rows))for(boolean whole:new boolean[]{true,false}){
      open(whole);
      var pages=new ArrayList<>(List.of(row("A-1",3,"1",true)));
      pages.addAll(order);
      pages(pages);
      start();
      follow(0,DAY);
      var end=saved();
      assertEquals(rivals?0:1,sent("B-3"));
      assertEquals(rivals?0:1,sent("A-3"));
      assertEquals(rivals?2:0,Collections.frequency(lot.causes(end),"DUPLICATE_KEY"));
      assertEquals(rivals?2:0,end.at("/outcome/heldRows/ids").size());
    }
  }
  private long sent(String id){
    return lot.source.committed.values().stream()
        .filter(m->id.equals(m.at("/payload/sourceIdentity/sourceObjectId").textValue())).count();
  }

  private static List<byte[]> oneGoodAndWrong(int wrong){
    var pages=new ArrayList<>(List.of(row("A-1",3,"1",true)));
    for(int i=0;i<wrong;i++)pages.add(row("B-"+i,4,"3",false));
    return pages;
  }
  /** Asking for a page a second time is not another failure of an outage that is over. */
  @ParameterizedTest @ValueSource(booleans={true,false})
  void afterALongFaultAWrongPageIsConfirmedAtOnce(boolean whole){
    open(whole);
    pages(List.of(row("A-1",3,"1",false),row("A-2",3,"2",false)));
    start();
    long back=follow(0,26*3600);
    assertTrue(LotNotice.exhausted(saved()));
    pages(oneGoodAndWrong(8));
    int before=lot.source.reads;
    // One slow probe can still be due when the source recovers.
    long pages=0,second=back;
    while(second<back+DAY && !saved().at("/jobs/prepare").isObject()){
      if(pages==0 && !saved().path("pages").isEmpty())pages=second;
      second=followOnce(second);
    }
    assertTrue(second-pages<=8*12,"seconds: "+(second-pages));
    assertEquals(1+2*8,lot.source.reads-before);
    follow(second,second+DAY);
    assertEquals(new LotRows.Count(LotRows.count(saved()).read(),1,0,8,0,LotRows.count(saved()).interrupted()),
        LotRows.count(saved()));
  }
  private long followOnce(long second){
    if(runtime(second).tick(lot.key))return second;
    return Math.max(second+1,LotRetry.wake((ObjectNode)saved().at("/jobs/read"),EPOCH+second)-EPOCH);
  }
  /** The incident belongs to the reading. It neither closes at the first page nor slows a passing fault of the next one. */
  @ParameterizedTest @ValueSource(booleans={true,false})
  void theIncidentStaysOpenWithoutSlowingTheNextPages(boolean whole){
    open(whole);
    pages(List.of(row("A-1",3,"1",false),row("A-2",3,"2",false)));
    start();
    long second=follow(0,26*3600);
    pages(oneGoodAndWrong(1));
    while(saved().path("pages").isEmpty())second=followOnce(second);
    assertTrue(LotNotice.exhausted(saved()));
    assertTrue(LotNotice.of(saved()).has("incidentKey"));
    lot.source.unavailablePage=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",503,null,null);
    while(runtime(second).tick(lot.key)){}
    long wait=LotRetry.wake((ObjectNode)saved().at("/jobs/read"),EPOCH+second)-EPOCH-second;
    assertTrue(wait<=12,"seconds: "+wait);
    lot.source.unavailablePage=null;
    follow(second,second+DAY);
    assertTrue(saved().has("finished"));
    assertFalse(LotNotice.exhausted(saved()));
  }
  /** A source that answers something wrong and different each time never gets a request every few seconds. */
  @Test void anAnswerThatAlwaysChangesKeepsThePaceOfAFault(){
    open(false);
    start();
    long second=0;
    for(int i=0;second<DAY+7200;i++){
      pages(List.of(row("A-1",3+i,"1",false)));
      second=followOnce(second);
      assertTrue(i<2000);
    }
    assertTrue(lot.source.reads<300,"requests: "+lot.source.reads);
    assertTrue(LotNotice.exhausted(saved()));
  }

  private boolean onDisk(byte[] item)throws Exception{
    String text=Base64.getEncoder().encodeToString(item);
    try(var files=Files.list(lot.path)){
      for(var file:files.toList())
        if(new String(Files.readAllBytes(file),StandardCharsets.ISO_8859_1).contains(text))return true;
    }
    return false;
  }
  private byte[] halfRead()throws Exception{
    var first=row("A-1",3,"1",true);
    pages(List.of(first,row("A-2",3,"2",true),row("A-4",3,"4",true)));
    start();
    for(int i=0;i<20 && saved().path("pages").size()<2;i++)runtime(0).tick(lot.key);
    assertEquals(2,saved().path("pages").size());
    assertTrue(onDisk(first));
    return first;
  }
  @ParameterizedTest @CsvSource({"command,true","command,false","at work,true","at work,false","at rest,true","at rest,false",
      "interrupted,true","interrupted,false"})
  void aWithdrawalRemovesEveryRowRead(String way,boolean whole)throws Exception{
    open(whole);
    var first=halfRead();
    int reads=lot.source.reads;
    long read=LotRows.count(saved()).read();
    if("command".equals(way))runtime(0).revoke(lot.lot);
    else if("interrupted".equals(way)){
      var broken=new LotJournal(lot.path,4000000,n->{throw new Crash();});
      var worker=new LotRuntime(broken,lot.source,LotRecovery.clock(0),true,true,LotBlock.STANDARD);
      assertThrows(Crash.class,()->worker.revoke(lot.lot));
      restart();
    }else{
      if("at rest".equals(way)){
        lot.source.unavailablePage=new LotRuntime.Transient(null);
        while(runtime(0).tick(lot.key)){}
        // Nobody withdrew: the rows are needed to go on.
        assertFalse(runtime(0).withdrawal(lot.lot));
        assertTrue(onDisk(first));
      }
      lot.source.forbidden=LotRuntime.READ;
      if("at rest".equals(way))assertTrue(runtime(0).withdrawal(lot.lot));
      else runtime(0).tick(lot.key);
      reads=lot.source.reads;
    }
    var end=saved();
    assertTrue(end.has("revoked"));
    assertFalse(onDisk(first));
    for(String part:List.of("rows","pages","handoffs"))assertTrue(end.path(part).isEmpty(),part);
    assertFalse(end.has("cursor") || end.has("incoming") || end.has("rowBlocks"));
    assertEquals(whole,end.has("copy"));
    assertEquals(new LotRows.Count(read,0,0,0,0,read),LotRows.count(end));
    assertEquals("CLOSED",LotNotice.of(end).path("state").textValue());
    // Nothing starts again.
    lot.source.unavailablePage=null;
    lot.source.forbidden="";
    assertFalse(runtime(2*DAY).tick(lot.key));
    assertEquals(reads,lot.source.reads);
    assertTrue(lot.source.committed.isEmpty() && lot.source.reports.isEmpty());
  }
  @ParameterizedTest @ValueSource(booleans={true,false})
  void aFinishedReadingKeepsItsRowsAndAWaitDoesToo(boolean whole)throws Exception{
    open(whole);
    var first=halfRead();
    lot.source.unavailablePage=RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",403,null,null);
    while(runtime(0).tick(lot.key)){}
    assertTrue(onDisk(first));
    lot.source.unavailablePage=null;
    follow(0,DAY);
    assertTrue(saved().has("finished"));
    lot.source.forbidden=LotRuntime.READ;
    assertFalse(runtime(DAY).withdrawal(lot.lot));
    assertEquals(3,saved().path("rows").size());
  }

  private Instant acquired(){return Instant.parse(str(saved(),"acquiredAt"));}
  private static Instant at(long second){return Instant.ofEpochSecond(EPOCH+second);}
  private void carried(Instant instant){
    var end=saved();
    assertTrue(end.has("finished"));
    for(var page:end.path("pages"))assertEquals(instant.toString(),page.at("/position/acquiredAt").textValue());
    assertFalse(lot.source.committed.isEmpty());
    for(var message:lot.source.committed.values())assertEquals(instant.toString(),message.at("/payload/acquiredAt").textValue());
  }
  @ParameterizedTest @ValueSource(booleans={true,false})
  void aReadingThatStartsAgainHasItsOwnInstant(boolean whole)throws Exception{
    open(whole);
    halfRead();
    assertEquals(at(0),acquired());
    lot.source.unavailablePage=new RuntimePorts.SourceFailure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,null,null,null,
        new byte[0],AdapterSpi.ErrorClass.CONFIGURATION,null);
    while(runtime(0).tick(lot.key)){}
    assertTrue(saved().path("pages").isEmpty());
    lot.source.unavailablePage=null;
    follow(26*3600,28*3600);
    carried(at(26*3600));
  }
  /** Before the first page there is no reading to resume, whatever the lot was waiting for. */
  @ParameterizedTest @ValueSource(strings={"verify","source"})
  void theFirstPageAfterAWaitBeginsTheReading(String waiting){
    open(false);
    start();
    Runnable down=()->{throw new LotRuntime.Transient(null);};
    if("verify".equals(waiting))lot.source.duringVerify=down;
    else lot.source.unavailablePage=new LotRuntime.Transient(null);
    while(runtime(0).tick(lot.key)){}
    lot.source.duringVerify=()->{};
    lot.source.unavailablePage=null;
    follow(5*3600,DAY);
    carried(at(5*3600));
  }
  @ParameterizedTest @ValueSource(booleans={true,false})
  void aCrashOnTheFirstRequestAfterAWaitKeepsTheNewInstant(boolean whole){
    open(whole);
    start();
    lot.source.unavailablePage=new LotRuntime.Transient(null);
    while(runtime(0).tick(lot.key)){}
    assertTrue(saved().at("/jobs/read").has("reason"));
    lot.source.unavailablePage=null;
    lot.source.duringVerify=()->{throw new Crash();};
    assertThrows(Crash.class,()->runtime(3600).tick(lot.key));
    assertEquals(at(3600),acquired());
    restart();
    lot.source.duringVerify=()->{};
    follow(5*3600,DAY);
    carried(at(3600));
  }

  @ParameterizedTest @ValueSource(strings={"wait","crash","crash at the first request"})
  void aResumedReadingKeepsItsInstant(String way)throws Exception{
    open(false);
    if("crash at the first request".equals(way)){
      start();
      while(saved().at("/jobs/read").isMissingNode())runtime(0).tick(lot.key);
    }else halfRead();
    if("wait".equals(way))lot.source.unavailablePage=new LotRuntime.Transient(null);
    else lot.source.duringVerify=()->{throw new Crash();};
    if("wait".equals(way))while(runtime(0).tick(lot.key)){}
    else{
      assertThrows(Crash.class,()->runtime(0).tick(lot.key));
      restart();
    }
    lot.source.unavailablePage=null;
    lot.source.duringVerify=()->{};
    follow(5*3600,DAY);
    carried(at(0));
  }
}
