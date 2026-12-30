package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.util.function.IntConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** D-154: the lot of an API is downloaded in full before its first record is prepared. */
class LotWholeCopyTest {
  private final JsonNode lot=LotVectors.fixture("esempi/esito").required("lot");
  private final String partition=LotJournal.partition(lot);
  @TempDir Path directory;

  private static final class Source extends LotRecovery.Peer {
    boolean whole=true;
    long space;
    final List<String> steps=new ArrayList<>();
    IntConsumer onRead=number->{};
    // The real owners also record a negative decision, independently of the failed capability check.
    boolean closureUnavailable;
    @Override public LotFailure.Reason closure(JsonNode lot){
      if(closureUnavailable)throw new LotRuntime.Transient(null);
      return LotRuntime.READ.equals(forbidden)?LotFailure.Reason.REVOKED:null;
    }
    RuntimeException atCheckpoint,atJournal;
    @Override public void verifyJournal(JsonNode state,PeriodicGeneration assigned){
      if(atJournal!=null)throw atJournal;
      super.verifyJournal(state,assigned);
    }
    int checkpointCalls;
    @Override public void checkpoint(JsonNode state,String proof){
      checkpointCalls++;
      if(atCheckpoint!=null)throw atCheckpoint;
      super.checkpoint(state,proof);
    }
    @Override public boolean wholeCopy(){return whole;}
    @Override public long copySpace(){return space;}
    @Override public LotRuntime.Page read(JsonNode lot,MappingPlan plan,String cursor,LotRuntime.Dispatch dispatch){
      steps.add("source");
      onRead.accept((int)steps.stream().filter("source"::equals).count());
      return super.read(lot,plan,cursor,dispatch);
    }
    @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode part,LotRuntime.Dispatch dispatch){
      steps.add("check");
      return super.metadata(lot,ordinal,row,part,dispatch);
    }
    void free(){
      assertTrue(steps.contains("check"),steps::toString);
      assertFalse(steps.subList(steps.indexOf("check"),steps.size()).contains("source"),steps::toString);
    }
  }
  private LotJournal store(){return new LotJournal(directory,2000000);}
  private LotRuntime at(Source source,int hours){
    return new LotRuntime(store(),source,LotRecovery.clock(hours),true,true,LotBlock.STANDARD);
  }
  private ObjectNode finish(Source source){
    for(int hours=4;hours<32;hours+=4)LotRecovery.drain(at(source,hours),partition);
    var end=store().read(partition);
    assertTrue(end.path("finished").asBoolean(),end.path("jobs")::toString);
    return end;
  }
  private static RuntimePorts.SourceFailure failure(int status,RuntimePorts.SourceCode code,AdapterSpi.ErrorClass type){
    return new RuntimePorts.SourceFailure(status,code,null,null,null,new byte[0],type,null);
  }

  @Test void theSourceIsFreeBeforeTheFirstRecordAndTheResultIsTheSame(@TempDir Path other){
    var source=new Source();
    at(source,0).activate(lot);
    LotRecovery.drain(at(source,0),partition);
    source.free();
    var whole=finish(source);
    source.free();
    assertEquals(2,source.reads);
    assertEquals("COMPLETE",whole.at("/copy/state").asText());
    var before=new Source();
    before.whole=false;
    var journal=new LotJournal(other,2000000);
    new LotRuntime(journal,before,LotRecovery.clock(0),true,true,LotBlock.STANDARD).activate(lot);
    for(int hours=0;hours<32;hours+=4)
      LotRecovery.drain(new LotRuntime(journal,before,LotRecovery.clock(hours),true,true,LotBlock.STANDARD),partition);
    var page=journal.read(partition);
    assertFalse(page.has("copy"));
    for(String part:List.of("rows","handoffs","pages","outcome","checkpoint","prefix","after"))
      assertEquals(page.required(part),whole.required(part),part);
  }

  @Test void aStoppedDownloadGoesOnFromTheLastSavedPage(){
    var source=new Source();
    source.onRead=number->{if(number==2)throw new AssertionError("fixture stop");};
    at(source,0).activate(lot);
    assertThrows(AssertionError.class,()->LotRecovery.drain(at(source,0),partition));
    assertEquals(1,store().read(partition).path("pages").size());
    assertFalse(source.steps.contains("check"));
    source.onRead=number->{};
    finish(source);
    assertEquals(3,Collections.frequency(source.steps,"source"));
    source.free();
  }

  @Test void anExpiredCursorStartsTheDownloadAgainByItself(){
    var source=new Source();
    source.onRead=number->{if(number==2)
      throw failure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,AdapterSpi.ErrorClass.CONFIGURATION);};
    at(source,0).activate(lot);
    LotRecovery.drain(at(source,0),partition);
    var waiting=store().read(partition);
    assertTrue(waiting.path("pages").isEmpty() && waiting.path("rows").isEmpty());
    assertEquals(new LotRows.Count(1,0,0,0,0,1),LotRows.count(waiting));
    assertFalse(waiting.at("/jobs/read").has("stop"));
    assertFalse(source.steps.contains("check"));
    var end=finish(source);
    assertEquals(4,Collections.frequency(source.steps,"source"));
    assertEquals(1,end.at("/copy/restarts").asInt());
    assertEquals(new LotRows.Count(3,2,0,0,0,1),LotRows.count(end));
    source.free();
  }

  /** Without a cursor nothing can be lost: the source is starting again, or answers with an old position of its own. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void anExpiredAnswerToTheFirstRequestIsAWait(boolean whole){
    var source=new Source();
    source.whole=whole;
    source.onRead=number->{if(number==1)
      throw failure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,AdapterSpi.ErrorClass.CONFIGURATION);};
    at(source,0).activate(lot);
    LotRecovery.drain(at(source,0),partition);
    assertFalse(store().read(partition).at("/jobs/read").has("stop"));
    finish(source);
  }
  @Test void anotherEpochStillStopsTheLotAtTheFirstRequest(){
    var source=new Source();
    source.onRead=number->{throw new RuntimePorts.SourceFailure(410,RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED,"EPOCH_CHANGED",
        null,"other",new byte[0],AdapterSpi.ErrorClass.CONFIGURATION,null);};
    at(source,0).activate(lot);
    LotRecovery.drain(at(source,0),partition);
    assertTrue(store().read(partition).at("/jobs/read").has("stop"));
  }

  @Test void aWithdrawalDuringTheDownloadStopsItAndDeletesTheCopy(){
    var source=new Source();
    at(source,0).activate(lot);
    source.onRead=number->{if(number==2)at(source,0).revoke(lot);};
    LotRecovery.drain(at(source,0),partition);
    LotRecovery.drain(at(source,8),partition);
    var end=store().read(partition);
    assertEquals(2,Collections.frequency(source.steps,"source"));
    assertFalse(source.steps.contains("check"));
    assertTrue(source.committed.isEmpty() && end.path("rows").isEmpty() && end.path("pages").isEmpty());
  }

  @Test void withoutSpaceTheSourceIsNotAskedAndTheLotWaits(){
    var source=new Source();
    source.space=Long.MAX_VALUE;
    at(source,0).activate(lot);
    LotRecovery.drain(at(source,0),partition);
    assertTrue(source.steps.isEmpty());
    assertFalse(store().read(partition).at("/jobs/read").has("stop"));
    source.space=0;
    finish(source);
    source.free();
  }

  private boolean onDisk(Path dir,String text)throws Exception{
    try(var files=Files.list(dir)){
      for(var file:files.toList())
        if(new String(Files.readAllBytes(file),java.nio.charset.StandardCharsets.ISO_8859_1).contains(text))return true;
    }
    return false;
  }
  private void firstPage(Source source){
    var runtime=at(source,0);
    runtime.activate(lot);
    for(int i=0;i<5 && store().read(partition).path("pages").isEmpty();i++)runtime.tick(partition);
    assertEquals(1,store().read(partition).path("pages").size());
  }
  private String revRaw(Source source){
    return Base64.getEncoder().encodeToString(MappingExchange.item(source.sample.path("records").get(0),0));
  }
  @Test void revAWithdrawalLeavesNothingOnDisk()throws Exception{
    var source=new Source();
    firstPage(source);
    assertTrue(onDisk(directory,revRaw(source)));
    var other=Files.writeString(directory.resolve("other.lot.log"),"untouched");
    at(source,0).revoke(lot);
    assertFalse(onDisk(directory,revRaw(source)));
    assertEquals("untouched",Files.readString(other));
    assertTrue(store().read(partition).path("rows").isEmpty());
  }

  @Test void revAWithdrawalOfTheOwnersDeletesTheCopy()throws Exception{
    var source=new Source();
    firstPage(source);
    source.forbidden=LotRuntime.READ;
    LotRecovery.drain(at(source,0),partition);
    LotRecovery.drain(at(source,48),partition);
    var end=store().read(partition);
    assertEquals(1,source.reads);
    assertTrue(end.at("/jobs/read").has("stop"));
    assertTrue(end.path("rows").isEmpty() && end.path("pages").isEmpty());
    assertFalse(onDisk(directory,revRaw(source)));
  }

  @Test void anUnreadableVetoIsCheckedAgainAfterRestart()throws Exception{
    var source=new Source();
    firstPage(source);
    source.forbidden=LotRuntime.READ;
    source.closureUnavailable=true;
    LotRecovery.drain(at(source,0),partition);
    assertTrue(onDisk(directory,revRaw(source)));
    assertFalse(store().read(partition).at("/jobs/read").has("stop"));
    source.closureUnavailable=false;
    LotRecovery.drain(at(source,48),partition);
    assertFalse(onDisk(directory,revRaw(source)));
    assertEquals(1,source.reads);
  }

  @Test void aFailedCheckWithoutAnOwnerVetoDoesNotEraseRows()throws Exception{
    var source=new Source();
    firstPage(source);
    source.client=false;
    LotRecovery.drain(at(source,0),partition);
    assertTrue(onDisk(directory,revRaw(source)));
    assertEquals(1,store().read(partition).path("rows").size());
  }

  /** Every way in which a lot stops without a withdrawal, and a long wait. */
  private void halt(Source source,String cause){
    switch(cause){
      case "INVALID" -> source.atCheckpoint=new IllegalArgumentException("fixture refusal");
      case "EXPIRED" -> source.atCheckpoint=new MappingDecisions.ConsentExpired();
      case "DISCARDED" -> source.atCheckpoint=new LotRuntime.Transient(java.time.Duration.ofHours(1));
      case "JOURNAL" -> source.atJournal=new IllegalArgumentException("fixture journal");
      case "WAITING" -> source.onRead=number->{if(number==2)throw new LotRuntime.Transient(java.time.Duration.ofHours(6));};
      default -> throw new AssertionError(cause);
    }
    if("JOURNAL".equals(cause)){
      var journal=source.atJournal;
      source.atJournal=null;
      firstPage(source);
      source.atJournal=journal;
    }else at(source,0).activate(lot);
    for(int hours=0;hours<("WAITING".equals(cause)?1:40);hours+=4)LotRecovery.drain(at(source,hours),partition);
    if("DISCARDED".equals(cause))store().update(partition,s->{
      LotRetry.close((ObjectNode)s.at("/jobs/checkpoint"),LotFailure.Reason.DISCARDED,0);
      return null;
    });
    var state=store().read(partition);
    assertFalse(state.has("revoked") || state.has("finished"));
    if("JOURNAL".equals(cause))assertTrue(state.has("reconciliationRequired"));
    else assertEquals(!"WAITING".equals(cause),state.path("jobs").valueStream().anyMatch(job->job.has("stop")));
  }
  /** What the worker does with a lot at rest: no operation is ready, then the owners are asked. */
  private boolean rest(Source source,int hours){
    LotRecovery.drain(at(source,hours),partition);
    return at(source,hours).withdrawal(lot);
  }
  private static int waited(String cause){return "WAITING".equals(cause)?1:44;}

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"INVALID","EXPIRED","DISCARDED","JOURNAL","WAITING"})
  void aWithdrawalReachesALotAlreadyStopped(String cause)throws Exception{
    var source=new Source();
    halt(source,cause);
    var before=store().read(partition);
    int reads=source.reads,posts=source.posts,checkpoints=source.checkpointCalls;
    // Nobody has withdrawn, the service refuses the question, or the answer cannot be read: the lot keeps its rows.
    assertFalse(rest(source,waited(cause)));
    source.client=false;
    assertFalse(rest(source,waited(cause)));
    source.closureUnavailable=true;
    assertThrows(RuntimeException.class,()->rest(source,waited(cause)));
    source.client=true;
    source.closureUnavailable=false;
    assertEquals(before,store().read(partition));
    assertTrue(onDisk(directory,revRaw(source)));

    source.forbidden=LotRuntime.READ;
    assertTrue(rest(source,waited(cause)));
    var end=store().read(partition);
    assertTrue(end.has("revoked"));
    assertEquals("WITHDRAWN",end.at("/copy/state").asText());
    for(String part:List.of("rows","pages","handoffs"))assertTrue(end.path(part).isEmpty(),part);
    assertFalse(onDisk(directory,revRaw(source)));
    // Receipts, reasons and progress stay as they were.
    for(String part:List.of("jobs","prefix","after","lot"))assertEquals(before.path(part),end.path(part),part);

    // Another replica, or the next day: nothing starts again and nothing else is written.
    String head=store().head(partition);
    source.forbidden="";
    assertFalse(rest(source,waited(cause)+48));
    assertEquals(head,store().head(partition));
    assertEquals(List.of(reads,posts,checkpoints),List.of(source.reads,source.posts,source.checkpointCalls));
  }

  @Test void aRestartDuringTheWithdrawalOfAStoppedLotCompletesIt()throws Exception{
    var source=new Source();
    halt(source,"INVALID");
    source.forbidden=LotRuntime.READ;
    var interrupted=new LotJournal(directory,2000000,n->{throw new AssertionError("interrupted rewrite");});
    var runtime=new LotRuntime(interrupted,source,LotRecovery.clock(44),true,true,LotBlock.STANDARD);
    assertThrows(AssertionError.class,()->runtime.withdrawal(lot));
    rest(source,44);
    assertEquals("WITHDRAWN",store().read(partition).at("/copy/state").asText());
    assertFalse(onDisk(directory,revRaw(source)));
  }

  /** The replica that is working finds the withdrawal by itself, and the other does not touch its lot. */
  @Test void aSecondReplicaLeavesTheWithdrawalToTheOneAtWork()throws Exception{
    var source=new Source();
    firstPage(source);
    source.onRead=number->{
      source.forbidden=LotRuntime.READ;
      String head=store().head(partition);
      assertFalse(rest(source,0));
      assertEquals(head,store().head(partition));
    };
    LotRecovery.drain(at(source,0),partition);
    var end=store().read(partition);
    assertEquals("REVOKED",end.at("/jobs/read/reason").asText());
    assertFalse(onDisk(directory,revRaw(source)));
  }

  @Test void withoutTheCopyOrOnceFinishedAStoppedLotDoesNotChange(@TempDir Path other)throws Exception{
    var source=new Source();
    source.whole=false;
    halt(source,"INVALID");
    String head=store().head(partition);
    source.forbidden=LotRuntime.READ;
    assertFalse(rest(source,44));
    assertEquals(head,store().head(partition));

    var done=new Source();
    var journal=new LotJournal(other,2000000);
    new LotRuntime(journal,done,LotRecovery.clock(0),true,true,LotBlock.STANDARD).activate(lot);
    for(int hours=0;hours<32;hours+=4)
      LotRecovery.drain(new LotRuntime(journal,done,LotRecovery.clock(hours),true,true,LotBlock.STANDARD),partition);
    assertTrue(journal.read(partition).path("finished").asBoolean());
    head=journal.head(partition);
    done.forbidden=LotRuntime.READ;
    assertFalse(new LotRuntime(journal,done,LotRecovery.clock(44),true,true,LotBlock.STANDARD).withdrawal(lot));
    assertEquals(head,journal.head(partition));
  }

  @Test void interruptedRewriteResumesFromTheWithdrawnState()throws Exception{
    var source=new Source();
    firstPage(source);
    var interrupted=new LotJournal(directory,2000000,n->{throw new AssertionError("interrupted rewrite");});
    var runtime=new LotRuntime(interrupted,source,LotRecovery.clock(0),true,true,LotBlock.STANDARD);
    assertThrows(AssertionError.class,()->runtime.revoke(lot));
    var recovered=store().read(partition);
    assertEquals("WITHDRAWN",recovered.at("/copy/state").asText());
    assertTrue(recovered.has("revoked"));
    assertFalse(onDisk(directory,revRaw(source)));
    LotRecovery.drain(at(source,48),partition);
    assertEquals(1,source.reads);
  }

  @Test void aServiceDenialWaitsWithoutErasingTheFirstPage()throws Exception{
    var source=new Source();
    firstPage(source);
    source.onRead=n->{throw new LotRuntime.Transient(null,null,403);};
    LotRecovery.drain(at(source,0),partition);
    assertTrue(onDisk(directory,revRaw(source)));
    assertFalse(store().read(partition).at("/jobs/read").has("stop"));
    source.onRead=n->{};
    finish(source);
  }

  @Test void revAnExpiredProofWaitsButARefusalAndAWithdrawalDoNot(@TempDir Path other)throws Exception{
    for(String kind:List.of("refusal","withdrawal","renewed")){
      var dir=Files.createDirectory(other.resolve(kind));
      var journal=new LotJournal(dir,2000000);
      var source=new Source();
      source.atCheckpoint=new LotRuntime.Transient(null);
      new LotRuntime(journal,source,LotRecovery.clock(0),true,true,LotBlock.STANDARD).activate(lot);
      int hours=0;
      for(;hours<120;hours+=4)LotRecovery.drain(new LotRuntime(journal,source,LotRecovery.clock(hours),true,true,LotBlock.STANDARD),partition);
      assertTrue(source.checkpointCalls>1,kind+" "+source.checkpointCalls);
      assertFalse(journal.read(partition).at("/jobs/checkpoint").has("stop"));
      int calls=source.checkpointCalls;
      if("refusal".equals(kind))source.atCheckpoint=new IllegalArgumentException("fixture refusal");
      else source.atCheckpoint=null;
      var next=new LotRuntime(journal,source,LotRecovery.clock(hours+4),true,true,LotBlock.STANDARD);
      if("withdrawal".equals(kind)){
        assertTrue(onDisk(dir,revRaw(source)));
        next.revoke(lot);
        assertFalse(onDisk(dir,revRaw(source)));
        var withdrawn=journal.read(partition);
        assertTrue(withdrawn.path("handoffs").isEmpty());
        assertTrue(withdrawn.at("/jobs/item-0").has("rawReceipt"));
      }
      LotRecovery.drain(next,partition);
      LotRecovery.drain(new LotRuntime(journal,source,LotRecovery.clock(hours+60),true,true,LotBlock.STANDARD),partition);
      var end=journal.read(partition);
      assertEquals("renewed".equals(kind),end.path("finished").asBoolean(),kind);
      assertEquals("refusal".equals(kind),end.at("/jobs/checkpoint").has("stop"),kind);
      assertEquals("withdrawal".equals(kind)?calls:calls+1,source.checkpointCalls,kind);
    }
  }
}
