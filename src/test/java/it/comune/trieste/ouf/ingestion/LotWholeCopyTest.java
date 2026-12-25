package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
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
    assertFalse(waiting.at("/jobs/read").has("stop"));
    assertFalse(source.steps.contains("check"));
    var end=finish(source);
    assertEquals(4,Collections.frequency(source.steps,"source"));
    assertEquals(1,end.at("/copy/restarts").asInt());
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
}
