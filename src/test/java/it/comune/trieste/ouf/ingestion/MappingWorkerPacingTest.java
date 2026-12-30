package it.comune.trieste.ouf.ingestion;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MappingWorkerPacingTest {
  @TempDir Path dir;

  // Reuse the two-row HTTP fixture without changing its single-step dispatch tests.
  private final CsvDispatchTest csv=new CsvDispatchTest();
  private MappingInstallation installation;
  private ExecutionGatewayClient gateway;
  private Clock clock;
  private String id;
  private JsonNode lot;

  private void staged()throws Exception{
    csv.dir=dir;
    csv.setup();
    installation=spy((MappingInstallation)getField(csv,"installation"));
    gateway=(ExecutionGatewayClient)getField(csv,"execution");
    clock=Clock.fixed((Instant)getField(csv,"now"),ZoneOffset.UTC);
    setField(csv,"delivering",true);
    var worker=new MappingWorker(installation,gateway,null,false,clock);
    worker.poll();
    worker.poll();
    id=installation.journal.partitions().getFirst();
    var state=installation.journal.read(id);
    assertEquals("STAGED",state.at("/jobs/read/receipt").asText());
    lot=state.required("lot");
  }

  /** After the receipt of each RAW write. */
  private void written(Runnable after){
    doAnswer(call->{
      var writes=(LotRuntime.Raw)call.callRealMethod();
      return (LotRuntime.Raw)(ordinal,row,contribution,dispatch)->{
        var reply=writes.start(ordinal,row,contribution,dispatch);
        return ()->{
          var receipt=reply.get();
          after.run();
          return receipt;
        };
      };
    }).when(installation).raw(lot);
  }

  @Test void anotherWorkerInheritsOneWriteAndMustRefreshForTheSecond()throws Exception{
    staged();
    var checks=(AtomicInteger)getField(csv,"checks");
    var counts=new ArrayList<Integer>();
    checks.set(100);
    written(()->counts.add(100-checks.get()));

    new MappingWorker(installation,gateway,null,false,clock,1,30000,LotBlock.SINGLE).poll();
    assertEquals(List.of(0),counts);
    new MappingWorker(installation,gateway,null,false,clock,3,30000,LotBlock.SINGLE).poll();
    // The staged read left an unused pair. Each receipt then requires its own pair.
    assertEquals(List.of(0,1),counts);
    assertEquals(98,checks.get());
    var state=installation.journal.read(id);
    assertEquals(2,state.required("handoffs").size());
    assertFalse(state.at("/jobs").has("recheck"));
    assertFalse(state.at("/jobs").has("measure"));
    new MappingWorker(installation,gateway,null,false,clock).poll();
    assertTrue(installation.journal.read(id).at("/jobs").has("measure"));
  }

  @Test void revokeDuringFirstRecheckPreventsSecondWrite()throws Exception{
    staged();
    var worker=new MappingWorker(installation,gateway,null,false,clock,8,30000,LotBlock.SINGLE);
    doAnswer(call->{
      call.callRealMethod();
      assertEquals("prepare",installation.journal.read(id).at("/jobs/recheck/after").asText());
      worker.revoke(lot);
      return null;
    }).when(installation).authorize(lot,LotRuntime.READ);
    worker.poll();
    var state=installation.journal.read(id);
    assertTrue(state.has("revoked"));
    assertEquals(1,state.required("handoffs").size());
    verify(installation,times(1)).raw(lot);
  }

  @Test void elapsedLimitLeavesTheReceiptForTheNextPass()throws Exception{
    staged();
    var elapsed=new AtomicLong();
    written(()->elapsed.set(5_000_000_000L));
    var worker=new MappingWorker(installation,gateway,null,false,clock,16,5000,LotBlock.SINGLE);
    worker.pollWithTimer(elapsed::get);
    var state=installation.journal.read(id);
    assertEquals(1,state.required("handoffs").size());
    assertEquals("prepare",state.at("/jobs/recheck/after").asText());
    new MappingWorker(installation,gateway,null,false,clock).poll();
    assertFalse(installation.journal.read(id).at("/jobs").has("recheck"));
  }

  @Test void retryAfterEndsThePassAndSurvivesRestart()throws Exception{
    staged();
    var journal=spy(installation.journal);
    setField(installation,"journal",journal);
    doThrow(new LotRuntime.Transient(Duration.ofSeconds(180)))
        .when(installation).raw(lot);
    new MappingWorker(installation,gateway,null,false,clock,16,30000,LotBlock.SINGLE).poll();
    var paused=installation.journal.read(id);
    assertEquals(clock.instant().getEpochSecond()+180,paused.at("/jobs/prepare/due").asLong());
    assertEquals(1,paused.at("/jobs/prepare/attempts").asInt());
    verify(journal,times(1)).always(eq(id),any()); // the claim, no empty claim
    verify(journal,times(1)).transition(eq(id),any()); // the pause
    new MappingWorker(installation,gateway,null,false,Clock.offset(clock,Duration.ofSeconds(179)),16,30000,LotBlock.SINGLE).poll();
    assertEquals(paused,installation.journal.read(id));
    verify(installation,times(1)).raw(lot);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(longs={7_000_000L,11_000_000L})
  void readyPartitionIsServedEvenWhenAnIdleOneConsumesThePass(long slow)throws Exception{
    var store=spy(new LotJournal(dir,2000000));
    var worker=twoPartitions(store,16,10);
    var ids=store.partitions();
    store.update(ids.getFirst(),s->s.put("finished",true));
    var elapsed=new AtomicLong();
    doAnswer(call->{
      elapsed.addAndGet(ids.getFirst().equals(call.getArgument(0))?slow:4_000_000L);
      return call.callRealMethod();
    }).when(store).read(anyString());
    worker.pollWithTimer(elapsed::get);
    assertFalse(store.read(ids.getLast()).at("/jobs/verify").has("attempts"));
    worker.pollWithTimer(elapsed::get);
    assertTrue(store.read(ids.getLast()).at("/jobs/verify").has("receipt"));
  }

  /** A published file leaves its partition here for ever: the cost of a pass must not grow with them. */
  @Test void closedPartitionsAreNotReadAgainUntilTheyChange()throws Exception{
    var store=spy(new LotJournal(dir,2000000));
    var worker=twoPartitions(store,16,30000);
    var ids=store.partitions();
    store.update(ids.getFirst(),s->s.put("finished",true));
    store.update(ids.getLast(),s->s.put("revoked",true));
    worker.poll();
    clearInvocations(store);
    for(int i=0;i<5;i++)worker.poll();
    verify(store,never()).read(anyString());
    verify(store,never()).transition(anyString(),any());
    // The next lot of the same partition is served at once.
    store.update(ids.getFirst(),s->{s.remove("finished");return null;});
    worker.poll();
    assertTrue(store.read(ids.getFirst()).at("/jobs/verify").has("receipt"));
  }

  /**
   * A stopped lot with a whole copy is not read again, but a withdrawal must still reach it: also with the periodic
   * route switched off, where no operation of the lot runs.
   */
  @Test void aStoppedCopyIsWithdrawnWithoutReadingItsJournalMeanwhile()throws Exception{
    var store=spy(new LotJournal(dir,2000000));
    var time=new AtomicLong(Instant.now().getEpochSecond());
    var worker=twoPartitions(store,16,30000,new Clock(){
      public ZoneId getZone(){return ZoneOffset.UTC;}
      public Clock withZone(ZoneId zone){return this;}
      public Instant instant(){return Instant.ofEpochSecond(time.get());}
    });
    var ids=store.partitions();
    for(String id:ids)store.update(id,s->{
      s.putObject("copy").put("state","COMPLETE");
      s.withArray("rows").addObject().put("raw","synthetic");
      LotRetry.close((ObjectNode)s.at("/jobs/verify"),LotFailure.Reason.INVALID,time.get());
      if(id.equals(ids.getLast()))s.put("periodic",true);
      return null;
    });
    worker.poll();
    clearInvocations(store,instance);
    for(int i=0;i<5;i++)worker.poll();
    verify(store,never()).read(ids.getFirst());
    verify(instance.authority,never()).closure(any(),any());
    // A replaced replica leaves the periodic lot to the current one.
    doThrow(new LotRuntime.Transient(null)).when(instance).authorize(any(),any());
    when(instance.reservations()).thenReturn(mock(PeriodicReservationRepository.class));
    time.addAndGet(300);
    for(int i=0;i<5;i++)worker.poll();
    verify(instance,times(1)).authorize(any(),eq(LotRuntime.READ));
    clearInvocations(instance);
    when(instance.local(any())).thenReturn(true);
    // Only the owners are asked, one lot for each pass, and again only after the interval.
    time.addAndGet(300);
    for(int i=0;i<5;i++)worker.poll();
    verify(store,never()).read(ids.getFirst());
    verify(instance,times(2)).authorize(any(),eq(LotRuntime.READ));
    for(String id:ids)assertEquals(1,store.read(id).path("rows").size());

    // A veto that nobody has announced: it is recorded while the owners are asked, and the question itself fails.
    doAnswer(call->{
      when(instance.authority.closure(any(),any())).thenReturn(LotFailure.Reason.REVOKED);
      throw new IllegalArgumentException("fixture veto");
    }).when(instance).authorize(any(),any());
    time.addAndGet(300);
    worker.poll();
    worker.poll();
    for(String id:ids){
      assertEquals("WITHDRAWN",store.read(id).at("/copy/state").asText());
      assertTrue(store.read(id).path("rows").isEmpty());
      assertTrue(store.read(id).at("/jobs/verify").has("stop"));
    }
    worker.poll();
    clearInvocations(store,instance.authority);
    time.addAndGet(600);
    worker.poll();
    worker.poll();
    verify(store,never()).read(ids.getFirst());
    verify(instance.authority,never()).closure(any(),any());
  }

  @Test void waitingPartitionIsReadWhenItsTimeComes()throws Exception{
    var store=spy(new LotJournal(dir,2000000));
    var time=new AtomicLong(Instant.now().getEpochSecond());
    var worker=twoPartitions(store,16,30000,new Clock(){
      public ZoneId getZone(){return ZoneOffset.UTC;}
      public Clock withZone(ZoneId zone){return this;}
      public Instant instant(){return Instant.ofEpochSecond(time.get());}
    });
    doThrow(new LotRuntime.Transient(Duration.ofSeconds(180))).when(instance).verify(any());
    worker.poll();
    worker.poll();
    clearInvocations(store,instance);
    time.addAndGet(179);
    worker.poll();
    verify(store,never()).read(anyString());
    time.addAndGet(1);
    worker.poll();
    verify(instance,times(2)).verify(any());
  }

  @Test void unsavedResultStillCountsAgainstThePass()throws Exception{
    var store=spy(new LotJournal(dir,2000000));
    var worker=twoPartitions(store,1,30000);
    var ids=store.partitions();
    var updates=new AtomicInteger();
    doAnswer(call->{
      if(updates.incrementAndGet()==2)throw new LotRuntime.Transient(null);
      return call.callRealMethod();
    }).when(store).transition(anyString(),any());
    worker.poll();
    assertEquals(1,store.read(ids.getFirst()).at("/jobs/verify/attempts").asInt());
    assertFalse(store.read(ids.getLast()).at("/jobs/verify").has("attempts"));
  }

  private MappingInstallation instance;
  private MappingWorker twoPartitions(LotJournal store,int ticks,long millis)throws Exception{
    return twoPartitions(store,ticks,millis,Clock.systemUTC());
  }
  private MappingWorker twoPartitions(LotJournal store,int ticks,long millis,Clock clock)throws Exception{
    instance=mock(MappingInstallation.class);
    instance.bulk=LotBulkSettings.OFF;
    setField(instance,"journal",store);
    setField(instance,"authority",mock(MappingAuthority.class));
    var plan=LotVectors.plan("liste");
    when(instance.verify(any())).thenReturn(plan);
    var worker=new MappingWorker(instance,null,null,false,clock,ticks,millis);
    for(String key:List.of("first","second")){
      var input=(ObjectNode)LotVectors.fixture("esempi/esito").required("lot");
      input.put("partitionKey",key);
      input.set("scope",plan.bundle.required("scope"));
      input.set("revision",plan.bundle.at("/model/revision"));
      input.set("bundleHash",plan.bundle.required("bundleHash"));
      worker.activate(input);
    }
    return worker;
  }

  @Test void oneTickPerPassRotatesBeforeResumingTheFirstPartition()throws Exception{
    var store=new LotJournal(dir,2000000);
    var worker=twoPartitions(store,1,30000);
    var ids=store.partitions();
    worker.poll();
    assertTrue(store.read(ids.getFirst()).at("/jobs/verify").has("receipt"));
    assertFalse(store.read(ids.getLast()).at("/jobs/verify").has("receipt"));
    worker.poll();
    assertTrue(store.read(ids.getLast()).at("/jobs/verify").has("receipt"));
    assertFalse(store.read(ids.getFirst()).at("/jobs/read").has("attempts"));
    verify(instance,times(2)).periodicSources();
  }
}
