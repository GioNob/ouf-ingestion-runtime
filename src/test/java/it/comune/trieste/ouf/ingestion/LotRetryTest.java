package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LotRetryTest {
  @TempDir Path dir;
  private LotJournal journal(){return new LotJournal(dir,2000000);}
  private Clock clock=LotRecovery.clock(4);
  private long now(){return clock.instant().getEpochSecond();}
  private void resume(JsonNode job){
    clock=Clock.fixed(Instant.ofEpochSecond(job.required("due").asLong()),ZoneOffset.UTC);
  }
  private void delay(JsonNode job,int step,int seconds){
    long wait=job.required("due").asLong()-now();
    // The random part never exceeds the maximum wait of 15 minutes.
    assertTrue(seconds==900?wait>=720 && wait<=900:wait>=seconds && wait<=seconds+seconds/5,"delay "+wait);
    assertEquals(step,job.required("consecutiveFailures").asInt());
  }

  @Test void checkedItemsResetBackoffWithoutResettingTheFeedBudget(){
    var peer=spy(new LotRecovery.Peer());
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var first=new LotRuntime(journal(),peer,LotRecovery.clock(0),true,true);
    first.activate(lot);
    LotRecovery.drain(first,id);
    var runtime=new LotRuntime(journal(),peer,clock,true,true);
    for(int i=0;i<8 && !journal().read(id).at("/jobs/feed").has("pending");i++)assertTrue(runtime.tick(id));
    assertTrue(journal().read(id).at("/jobs/feed").has("pending"));
    for(int i=0;i<3;i++)assertTrue(runtime.tick(id));
    var feed="/jobs/feed";
    assertEquals(3,journal().read(id).at(feed+"/checked").size());
    var initial=journal().read(id).at(feed);
    doThrow(new LotRuntime.Transient(null)).when(peer).conclusions(any(),anyString());
    int failures=0;
    for(int seconds:new int[]{5,15,60,300,900}){
      var restarted=new LotRuntime(journal(),peer,clock,true,true);
      assertTrue(restarted.tick(id));
      var job=journal().read(id).at(feed);
      delay(job,++failures,seconds);
      assertEquals(initial.required("start"),job.required("start"));
      assertEquals(initial.required("attempts").asInt()+failures,job.required("attempts").asInt());
      assertFalse(restarted.tick(id));
      resume(job);
    }
    doCallRealMethod().when(peer).conclusions(any(),anyString());
    peer.conflict=true;
    // A valid but unresolved status is no progress: the wait stays on the ladder.
    var pending=new LotRuntime(journal(),peer,clock,true,true);
    var state=journal().read(id);
    var status=(ObjectNode)peer.conclusions(lot,state.at("/handoffs/3/item/handoffId").asText());
    status.withArray("conclusions").addObject().put("decisionRef","retry").put("disposition","RETRY_AUTHORIZED")
        .set("occurrenceRef",state.at("/jobs/item-3/occurrenceRef"));
    status.withObject("/conclusions/0").set("itemSha256",state.at("/handoffs/3/payload/apiObservation/itemSha256"));
    doReturn(status).when(peer).conclusions(any(),anyString());
    assertTrue(pending.tick(id));
    var waiting=journal().read(id).at(feed);
    delay(waiting,6,900);
    assertFalse(pending.tick(id));
    resume(waiting);
    peer.conflict=false;
    doCallRealMethod().when(peer).conclusions(any(),anyString());
    assertTrue(new LotRuntime(journal(),peer,clock,true,true).tick(id));
    var checked=journal().read(id).at(feed);
    assertEquals(4,checked.required("checked").size());
    assertEquals(0,checked.required("consecutiveFailures").asInt());
    assertEquals(initial.required("attempts").asInt()+7,checked.required("attempts").asInt());
  }

  @Test void quietFeedSlowsDownAndContinuesAfterTheWholeDay(){
    var peer=new LotRecovery.Peer();
    peer.silent=true;
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var first=new LotRuntime(journal(),peer,LotRecovery.clock(0),true,true);
    first.activate(lot);
    LotRecovery.drain(first,id);
    int[] waits={5,15,60,300,900,900};
    for(int i=1;i<=6;i++){
      var runtime=new LotRuntime(journal(),peer,clock,true,true);
      LotRecovery.drain(runtime,id);
      var job=journal().read(id).at("/jobs/feed");
      assertEquals(i,job.required("attempts").asInt());
      assertEquals(i,peer.lookups);
      delay(job,i,waits[i-1]);
      resume(job);
    }
    // A short fixed cadence would spend the 128 attempts in about eleven minutes.
    long start=journal().read(id).at("/jobs/feed/start").asLong();
    for(int i=0;i<160;i++){
      LotRecovery.drain(new LotRuntime(journal(),peer,clock,true,true),id);
      var job=journal().read(id).at("/jobs/feed");
      assertFalse(job.has("stop"));
      resume(job);
    }
    assertTrue(now()-start>RetryPolicy.SECONDS);
    assertEquals("EXHAUSTED",journal().read(id).at("/jobs/feed/alert").asText());
    assertTrue(journal().read(id).at("/jobs/feed/attempts").asInt()<RetryPolicy.ATTEMPTS);
    assertEquals(166,peer.lookups);
  }

  @Test void legacyPauseKeepsItsDueAndItsNextStep(){
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var peer=spy(new LotRecovery.Peer());
    var runtime=new LotRuntime(journal(),peer,clock,true,true);
    runtime.activate(lot);
    journal().update(id,s->s.withObject("/jobs/verify").put("attempts",3).put("start",now()-100).put("due",now()+25));
    var before=journal().read(id);
    assertFalse(runtime.tick(id));
    assertEquals(before,journal().read(id));
    resume(before.at("/jobs/verify"));
    doThrow(new LotRuntime.Transient(null)).when(peer).verify(any());
    assertTrue(new LotRuntime(journal(),peer,clock,true,true).tick(id));
    delay(journal().read(id).at("/jobs/verify"),4,300);
  }

  @Test void csvReplayAndTakeoverDoNotCountAsProgress(){
    var scope=obj().put("tenant","test");
    var key=arr().add("csv-admission").add(scope);
    var binding=arr().add("proof");
    var intent=obj().put("publicationId","same");
    for(int i=1;i<=3;i++){
      var admission=new CsvAdmission(journal(),scope,clock);
      assertTrue(admission.apply(CsvAdmission.Event.FOUND));
      admission.apply(CsvAdmission.Event.READ,binding);
      if(i==3)admission.apply(CsvAdmission.Event.PUBLISHED,intent);
      admission.failed(new LotRuntime.Transient(null),()->null);
      var job=journal().control(key,ObjectNode::deepCopy);
      delay(job,i==3?1:i,i==2?15:5);
      assertEquals(i,job.required("attempts").asInt());
      resume(job);
    }
    var stale=new CsvAdmission(journal(),scope,clock);
    assertTrue(stale.apply(CsvAdmission.Event.FOUND));
    clock=Clock.offset(clock,Duration.ofSeconds(91));
    var current=new CsvAdmission(journal(),scope,clock);
    assertTrue(current.apply(CsvAdmission.Event.FOUND));
    stale.failed(new LotRuntime.Transient(null),()->null);
    current.apply(CsvAdmission.Event.READ,binding);
    current.apply(CsvAdmission.Event.PUBLISHED,intent);
    current.failed(new LotRuntime.Transient(null),()->null);
    delay(journal().control(key,ObjectNode::deepCopy),2,15);
  }

  // The process died between the write and the rename. The sender had no answer and will repeat.
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"true,true","true,false","false,true","false,false"})
  void interruptedInboxWriteResumesByItself(boolean complete,boolean committed)throws Exception{
    String id=h(arr().add("INGESTION_RUNTIME").add("row-model")).substring(7);
    var target=dir.resolve(id+".control");
    var pending=dir.resolve(id+".control.pending");
    if(committed)journal().inbox(s->s.put("first",1));
    byte[] before=committed?java.nio.file.Files.readAllBytes(target):null;
    journal().inbox(s->s.put("second",2));
    byte[] next=java.nio.file.Files.readAllBytes(target);
    java.nio.file.Files.write(pending,complete?next:java.util.Arrays.copyOf(next,next.length/2));
    if(committed)java.nio.file.Files.write(target,before);else java.nio.file.Files.delete(target);
    // A read alone recovers a complete command, and a torn one leaves no trace.
    assertEquals(complete,journal().inbox(s->s.has("second")).booleanValue());
    assertFalse(java.nio.file.Files.exists(pending));
    // The sender repeats the same command: one effect, nothing lost.
    journal().inbox(s->s.put("second",2));
    var saved=journal().inbox(ObjectNode::deepCopy);
    assertEquals(2,saved.path("second").asInt());
    assertEquals(committed,saved.has("first"));
    assertArrayEquals(next,java.nio.file.Files.readAllBytes(target));
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void interruptedWriteOfAnotherControlDoesNotStopTheFirstIndex(boolean complete)throws Exception{
    var key=arr().add("other");
    journal().control(key,s->s.put("conflict",true));
    var file=dir.resolve(h(key).substring(7)+".control");
    var pending=dir.resolve(h(key).substring(7)+".control.pending");
    java.nio.file.Files.move(file,pending);
    if(!complete)java.nio.file.Files.write(pending,new byte[]{'{'});
    // A complete veto counts even if its rename was lost.
    assertEquals(complete,journal().inbox(s->s.path("legacyBlocked").path(h(key).substring(7)).asBoolean()).booleanValue());
  }

  @Test void repeatedSqlConfirmationIsNotProgress(){
    var scope=obj().put("tenant","test");
    var intent=obj().put("publicationId","same");
    int[] waits={5,15,60};
    for(int i=1;i<=3;i++){
      var admission=new CsvAdmission(journal(),scope,clock);
      assertTrue(admission.apply(CsvAdmission.Event.FOUND));
      admission.apply(CsvAdmission.Event.READ,arr().add("proof"));
      admission.apply(CsvAdmission.Event.PUBLISHED,intent);
      admission.apply(CsvAdmission.Event.ACTIVE,obj().put("request","same"));
      admission.apply(CsvAdmission.Event.CONFIRMED);
      admission.failed(new LotRuntime.Transient(null),()->null);
      var job=journal().control(arr().add("csv-admission").add(scope),ObjectNode::deepCopy);
      delay(job,i,waits[i-1]);
      resume(job);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={401,425,507,599,403,422})
  void periodicGrantDoesNotLosePolicyOrBudgetOnRestart(int code)throws Exception{
    var bootstrap=new PeriodicWorkerFixture(dir);
    ObjectNode extended=bootstrap.proof.body().deepCopy();
    extended.putArray("extensions").add(CodelistResolver.PROFILE);
    var peer=new PeriodicWorkerFixture(dir,bootstrap.request,PeriodicPreflight.of(extended),null);
    var key=peer.control("periodic-start");
    peer.grantStatus=code;
    peer.store.control(key,s->s.put("attempts",127).put("start",peer.clock.instant().getEpochSecond()));
    peer.poll(true);
    var saved=peer.store.control(key,ObjectNode::deepCopy);
    assertEquals(1,peer.grants);
    assertEquals(128,saved.path("attempts").asInt());
    boolean closed=code==403 || code==422;
    assertEquals(closed,saved.has("stop"));
    if(!closed)assertTrue(saved.path("due").asLong()>=saved.path("start").asLong()+3600);
    peer.elapsed+=1800;
    peer.poll(true);
    assertEquals(1,peer.grants);
    peer.elapsed+=1810;
    peer.poll(true);
    assertEquals(closed?1:2,peer.grants);
    assertFalse(peer.db().has("starts"));
  }

  @Test void periodicTakeoversChargeAttemptsButOnlyConfirmedFailuresRaiseDelay()throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.crashAfterFiles=true;
    assertThrows(PeriodicWorkerFixture.Crash.class,()->f.poll(true));
    f.elapse("periodic-start");
    f.databaseDown=true;
    f.poll(true);
    var job=f.store.control(f.control("periodic-start"),ObjectNode::deepCopy);
    assertEquals(2,job.required("attempts").asInt());
    assertEquals(1,job.required("consecutiveFailures").asInt());
    assertTrue(job.required("due").asLong()-f.clock.instant().getEpochSecond()<=6);
  }
}
