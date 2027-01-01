package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.Tick.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class CsvDeliveryTest {
  private final ObjectNode state=obj(), jobs=state.putObject("jobs");
  private final JsonNode lot=LotVectors.fixture("esempi/esito").required("lot");
  private final String id=LotJournal.partition(lot);
  private final Set<Integer> seen=new HashSet<>();
  private final List<Integer> sends=new ArrayList<>();
  private final Map<Integer,String> keys=new HashMap<>();
  private final Map<Integer,JsonNode> documents=new HashMap<>();
  private long millis,elapsed=1600;
  private int count,lose=-1;
  private boolean unavailable,waiting;
  private Duration after;
  private LotRuntime runtime;

  // Directly stage the measured lot. Avoid rehashing and fsync of the entire 1,000-row
  // file on every claim, fence and result. CsvDispatchTest covers the disk/HTTP path.
  private void stage(int size){
    count=size;
    state.set("lot",lot);
    state.put("csvGrantHash",h(lot)).put("closed",true).put("vertical",false).put("prefix",0);
    var outcome=state.putObject("outcome").put("status","COMPLETE").put("handoffCount",count);
    outcome.set("lot",lot);
    outcome.put("outcomeHash",h(outcome));
    for(String name:List.of("read","prepare","udp","onboarding"))jobs.putObject(name).put("receipt",name);
    jobs.putObject("measure").set("receipt",outcome.required("outcomeHash"));
    var proof=state.putObject("fileProof").put("unitProfileRef","csv").put("fileHash",h(lot));
    state.putArray("pages").addObject().put("prepared",true).putObject("position").set("fileProof",proof);
    var rows=state.putArray("rows");
    var messages=state.putArray("handoffs");
    for(int i=0;i<size;i++){
      var original=obj().put("n",i);
      var row=rows.addObject().put("page",0).put("rawHash",h(original));
      row.set("original",original);
      row.putArray("items").add(i);
      var occurrence=obj().put("ordinal",i).put("group","all").put("node","root").put("step",0);
      occurrence.putArray("indices");
      var technical=LotHandoff.key(lot,proof.required("unitProfileRef"),occurrence);
      var ref="lake://"+UUID.randomUUID();
      var message=messages.addObject();
      message.putObject("item").put("sourceObjectId",technical);
      var payload=message.putObject("payload").put("rawObjectRef",ref);
      payload.putObject("sourceIdentity").put("typeCode","test").put("sourceObjectId",technical);
      payload.set("lotOccurrence",occurrence);
      jobs.putObject("item-"+i).put("fileHash",str(proof,"fileHash")).put("key","handoff:"+technical.substring(7))
          .putObject("rawReceipt").put("contentHash",h(original)).put("objectRef",ref)
          .put("durable",true).put("typeCode","test").put("state","VERIFIED");
    }
    var journal=mock(LotJournal.class,withSettings().stubOnly());
    when(journal.read(id)).thenReturn(state);
    when(journal.update(eq(id),any())).thenAnswer(call->
        call.<Function<ObjectNode,?>>getArgument(1).apply(state));
    when(journal.transition(eq(id),any())).thenAnswer(call->
        new LotJournal.Change<>(null,null,call.<Function<ObjectNode,?>>getArgument(1).apply(state)));
    when(journal.always(eq(id),any())).thenAnswer(call->
        new LotJournal.Change<>(null,null,call.<Function<ObjectNode,?>>getArgument(1).apply(state)));
    when(journal.control(any(),any())).thenReturn(true); // already admitted
    var clock=mock(Clock.class,withSettings().stubOnly());
    when(clock.instant()).thenAnswer(call->Instant.ofEpochMilli(millis));
    when(clock.millis()).thenAnswer(call->millis);
    var owner=mock(LotRuntime.Owner.class,withSettings().stubOnly());
    when(owner.handoffs(any())).thenCallRealMethod();
    when(owner.available(anyBoolean())).thenCallRealMethod();
    when(owner.send(eq(LotRuntime.HANDOFF),any(),anyString(),anyString(),any())).thenAnswer(call->{
      JsonNode message=call.getArgument(1);
      String key=call.getArgument(2);
      int i=message.at("/payload/lotOccurrence/ordinal").asInt();
      call.<LotRuntime.Dispatch>getArgument(4).start(()->sends.add(i));
      assertEquals(key,keys.computeIfAbsent(i,k->key));
      assertEquals(message,documents.computeIfAbsent(i,k->message.deepCopy()));
      millis+=elapsed;
      if(unavailable)throw new LotRuntime.Transient(Duration.ofSeconds(180));
      boolean duplicate=!seen.add(i);
      if(lose==i){seen.remove(i);lose=-1;}
      if(waiting || seen.size()<count)throw new LotRuntime.Announced(after);
      return obj().put("duplicate",duplicate).put("durable",true).put("receiptRef","ack:"+key);
    });
    // The Gateway publishes this read for API handoffs only: a CSV identifier has no route.
    when(owner.conclusions(any(),anyString())).thenThrow(new LotRuntime.Transient(null));
    runtime=new LotRuntime(journal,owner,clock,true,false);
  }

  private ObjectNode item(int i){return jobs.withObject("/item-"+i);}
  private void finish(){
    for(int n=0;n<4*count+10 && !state.has("finished");n++){
      if(runtime.step(id)==IDLE)millis+=1000;
    }
    assertTrue(state.path("finished").asBoolean(),"sends="+sends.size());
    assertEquals(count,state.path("prefix").asInt());
    assertEquals(count,new HashSet<>(keys.values()).size());
    for(int i=0;i<count;i++)assertEquals("RECEIVED",item(i).path("delivery").asText());
  }

  @Test void thousandRowsBeforeAnyRepeat(){
    stage(1000);
    var sorted=(ObjectNode)parse(canonical(jobs));
    jobs.removeAll().setAll(sorted);
    for(int i=0;i<count;i++){
      assertEquals(CONTINUE,runtime.step(id));
      assertEquals(i,sends.get(i));
    }
    finish();
    System.out.printf("CSV rows=%d sends=%d simulated=%d ms%n",count,sends.size(),millis);
    assertEquals(1999,sends.size());
    assertTrue(millis<=3_200_000);
    for(int i=0;i<count;i++)assertEquals(i==count-1?1:2,item(i).path("attempts").asInt());
  }

  @Test void controlledVocabularyRowsAreRedeliveredWithoutReadingAReceipt(){
    stage(24);
    state.put("journalVersion",2);
    lose=7;
    finish();
    assertTrue(sends.size()>=47);
  }

  @Test void lostAnnouncementIsRepeatedWithTheSameKeyAndDocument(){
    stage(6);
    lose=3;
    finish();
    assertEquals(List.of(0,1,2,3,4,5),sends.subList(0,6));
    assertEquals(2,Collections.frequency(sends,3));
    assertTrue(sends.size()>11);
  }

  @Test void transientBeforeAndAfterAnnouncementKeepsStateAndServerFloor(){
    stage(3);
    unavailable=true;
    assertEquals(YIELD,runtime.step(id));
    assertEquals("PENDING",item(0).path("delivery").asText());
    unavailable=false;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(List.of(0,1,2),sends);
    millis=180_000;
    unavailable=true;
    assertEquals(YIELD,runtime.step(id));
    assertEquals("ANNOUNCED",item(1).path("delivery").asText());
    long floor=item(1).required("notBefore").asLong();
    unavailable=false;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(0,sends.getLast());
    assertEquals(floor,item(1).required("due").asLong());
    assertTrue(floor>millis/1000);
    assertEquals(0,item(1).required("announcements").asInt());
    assertEquals(0,item(1).required("consecutiveFailures").asInt());
    assertEquals(CONTINUE,runtime.step(id)); // receipt recheck
    assertEquals(CONTINUE,runtime.step(id)); // item-2
    assertEquals(CONTINUE,runtime.step(id));
    millis=floor*1000-1;
    assertEquals(IDLE,runtime.step(id));
    millis++;
    finish();
  }

  @Test void legacyAttemptsDeferToNewRowsWithoutLosingTheirBudget(){
    stage(3);
    item(0).put("attempts",7).put("start",0).put("due",1);
    millis=10_000;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(1,sends.getFirst());
    assertEquals("ANNOUNCED",item(0).path("delivery").asText());
    assertEquals(7,item(0).path("attempts").asInt());
    finish();
    assertEquals(8,item(0).path("attempts").asInt());
  }

  @Test void firstReceiptCannotOverrideRetryAfterOn202(){
    stage(2);
    after=Duration.ofSeconds(45);
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(IDLE,runtime.step(id));
    millis=item(0).required("notBefore").asLong()*1000;
    assertTrue(millis>=46000);
    finish();
  }

  @Test void legacyRowsKeepTheirPauseUntilTheFirstReceiptAndAnOldExhaustionRestarts(){
    stage(4);
    for(int i=0;i<count;i++)item(i).put("attempts",3).put("start",0).put("due",100);
    item(3).put("stop","EXHAUSTED").put("attempts",128).put("due",90);
    millis=89_999;
    assertEquals(IDLE,runtime.step(id));
    assertTrue(sends.isEmpty());
    assertEquals(128,item(3).path("attempts").asInt());
    millis++;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(List.of(3),sends);
    assertFalse(item(3).has("stop"));
    // One window only: the spent row goes on with the slow probe and keeps its count.
    assertEquals(129,item(3).path("attempts").asInt());
    assertEquals(0,item(3).path("cumulative").asInt());
    item(3).put("due",5000);
    for(int i=0;i<count;i++)assertEquals("ANNOUNCED",item(i).path("delivery").asText());
    seen.addAll(List.of(0,1,2,3));
    millis=100_000;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(0,item(1).path("announcements").asInt());
    assertEquals(CONTINUE,runtime.step(id));
    item(2).put("due",500).put("announcements",2);
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(500,item(2).path("due").asLong()); // second receipt cannot release it again
    assertEquals(2,item(2).path("announcements").asInt());
  }

  @Test void receiptAddedByAPredecessorWinsOverTheSavedState(){
    stage(3);
    item(0).put("delivery","ANNOUNCED").put("attempts",2).put("start",0).put("receipt","old");
    item(1).put("delivery","ANNOUNCED").put("attempts",1).put("start",0).put("due",900);
    seen.addAll(List.of(0,1,2));
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals("RECEIVED",item(0).path("delivery").asText());
    assertTrue(item(1).path("due").asLong()<900);
  }

  @Test void repeated202BacksOffAndNeverStops(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir){
    var disk=new LotJournal(dir,1_000_000);
    var scope=lot.required("scope");
    var key=arr().add("lot-state").add(scope);
    stage(1);
    waiting=true;
    item(0).put("attempts",125).put("start",0).put("delivery","PENDING");
    for(int delay:List.of(5,15)){
      assertEquals(CONTINUE,runtime.step(id));
      long due=item(0).required("due").asLong();
      assertTrue(due-millis/1000>=delay && due-millis/1000<=delay*1.2);
      assertEquals(0,item(0).required("consecutiveFailures").asInt());
      assertEquals(IDLE,runtime.step(id));
      millis=due*1000;
    }
    runtime.step(id);
    assertEquals(128,item(0).path("attempts").asInt());
    millis=item(0).required("due").asLong()*1000;
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(4,sends.size());
    assertFalse(item(0).has("stop"));
    assertEquals("EXHAUSTED",item(0).path("alert").asText());
    assertEquals(1,item(0).path("since").asLong()); // the first 202
    for(int n=0;n<2;n++){
      var notice=LotNotice.of(state);
      LotNotice.csvIncident(disk,scope,notice,LotNotice.exhausted(state),millis/1000);
      assertEquals("OPEN",disk.control(key,s->s.at("/incident/state").asText()));
      assertEquals(1L,(long)disk.control(key,s->s.at("/incident/version").asLong()));
      millis=item(0).required("due").asLong()*1000;
      runtime.step(id);
    }
    waiting=false;
    millis=item(0).required("due").asLong()*1000;
    finish();
    assertFalse(item(0).has("alert"));
    LotNotice.csvIncident(disk,scope,LotNotice.of(state),LotNotice.exhausted(state),millis/1000);
    assertEquals("RESOLVED",disk.control(key,s->s.at("/incident/state").asText()));
  }

  @Test void lastProbeFitsTheRemainingTimeAndAReceiptStillReleasesTheRow(){
    stage(2);
    millis=86_400_000-520_000;
    item(0).put("delivery","ANNOUNCED").put("attempts",9).put("announcements",9).put("start",0).put("due",1);
    item(1).put("delivery","ANNOUNCED").put("attempts",1).put("announcements",1).put("start",0).put("due",86_400-480);
    assertEquals(CONTINUE,runtime.step(id));
    assertFalse(item(0).has("stop"));
    assertTrue(item(0).path("due").asLong()<86_400);
    seen.add(1);
    millis=(86_400-480)*1000L;
    finish();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(longs={0,45,400})
  void lastProbeRunsBeforeTheDeadlineAndKeepsTheServerFloor(long server){
    stage(1);
    waiting=true;
    if(server>0)after=Duration.ofSeconds(server);
    millis=86_400_000-520_000;
    item(0).put("delivery","ANNOUNCED").put("attempts",9).put("announcements",9).put("start",0).put("due",1);
    assertEquals(CONTINUE,runtime.step(id));
    long due=item(0).path("due").asLong();
    assertTrue(due>=millis/1000+server && due<=86_400-60,"due="+due);
    waiting=false;
    millis=due*1000+1050; // worker cadence
    finish();
  }

  @Test void late202KeepsTheServerWait(){
    stage(1);
    waiting=true;
    after=Duration.ofSeconds(180);
    elapsed=3600_000;
    runtime.step(id);
    assertEquals("ANNOUNCED",item(0).path("delivery").asText());
    assertEquals(3600+180,item(0).path("notBefore").asLong());
    assertTrue(item(0).path("due").asLong()>=3600+180);
  }

  @Test void elapsedDayKeepsProbingAnAnnouncedRow(){
    stage(1);
    waiting=true;
    runtime.step(id);
    millis=86_400_000;
    assertEquals(CONTINUE,runtime.step(id));
    assertFalse(item(0).has("stop"));
    assertEquals(2,sends.size());
    waiting=false;
    millis*=2;
    finish();
  }

  @Test void severalHoursOfWaitingCanStillRecover(){
    stage(1);
    waiting=true;
    while(millis<4*3600_000L){
      assertEquals(CONTINUE,runtime.step(id));
      assertTrue(sends.size()<RetryPolicy.ATTEMPTS);
      long due=item(0).required("due").asLong();
      if(sends.size()>=5)assertTrue(due-millis/1000>=720 && due-millis/1000<=900);
      millis=due*1000;
    }
    waiting=false;
    finish();
    assertEquals(0,item(0).required("start").asLong());
    assertEquals(sends.size(),item(0).required("attempts").asInt());
  }

  @Test void singleRowGetsImmediateReceipt(){
    stage(1);
    finish();
    assertEquals(List.of(0),sends);
    assertEquals(1600,millis);
  }
}
