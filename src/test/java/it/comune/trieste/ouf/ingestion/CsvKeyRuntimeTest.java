package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotBulkRuntimeTest.*;
import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

/** The two real workers against simulated services. What leaves is counted by who receives it. */
class CsvKeyRuntimeTest {
  @TempDir Path dir;

  private static LotBulkSettings transport(boolean bulk){return bulk?settings(20):LotBulkSettings.OFF;}
  private static JsonNode job(JsonNode state){
    return state.path("jobs").valueStream().filter(j->j.has("reason") && !j.has("receipt")).findFirst().orElseThrow();
  }
  private static String lot(CsvDispatchTest csv){return LotJournal.partition(csv.owners.grant.required("lot"));}

  /** The file is the approved one, but its keys do not give the approved rows: not even the original leaves. */
  @ParameterizedTest @CsvSource({"repeated,false","repeated,true","held,false","held,true","missing,false","missing,true","hash,false","hash,true"})
  void aRefusedKeyLetsNothingOut(String kind,boolean bulk)throws Exception{
    var shape=switch(kind){
      case "missing" -> new Shape(30,-1,1);
      case "hash" -> new Shape(-1,30,1);
      default -> Shape.PLAIN;
    };
    var csv=file(dir,60,transport(bulk),shape,i->switch(kind){
      // Two rows with one key, of which only one was approved as repeated. Or no row at all that can enter.
      case "repeated" -> i==30?"!KEY_REPEATED":null;
      case "held" -> "!KEY_REPEATED";
      default -> null;
    });
    var udp=new Services(csv);
    for(int seconds:List.of(0,1,60,300,1200)){
      // A new worker reads the journal again.
      run(csv,()->worker(csv,Clock.fixed(csv.now.plusSeconds(seconds),ZoneOffset.UTC),1),6);
      assertEquals(List.of(),udp.calls);
      assertWaiting(csv.lifecycle.state());
    }
    assertNull(udp.file);
    assertTrue(udp.received.isEmpty());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void anAcceptedKeySendsEachThingOnceAcrossRestarts(boolean bulk)throws Exception{
    int total=200;
    var csv=file(dir,total,transport(bulk),Shape.PLAIN,i->switch(i){
      case 40,90 -> "!KEY_REPEATED";
      case 120,121 -> "!IDENTICAL_COPY";
      case 199 -> "!NOT_A_RECORD";
      default -> null;
    });
    var clock=Clock.fixed(csv.now,ZoneOffset.UTC);
    if(bulk){
      var udp=new Services(csv);
      run(csv,()->worker(csv,clock,1),200);
      assertTrue(finished(csv),()->csv.lifecycle.state().path("jobs").toString());
      for(String call:List.of("original","udp","onboarding","manifest"))assertEquals(1,udp.times(call),call);
      assertEquals(udp.received.size(),udp.times("group"));
      assertEquals((total-5)*(NODES+1),udp.count);
      assertFalse(udp.elements.keySet().stream().anyMatch(Set.of(40L,90L,120L,121L,199L)::contains));
    }else{
      csv.lifecycle=csv.new Lifecycle();
      csv.lifecycle.block=LotBlock.STANDARD.effects();
      csv.lifecycle.rereads=true;
      run(csv,()->worker(csv,clock,1),200);
      assertTrue(finished(csv),()->csv.lifecycle.state().path("jobs").toString());
      assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
    }
    assertEquals(total-5,csv.lifecycle.state().at("/outcome/represented").asInt());
  }

  /** The slow pace belongs to the difference, not to the last failure: another outage is no progress. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anOutageInBetweenDoesNotStartTheBudgetAgain(boolean bulk)throws Exception{
    var csv=file(dir,120,transport(bulk),new Shape(-1,100,1));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    run(csv,()->worker(csv,time,16),2);
    String name=csv.lifecycle.state().path("jobs").properties().stream().filter(e->e.getValue().has("reason")).findFirst().orElseThrow().getKey();
    csv.installation.journal.update(lot(csv),s->s.withObject("/jobs/"+name).put("attempts",RetryPolicy.ATTEMPTS-1));
    long start=csv.lifecycle.state().at("/jobs/"+name+"/start").asLong();
    var reasons=new ArrayList<String>();
    for(int round=0;round<3;round++){
      time.now=time.now.plusSeconds(901);
      udp.unavailable=round==1;
      run(csv,()->worker(csv,time,16),2);
      var job=csv.lifecycle.state().at("/jobs/"+name);
      reasons.add(str(job,"reason"));
      assertEquals("EXHAUSTED",str(job,"alert"));
      assertEquals(RetryPolicy.ATTEMPTS+round,job.path("attempts").asInt());
      assertEquals(start,job.path("start").asLong());
      assertEquals(900,job.path("due").asLong()-time.instant().getEpochSecond());
    }
    assertEquals("CSV_APPROVAL_MISMATCH",reasons.getFirst());
    assertNotEquals("CSV_APPROVAL_MISMATCH",reasons.get(1));
    assertEquals("CSV_APPROVAL_MISMATCH",reasons.getLast());
  }

  /** The process ends on the line of the log. The line was the last thing to do: the next process does not repeat it. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aStopOnTheWarningDoesNotRepeatIt(boolean bulk)throws Exception{
    var csv=file(dir,120,transport(bulk),new Shape(-1,100,1));
    new Services(csv);
    var time=new Time(csv.now);
    run(csv,()->worker(csv,time,16),2);
    String name=csv.lifecycle.state().path("jobs").properties().stream().filter(e->e.getValue().has("reason")).findFirst().orElseThrow().getKey();
    csv.installation.journal.update(lot(csv),s->s.withObject("/jobs/"+name).put("attempts",RetryPolicy.ATTEMPTS-1));
    var told=new AtomicInteger();
    var appender=new AppenderBase<ILoggingEvent>(){
      @Override protected void append(ILoggingEvent event){
        if(event.getKeyValuePairs()!=null && event.getKeyValuePairs().stream().anyMatch(k->"LOT_STILL_WAITING".equals(k.value))
            && told.getAndIncrement()==0)throw new PeriodicPeers.Crash();
      }
    };
    var logger=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(LotRuntime.class);
    appender.start();
    logger.addAppender(appender);
    try{
      time.now=time.now.plusSeconds(901);
      assertThrows(PeriodicPeers.Crash.class,()->run(csv,()->worker(csv,time,16),2));
      for(int round=0;round<2;round++){
        time.now=time.now.plusSeconds(901);
        run(csv,()->worker(csv,time,16),2);
      }
    }finally{
      logger.detachAppender(appender);
      appender.stop();
    }
    assertEquals(1,told.get());
    assertEquals("EXHAUSTED",str(job(csv.lifecycle.state()),"alert"));
    // The person is told by the incident, that is written before the line and has an identifier of its own.
    var notice=csv.installation.journal.control(arr().add("lot-state").add(csv.scope),s->s.deepCopy());
    assertEquals("OPEN",notice.at("/incident/state").asText());
    assertEquals(1,notice.at("/incident/version").asInt());
    assertEquals(1,notice.path("issueDelivery").size());
  }
}
