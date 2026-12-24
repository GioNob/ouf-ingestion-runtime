package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.stubbing.Answer;

/** The work of a loading follows the rows, not the rows times the jobs. Counted on the real worker, disk and wire. */
class LotOnceTest {
  static final int PAGE=512;
  @TempDir Path dir;

  /** The frozen V1 case with a technical key, extended to as many rows as asked. */
  static CsvDispatchTest file(Path dir,int rows)throws Exception{
    var c=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector("V1").required("revision2"));
    var input=new StringBuilder("id_sede;titolo\n");
    var hashes=arr();
    var groups=arr();
    for(int i=0;i<rows;i++){
      input.append("S").append(i).append(";Modulo ").append(i).append('\n');
      hashes.add(h(obj().put("id_sede","S"+i).put("titolo","Modulo "+i)));
      groups.add("all");
    }
    byte[] bytes=input.toString().getBytes(StandardCharsets.UTF_8);
    String hash=digest(bytes);
    var model=c.withObject("/evidence/model");
    var observed=model.withObject("/source/observed").put("fileHash",hash).put("rowCount",rows);
    for(var column:observed.required("columns"))((ObjectNode)column).put("distinctCount",rows);
    ((ObjectNode)model.at("/evidence/0")).put("detail",hash);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    var runtime=c.withObject("/publication/extractionProfile/runtime").put("contentHash",hash);
    runtime.withObject("/execution").put("expectedSize",bytes.length);
    var asset=c.withObject("/asset").put("fileHash",hash);
    asset.set("rowHashes",hashes);
    asset.set("rowGroups",groups);
    CsvColumnAccessTest.bind(c);
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.localKeyEnabled=true;
    csv.setupCandidate(c,bytes);
    csv.lifecycle=csv.new Lifecycle();
    csv.lifecycle.block=LotBlock.STANDARD.effects();
    org.springframework.test.util.ReflectionTestUtils.setField(csv.execution,"pacing",
        new GatewayPacing(k->k.endsWith("-per-minute")?"1000000":null,()->0L,delay->fail("Unexpected wait "+delay)));
    return csv;
  }
  static MappingWorker worker(CsvDispatchTest csv,MappingInstallation installation,int ticks){
    return new MappingWorker(installation,csv.execution,null,false,Clock.fixed(csv.now,ZoneOffset.UTC),ticks,5000);
  }

  /** Real static calls, counted by name on this thread. */
  static final class Calls implements AutoCloseable {
    private final Map<String,Integer> counts=new TreeMap<>();
    private final List<MockedStatic<?>> open=new ArrayList<>();
    Calls(Class<?>... types){
      Answer<Object> count=call->{
        counts.merge(call.getMethod().getName(),1,Integer::sum);
        return call.callRealMethod();
      };
      for(var type:types)open.add(mockStatic(type,withSettings().stubOnly().defaultAnswer(count)));
    }
    int of(String name){return counts.getOrDefault(name,0);}
    @Override public void close(){open.forEach(MockedStatic::close);}
  }

  private static void run(CsvDispatchTest csv,java.util.function.Supplier<MappingWorker> workers){
    workers.get().pollWithTimer(()->0L);
    for(int i=0;i<2000 && !csv.lifecycle.state().has("finished");i++)workers.get().pollWithTimer(()->0L);
    assertTrue(csv.lifecycle.state().has("finished"),()->csv.lifecycle.state().path("jobs").toString());
    assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
    // Whatever was proven along the way, the whole journal still passes the complete proof.
    worker(csv,csv.replica(),1).verifyJournal(csv.lifecycle.state(),null);
  }

  @ParameterizedTest @ValueSource(ints={2,4,8})
  void journalIsProvedOnceWhileThisProcessWritesIt(int blocks)throws Exception{
    int rows=blocks*LotBlock.STANDARD.effects();
    var csv=file(dir,rows);
    try(var calls=new Calls(LotRuntime.class,LotHandoff.class)){
      var worker=worker(csv,csv.installation,16);
      worker.pollWithTimer(()->0L);
      for(int i=0;i<rows && !csv.lifecycle.state().has("finished");i++)worker.pollWithTimer(()->0L);
      assertTrue(csv.lifecycle.state().has("finished"));
      assertEquals(rows,csv.lifecycle.state().path("prefix").asInt());
      System.out.println("blocks="+blocks+" pages= rows="+rows+" staged="+calls.of("stageRow")+" handoffs="+calls.of("reconstruct"));
      // Once to acquire or to build, once to prove what has just been saved.
      assertTrue(calls.of("stageRow")<=2*rows,"rows converted: "+calls.of("stageRow"));
      assertTrue(calls.of("reconstruct")<=2*rows,"handoffs rebuilt: "+calls.of("reconstruct"));
    }
  }

  /** One transition at a time, up to the first block of handoffs prepared. */
  private static MappingWorker prepared(CsvDispatchTest csv,int handoffs){
    var worker=worker(csv,csv.installation,1);
    worker.pollWithTimer(()->0L);
    for(int i=0;i<200 && csv.lifecycle.state().path("handoffs").size()<handoffs;i++)worker.pollWithTimer(()->0L);
    assertEquals(handoffs,csv.lifecycle.state().path("handoffs").size());
    return worker;
  }

  @ParameterizedTest @ValueSource(strings={"original","handoff","key","prefix","row"})
  void journalAlteredBetweenTwoJobsIsStillRefused(String change)throws Exception{
    var csv=file(dir,250);
    var worker=prepared(csv,100);
    int effects=csv.lifecycle.effects.size();
    // A coherent history written by somebody else: only its content is wrong.
    new LotJournal(dir,33554432).update(LotJournal.partition(csv.lifecycle.state().required("lot")),s->{
      switch(change){
        case "original" -> ((ObjectNode)s.at("/rows/0/original")).put("titolo","Altro");
        case "handoff" -> ((ObjectNode)s.at("/handoffs/7/item")).put("payloadHash",h(obj()));
        case "key" -> ((ObjectNode)s.at("/jobs/item-3")).put("key","handoff:"+"0".repeat(64));
        case "prefix" -> s.put("prefix",1);
        default -> s.withArray("rows").remove(249);
      }
      return null;
    });
    worker.pollWithTimer(()->0L);
    worker.pollWithTimer(()->0L);
    assertTrue(csv.lifecycle.state().path("reconciliationRequired").asBoolean(),change);
    assertEquals(effects,csv.lifecycle.effects.size());
  }

  @Test void journalWrittenByAnotherProcessIsProvedFromTheBeginning()throws Exception{
    var csv=file(dir,250);
    var worker=prepared(csv,100);
    try(var calls=new Calls(LotRuntime.class)){
      worker.pollWithTimer(()->0L);
      assertEquals(0,calls.of("stageRow"));
      new LotJournal(dir,33554432).update(LotJournal.partition(csv.lifecycle.state().required("lot")),s->s.put("note",1));
      worker.pollWithTimer(()->0L);
      assertEquals(250,calls.of("stageRow"));
      worker.pollWithTimer(()->0L);
      assertEquals(250,calls.of("stageRow"));
    }
  }

  @Test void restartAfterEveryTransitionGivesTheSameLot()throws Exception{
    var csv=file(dir,130);
    run(csv,()->worker(csv,csv.replica(),1));
    assertEquals(130,csv.lifecycle.state().path("prefix").asInt());
    assertEquals(2*130+2,csv.lifecycle.effects.size());
  }
}
