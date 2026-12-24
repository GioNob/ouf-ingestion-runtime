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
  private static final String EVIDENCE="/api/internal/v1/onboarding/mapping-evidence/resolve";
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
    try(var calls=new Calls(LotRuntime.class,LotHandoff.class,CsvLocalKey.class)){
      var worker=worker(csv,csv.installation,16);
      worker.pollWithTimer(()->0L);
      for(int i=0;i<rows && !csv.lifecycle.state().has("finished");i++)worker.pollWithTimer(()->0L);
      assertTrue(csv.lifecycle.state().has("finished"));
      assertEquals(rows,csv.lifecycle.state().path("prefix").asInt());
      System.out.println("blocks="+blocks+" pages= rows="+rows+" staged="+calls.of("stageRow")+" handoffs="+calls.of("reconstruct")
          +" plans="+calls.of("validatePlan"));
      // Once to acquire or to build, once to prove what has just been saved.
      assertTrue(calls.of("stageRow")<=2*rows,"rows converted: "+calls.of("stageRow"));
      assertTrue(calls.of("reconstruct")<=2*rows,"handoffs rebuilt: "+calls.of("reconstruct"));
      assertEquals(1,csv.downloads);
      assertEquals(1,csv.calls.get(EVIDENCE));
      // The publication is resolved again at admission, to verify, to read and before every block of RAW.
      int expected=2;
      for(int left=rows;left>0;left-=PAGE)expected+=1+(Math.min(left,PAGE)+LotBlock.STANDARD.effects()-1)/LotBlock.STANDARD.effects();
      assertEquals(expected,csv.calls.entrySet().stream()
          .filter(e->e.getKey().endsWith("/active")).mapToInt(Map.Entry::getValue).sum());
      // The approved version is compiled once to work and once, on its own, to prove the journal.
      assertEquals(2,calls.of("validatePlan"));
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

  /** The local copy of the CHECK is not in the journal. The running process refuses it as soon as it changes. */
  @Test void checkCopyAlteredBetweenTwoJobsIsStillRefused()throws Exception{
    var csv=file(dir,250);
    var worker=prepared(csv,100);
    int effects=csv.lifecycle.effects.size();
    csv.installation.journal.control(arr().add("csv-asset").add(csv.owners.grant.required("candidateHash")),state->{
      var hashes=state.withArray("/asset/rowHashes");
      hashes.add(hashes.remove(0));
      return null;
    });
    worker.pollWithTimer(()->0L);
    worker.pollWithTimer(()->0L);
    assertTrue(csv.lifecycle.state().path("reconciliationRequired").asBoolean());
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

  /** The pages of the worker, one after the other, without the writes between them. */
  private static List<LotRuntime.Page> pages(CsvDispatchTest csv,MappingPlan plan,CsvFiles files){
    var grant=csv.owners.grant;
    var pages=new ArrayList<LotRuntime.Page>();
    String cursor=null;
    do{
      pages.add(MappingInput.page(grant.required("lot"),plan,plan.execution,grant,cursor,csv.execution,null,files));
      cursor=pages.getLast().next();
    }while(cursor!=null);
    return pages;
  }
  private static MappingPlan admitted(CsvDispatchTest csv){
    worker(csv,csv.installation,1).pollWithTimer(()->0L);
    return csv.installation.verify(csv.owners.grant.required("lot"));
  }

  @ParameterizedTest @ValueSource(ints={2,4,8})
  void fileIsDownloadedAndValidatedOnce(int pages)throws Exception{
    int rows=pages*PAGE;
    var csv=file(dir,rows);
    var plan=admitted(csv);
    try(var calls=new Calls(ManagedIdentity.class);var files=new CsvFiles(50_000_000,()->0L)){
      // A reader that is never kept is the previous behaviour.
      var expected=pages(csv,plan,CsvFiles.none());
      int downloads=csv.downloads,read=calls.of("sourceObjectId");
      assertEquals(pages,downloads);
      assertEquals((pages+1)*rows,read);
      var actual=pages(csv,plan,files);
      System.out.println("pages="+pages+" rows="+rows+" downloads="+downloads+"->"+(csv.downloads-downloads)
          +" read="+read+"->"+(calls.of("sourceObjectId")-read));
      assertEquals(1,csv.downloads-downloads);
      // Once to validate the whole file, once to deliver it.
      assertEquals(2*rows,calls.of("sourceObjectId")-read);
      assertEquals(0,files.size());
      assertEquals(pages,actual.size());
      for(int i=0;i<pages;i++){
        assertEquals(expected.get(i).next(),actual.get(i).next());
        assertEquals(expected.get(i).closed(),actual.get(i).closed());
        assertEquals(without(expected.get(i).position(),"acquiredAt"),without(actual.get(i).position(),"acquiredAt"));
        assertEquals(PAGE,actual.get(i).records().size());
        for(int n=0;n<PAGE;n++)
          assertArrayEquals(expected.get(i).records().get(n).original(),actual.get(i).records().get(n).original());
      }
    }
  }

  @Test void openFileResumesOnlyWhereItStoppedAndBehindTheSameFence()throws Exception{
    var csv=file(dir,3*PAGE);
    var plan=admitted(csv);
    var grant=csv.owners.grant;
    var lot=grant.required("lot");
    try(var files=new CsvFiles(50_000_000,()->0L)){
      var first=MappingInput.page(lot,plan,plan.execution,grant,null,csv.execution,null,files);
      var second=MappingInput.page(lot,plan,plan.execution,grant,first.next(),csv.execution,null,files);
      assertEquals(1,csv.downloads);
      // The second page was read but its commit was lost: the journal still asks for it.
      var again=MappingInput.page(lot,plan,plan.execution,grant,first.next(),csv.execution,null,files);
      assertEquals(2,csv.downloads);
      assertArrayEquals(second.records().getFirst().original(),again.records().getFirst().original());
      // A withdrawal between two pages: nothing is read and the file is closed.
      var refused=new LotCredentials(dir,"sha256:"+"0".repeat(64)).fenced(submit->{throw invalid();});
      assertThrows(IllegalArgumentException.class,
          ()->MappingInput.page(lot,plan,plan.execution,grant,again.next(),csv.execution,refused,files));
      assertEquals(0,files.size());
      assertEquals(2,csv.downloads);
    }
  }

  private static final class Reader implements AdapterSpi.RecordCursor {
    boolean closed;
    @Override public Optional<AdapterSpi.SourceRecord> next(){return Optional.empty();}
    @Override public AdapterSpi.Checkpoint checkpoint(){return new AdapterSpi.Checkpoint(Map.of());}
    @Override public void close(){closed=true;}
  }
  @Test void openFilesStayWithinTheirBudgetAndAreAlwaysClosed(){
    var clock=new java.util.concurrent.atomic.AtomicLong();
    var files=new CsvFiles(100,clock::get);
    var bundle=new ExecutionBundle("b","1","hash","src","INTERNAL_MANAGED_CSV","object://a",Map.of("expectedSize",60));
    var lots=new ArrayList<ObjectNode>();
    for(String key:List.of("a","b","c")){
      var lot=obj().put("partitionKey",key);
      lot.putObject("scope").put("tenant","t").put("sourceId","s").put("typeCode","T");
      lots.add(lot);
    }
    var readers=List.of(new Reader(),new Reader(),new Reader(),new Reader());
    assertFalse(new CsvFiles(59,clock::get).keep(lots.get(0),bundle,readers.get(0),5));
    assertFalse(readers.get(0).closed);
    assertTrue(files.keep(lots.get(0),bundle,readers.get(0),5));
    assertTrue(files.keep(lots.get(1),bundle,readers.get(1),5));
    assertTrue(readers.get(0).closed);
    assertEquals(1,files.size());
    assertTrue(files.take(lots.get(1),bundle,6).isEmpty());
    assertTrue(readers.get(1).closed);
    assertTrue(files.keep(lots.get(2),bundle,readers.get(2),7));
    assertSame(readers.get(2),files.take(lots.get(2),bundle,7).orElseThrow());
    assertTrue(files.keep(lots.get(2),bundle,readers.get(2),8));
    clock.set(CsvFiles.IDLE.toNanos()-1);
    files.expire();
    assertFalse(readers.get(2).closed);
    clock.incrementAndGet();
    files.expire();
    assertTrue(readers.get(2).closed);
    assertTrue(files.keep(lots.get(0),bundle,readers.get(3),1));
    files.close();
    assertTrue(readers.get(3).closed);
    assertEquals(0,files.size());
  }

  @Test void compiledPlanIsReusedAndNeverModified()throws Exception{
    var csv=file(dir,130);
    var plan=admitted(csv);
    var lot=csv.owners.grant.required("lot");
    String before=h(plan.bundle)+h(plan.source)+h(JSON.valueToTree(plan.fields))+h(JSON.valueToTree(plan.maps));
    assertSame(plan,csv.installation.verify(lot));
    var worker=worker(csv,csv.installation,16);
    for(int i=0;i<200 && !csv.lifecycle.state().has("finished");i++)worker.pollWithTimer(()->0L);
    assertTrue(csv.lifecycle.state().has("finished"));
    assertEquals(before,h(plan.bundle)+h(plan.source)+h(JSON.valueToTree(plan.fields))+h(JSON.valueToTree(plan.maps)));
    // Another option of the process is another compilation.
    csv.installation.linksChoice=true;
    assertNotSame(plan,csv.installation.verify(lot));
  }

  // Between the recheck of a block and the next one the owners are not asked again for a few seconds.
  // There only Onboarding, resolving the publication, tells of the withdrawal.
  @ParameterizedTest @ValueSource(booleans={false,true})
  void withdrawalBetweenTwoBlocksStopsBeforeTheNextRaw(boolean afterRecheck)throws Exception{
    var csv=file(dir,250);
    var worker=prepared(csv,100);
    if(afterRecheck)worker.pollWithTimer(()->0L);
    assertEquals(!afterRecheck,csv.lifecycle.state().path("jobs").has("recheck"));
    assertEquals(100,csv.lifecycle.effects.size());
    int decisions=csv.calls.get("/api/internal/v1/onboarding/ingestion-decision");
    csv.withdrawn=true;
    csv.lifecycle.veto="ONBOARDING";
    worker.pollWithTimer(()->0L);
    if(afterRecheck){
      assertEquals(decisions,csv.calls.get("/api/internal/v1/onboarding/ingestion-decision"));
      assertTrue(csv.lifecycle.state().at("/jobs/prepare").has("reason"));
    }
    for(int i=0;i<6;i++)worker.pollWithTimer(()->0L);
    assertEquals(100,csv.lifecycle.effects.size());
    assertEquals(100,csv.lifecycle.state().path("handoffs").size());
  }

  @Test void proofsAreAskedAgainAfterARefusal()throws Exception{
    var csv=file(dir,10);
    var plan=admitted(csv);
    var lot=csv.owners.grant.required("lot");
    assertSame(plan,csv.installation.verify(lot));
    assertEquals(1,csv.calls.get(EVIDENCE));
    csv.withdrawn=true;
    assertThrows(RuntimePorts.GatewayFailure.class,()->csv.installation.verify(lot));
    assertEquals(1,csv.calls.get(EVIDENCE));
    csv.withdrawn=false;
    csv.installation.verify(lot);
    assertEquals(2,csv.calls.get(EVIDENCE));
  }

  @Test void proofsLastUntilTheFirstAttestationExpires(){
    var evidence=obj();
    evidence.putArray("attestations").add(obj().put("expiresAt","2030-01-02T00:00:00Z"))
        .add(obj().put("expiresAt","2030-01-01T00:00:00Z"));
    assertEquals(Instant.parse("2030-01-01T00:00:00Z"),MappingAuthority.until(obj(),evidence));
  }

  // Once against the row and once after the write, because the array has been lent to the lake.
  @Test void originalOfAnObjectIsDigestedTwiceAndTheRowIsLeftUntouched()throws Exception{
    var csv=file(dir,1);
    var plan=admitted(csv);
    var grant=csv.owners.grant;
    var lot=grant.required("lot");
    var page=MappingInput.page(lot,plan,plan.execution,grant,null,csv.execution,null,CsvFiles.none());
    var row=LotRuntime.stageRow(lot,new LotCells(plan,Map.of()).read(page.records().getFirst().original()),0,0,0);
    row.set("position",page.position());
    var raw=canonical(row.required("original"));
    var before=row.deepCopy();
    var digests=new java.util.concurrent.atomic.AtomicInteger();
    Answer<Object> count=call->{
      if("digest".equals(call.getMethod().getName()) && Arrays.equals(raw,(byte[])call.getArgument(0)))digests.incrementAndGet();
      return call.callRealMethod();
    };
    String hash=digest(raw);
    try(var json=mockStatic(LotJson.class,withSettings().stubOnly().defaultAnswer(count))){
      var written=LotSource.metadata(lot,row,row.at("/contributions/0"),(type,object,bytes,key)->
          obj().put("objectRef","lake://"+new UUID(1,1)).put("contentHash",hash)
              .put("state","VERIFIED").put("durable",true).put("typeCode",type));
      assertEquals(hash,written.rawHash());
    }
    assertEquals(2,digests.get());
    assertEquals(before,row);
  }
}
