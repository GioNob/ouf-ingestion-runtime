package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LotRowsTest {
  @TempDir Path path;
  final ObjectNode lot=((ObjectNode)LotVectors.fixture("esempi/esito").required("lot")).put("partitionKey",PeriodicSlot.PARTITION);
  final String key=LotJournal.partition(lot);
  final ObjectNode grant=obj().put("scopeId",str(lot,"ingestionRunId")).put("snapshotGeneration",1);

  class Source extends LotRecovery.Peer {
    List<byte[]> data=new ArrayList<>();
    /** What follows the first page. */
    List<List<byte[]>> next=new ArrayList<>();
    String rowReason;
    boolean whole;
    int declared=-1;
    String result;
    int repeatedReports;
    int hour;
    RuntimeException unavailablePage;
    @Override public JsonNode send(String route,JsonNode document,String key,String fileHash,Dispatch dispatch){
      if(reports.containsKey(route)){
        assertTrue(Arrays.equals(canonical(reports.get(route)),canonical(document)));
        repeatedReports++;
      }
      return super.send(route,document,key,fileHash,dispatch);
    }
    Source(){
      grant.set("lot",lot);
      grant.set("base",new PeriodicSlot.Checkpoint(PeriodicAssent.id(grant,"scopeId"),0,0,null,null,null)
          .base(lot.required("scope")));
      for(int i=0;i<2;i++)data.add(MappingExchange.item(sample.required("records").required(i),i));
    }
    @Override public boolean wholeCopy(){return whole;}
    // The owners record the withdrawal, independently of the failed check.
    @Override public LotFailure.Reason closure(JsonNode l){return READ.equals(forbidden)?LotFailure.Reason.REVOKED:null;}
    @Override public long basePage(JsonNode l){return l.required("sequenceNo").longValue()-1;}
    @Override public void verifyJournal(JsonNode s,PeriodicGeneration g){g.bind(s,grant);}
    @Override public Page read(JsonNode l,MappingPlan p,String after,Dispatch dispatch){
      reads++;
      if(unavailablePage!=null)throw unavailablePage;
      var pos=MappingExchange.position(p,l).put("explicitDeletes",true);
      pos.put("acquiredAt",LotRecovery.clock(hour).instant().toString());
      pos.withObject("/snapshot").put("snapshotId","snapshot-"+l.required("sequenceNo").asInt())
          .put("scopeId",str(grant,"scopeId")).put("generation",grant.required("snapshotGeneration").asInt())
          .put("revisionFromTime",false);
      if(declared>=0)pos.put("declared",declared);
      int number=after==null?0:Integer.parseInt(after);
      boolean last=number==next.size();
      var items=number==0?data:next.get(number-1);
      return new Page(items.stream().map(b->new Input(b,str(p.source,"schemaHash"),true,Map.of())).toList(),
          last?null:Integer.toString(number+1),last,pos);
    }
    @Override public JsonNode outcomes(JsonNode l,String after){
      var page=super.outcomes(l,after);
      for(var entry:page.path("items")){
        var message=committed.get(str(entry,"handoffId"));
        ((ObjectNode)entry).set("sourceRevision",message.at("/payload/sourceIdentity/sourceRevision"));
        if("TOMBSTONE".equals(message.at("/payload/operation").textValue()))
          ((ObjectNode)entry).put("outcome","RETIRED").putNull("urbanObjectId");
      }
      if(result!=null && !page.required("items").isEmpty())
        ((ObjectNode)page.at("/items/0")).put("outcome",result).putNull("urbanObjectId");
      return page;
    }
    @Override public JsonNode conclusions(JsonNode l,String id){
      var status=(ObjectNode)super.conclusions(l,id);
      if("TOMBSTONE".equals(committed.get(id).at("/payload/operation").textValue()))status.put("outcome","RETIRED");
      if(result!=null && id.equals(committed.keySet().iterator().next())){
        status.put("outcome",result);
        if("CONFLICT".equals(result))status.put("state","QUARANTINED").put("failure_code","SOURCE_ORDER_UNDECIDABLE");
        else if(rowReason==null)status.put("failure_code","OLDER_SOURCE_REVISION");
        else status.put("row_reason",rowReason);
      }
      return status;
    }
  }
  final Source source=new Source();
  LotJournal journal(){return new LotJournal(path,4000000);}
  LotRuntime runtime(int hour){return new LotRuntime(journal(),source,LotRecovery.clock(hour),true,true,LotBlock.STANDARD);}
  ObjectNode state(){
    var state=journal().read(key);
    var counts=LotRows.count(state);
    assertEquals(counts.read(),counts.concluded()+counts.excluded()+counts.quarantined()+counts.pending()+counts.interrupted());
    return state;
  }
  void stage(){
    runtime(0).activatePeriodic(grant,()->{});
    assertTrue(runtime(0).tick(key));
    assertTrue(runtime(0).tick(key));
    var staged=state();
    assertEquals(source.data.size(),staged.at("/incoming/actual").asInt(-1));
    assertEquals(source.data.size(),LotRows.count(staged).pending());
    assertTrue(staged.required("rows").isEmpty());
    assertEquals(0,source.rawWrites);
  }
  ObjectNode finish(){
    for(int hour=0;hour<24;hour+=4){
      for(int i=0;i<40 && runtime(hour).tick(key);i++)state();
      if(state().has("finished"))break;
    }
    var end=state();
    assertTrue(end.path("finished").asBoolean());
    assertEquals(checkpointProof(end),end.at("/jobs/checkpoint/receipt").asText());
    return end;
  }

  @ParameterizedTest @ValueSource(ints={0,1,2})
  void aBadPositionNeverHidesItsNeighbours(int offset){
    source.whole=offset!=1;
    source.data.add(offset,canonical(obj().put("op","UPSERT")));
    stage();
    var end=finish();
    assertEquals(1,source.reads);
    assertEquals(4,source.committed.size());
    var row=end.required("rows").required(offset);
    assertEquals(offset,row.required("offset").intValue());
    assertEquals("UNUSABLE_IDENTITY",str(row,"quarantine"));
    assertEquals(new LotRows.Count(3,2,0,1,0,0),LotRows.count(end));
    assertEquals(2,end.at("/outcome/represented").asInt());
    end.withObject("/rows/"+offset).put("quarantine","forged");
    assertThrows(IllegalArgumentException.class,()->checkpointProof(end));
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void c1WrongTypeKeepsTheOriginalIdentity(boolean whole){
    source.whole=whole;
    source.data.clear();
    source.data.add(item("A-1",3,properties("M01","E01","Alfa")));
    source.data.add(item("A-2",3,properties("M02","E02","Beta")));
    source.data.add(item("A-3",3,properties("M03","E03","Gamma").put("nome",123)));
    var end=run();
    var held=end.at("/outcome/heldRows");
    assertEquals(1,held.path("rows").asInt(-1));
    assertEquals(0,held.path("withoutId").asInt(-1));
    assertTrue(held.path("complete").asBoolean());
    var scope=lot.required("scope");
    assertTrue(arr().add(h(arr().add(scope.get("tenant")).add(scope.get("sourceId"))
        .add(scope.get("typeCode")).add("A-3"))).equals(held.path("ids")));
    end.withObject("/outcome/heldRows").putArray("ids");
    assertThrows(IllegalArgumentException.class,()->LotRows.prove(end));
  }

  private static byte[] good(int n){
    return item("A-"+n,3,properties("M0"+n,"E0"+n,"Alfa"));
  }
  private static byte[] wrong(int n,int revision){
    return item("A-"+n,revision,properties("M0"+n,"E0"+n,"Alfa").put("nome",123));
  }
  private static byte[] deletion(int n){
    return canonical(obj().put("id","A-"+n).put("op","DELETE").put("changedAt","2026-01-01T00:00:00Z").put("revision",6));
  }
  private void checkHeld(JsonNode end,int rows,int missing,int id,int excluded){
    var report=end.required("outcome");
    assertTrue(h(without(report,"outcomeHash")).equals(str(report,"outcomeHash")));
    var held=report.required("heldRows");
    assertTrue(held.required("complete").booleanValue());
    assertEquals(rows,held.required("rows").intValue());
    assertEquals(missing,held.required("withoutId").intValue());
    var hashes=new LotRows.Held(lot.required("scope"),false);
    assertTrue((id==0?arr():arr().add(hashes.fingerprint("A-"+id))).equals(held.required("ids")));
    assertTrue((excluded==0?arr():arr().add(hashes.fingerprint("A-"+excluded))).equals(held.required("excludedIds")));
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void c2ThreeLotsThenC3ReturnsOrC4Disappears(boolean returns){
    JsonNode previous=null;
    for(int n=1;n<=4;n++){
      var reading=new LotRowsTest();
      reading.path=path;
      if(previous!=null){
        var prior=previous.required("lot");
        var base=new PeriodicSlot.Checkpoint(PeriodicAssent.id(grant,"scopeId"),n-1,n-1,
            PeriodicAssent.id(prior,"lotId"),PeriodicAssent.id(prior,"ingestionRunId"),
            str(previous.required("outcome"),"outcomeHash")).base(prior.required("scope"));
        reading.grant.put("snapshotGeneration",n).set("base",base);
        reading.lot.put("lotId",UUID.randomUUID().toString()).put("ingestionRunId",UUID.randomUUID().toString())
            .put("sequenceNo",n).set("baseVisibleHash",base.required("visibleHash"));
      }
      reading.source.data=new ArrayList<>(List.of(good(1),good(2)));
      if(n<4)reading.source.data.add(wrong(3,3));
      else if(returns)reading.source.data.add(good(3));
      var end=reading.run();
      previous=end;
      reading.checkHeld(end,n<4?1:0,0,n<4?3:0,0);
      assertEquals(n==4 && returns?3:2,end.at("/outcome/represented").intValue());
    }
  }

  @ParameterizedTest @ValueSource(ints={5,6,7,8,9,10,11})
  void c5ThroughC11(int scenario){
    source.data.clear();
    source.data.add(good(1));
    if(scenario==6)PeriodicWorkerFixture.excludeSecond(source.plan);
    if(scenario==6 || scenario>=8)source.data.add(good(2));
    if(scenario==7)source.data.add(deletion(2));
    if(scenario==8 || scenario==9)source.data.add(deletion(3));
    if(scenario==11)source.data.add(good(3));
    switch(scenario){
      case 5,6 -> source.data.add(item("",3,properties("M03","E03","Alfa")));
      case 7 -> source.data.add(canonical(obj().put("op","UPSERT")));
      case 8,9 -> source.data.add(wrong(3,scenario==8?7:5));
      case 10 -> source.data.addAll(List.of(wrong(3,3),wrong(3,4),wrong(3,5)));
      case 11 -> source.data.add(wrong(4,3));
    }
    checkHeld(run(),scenario==10?3:1,scenario<=7?1:0,switch(scenario){
      case 8,10 -> 3;
      case 11 -> 4;
      default -> 0;
    },scenario==6?2:0);
  }

  @Test void onlyExcludedAndHeldStillClosesWithNoHandoffs(){
    PeriodicWorkerFixture.excludeSecond(source.plan);
    source.data=List.of(good(2),canonical(obj()));
    var end=run();
    checkHeld(end,1,1,0,2);
    assertEquals(0,end.at("/outcome/represented").intValue());
    assertEquals(1,source.checkpoints.size());
  }

  @Test void countsFollowTheConfirmedReading(){
    source.data=List.of(good(1),wrong(3,3),canonical(obj()));
    var first=run();
    var next=lot.deepCopy().put("lotId",UUID.randomUUID().toString())
        .put("ingestionRunId",UUID.randomUUID().toString()).put("sequenceNo",2);
    journal().update(key,s->{
      journal().archive(s,next);
      s.removeAll();
      s.set("lot",next);
      return null;
    });
    var row=new HashMap<String,Object>();
    row.put("job_ref",PeriodicAssent.id(lot,"ingestionRunId"));
    row.put("scope_id",PeriodicAssent.id(grant,"scopeId"));
    row.put("sequence_no",1L);
    row.put("confirmed",true);
    row.put("head",canonicalText(PeriodicAssent.result(lot,str(first.required("outcome"),"outcomeHash"))));
    OperationalAwarenessService.applyReading(row,next,journal());
    assertEquals(2L,row.get("quarantinedRows"));
    assertEquals(1L,row.get("unidentifiedRows"));
    row.put("job_ref",UUID.randomUUID());
    assertThrows(IllegalArgumentException.class,()->OperationalAwarenessService.applyReading(row,next,journal()));
  }
  private static String canonicalText(JsonNode node){
    return new String(canonical(node),java.nio.charset.StandardCharsets.UTF_8);
  }

  @Test void mixedFaultsWithoutUsableRowsRetryUntilTheSourceRecovers(){
    source.data=List.of(wrong(3,3),canonical(obj()));
    stage();
    assertTrue(runtime(0).tick(key));
    assertFalse(state().has("outcome"));
    assertTrue(source.reports.isEmpty());
    source.data=List.of(good(1));
    checkHeld(finish(),0,0,0,0);
  }

  /** Half of a pair of UTF-16 units has no fingerprint: neither a wrong row nor a good one may stop the lot. */
  @Test void anIdentityThatIsNotUnicodeIsNotReadable(){
    var broken=new ArrayList<byte[]>();
    for(byte[] row:List.of(wrong(3,3),good(4)))
      broken.add(new String(row,java.nio.charset.StandardCharsets.UTF_8).replaceAll("\"id\":\"A-[34]\"","\"id\":\"\\\\ud800\"")
          .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    source.data=List.of(good(1),broken.get(0),broken.get(1));
    var end=run();
    assertEquals(List.of("","UNUSABLE_IDENTITY","UNUSABLE_IDENTITY"),causes(end));
    checkHeld(end,2,2,0,0);
  }

  @Test void malformedIdentitiesAndOnlyCountsOnCompletion(){
    source.data=List.of(good(1),"{\"id\":\"a\",\"id\":\"b\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8),
        canonical(obj().put("id",1)),canonical(obj().put("id","")),canonical(obj().put("id","a".repeat(257))),wrong(3,3));
    var end=run();
    checkHeld(end,5,4,3,0);
    var row=new HashMap<String,Object>();
    row.put("job_ref",PeriodicAssent.id(lot,"ingestionRunId"));
    row.put("scope_id",row.get("job_ref"));
    row.put("page",1);
    row.put("run_state","SUCCEEDED");
    OperationalAwarenessService.applyJournal(row,lot,end);
    assertFalse(OperationalAwarenessService.periodicDecision(row,false).containsKey("quarantinedRows"));
    row.put("confirmed",true);
    for(boolean delta:List.of(false,true)){
      var view=OperationalAwarenessService.periodicDecision(row,delta);
      assertEquals(5L,view.get("quarantinedRows"));
      assertEquals(4L,view.get("unidentifiedRows"));
      assertFalse(view.toString().contains("sha256:") || view.toString().contains("A-3"));
    }
  }

  @Test void c14RestartAfterEachJournalWriteAndRepeatLostAcknowledgement() throws java.io.IOException {
    byte[] expected=null;
    int total=0;
    for(int cut=0;cut<=total;cut++){
      var reading=new LotRowsTest();
      reading.path=java.nio.file.Files.createDirectory(path.resolve("cut-"+cut));
      reading.source.data=List.of(good(1),good(2),wrong(3,3));
      reading.runtime(0).activatePeriodic(reading.grant,()->{});
      int stop=cut;
      int[] writes={0};
      var store=new LotJournal(reading.path,4000000,n->{if(++writes[0]==stop)throw new Interrupted();});
      try{
        for(int hour=0;hour<24;hour+=4){
          var worker=new LotRuntime(store,reading.source,LotRecovery.clock(hour),true,true,LotBlock.STANDARD);
          for(int i=0;i<40 && worker.tick(reading.key);i++){}
        }
        assertEquals(0,cut);
        assertTrue(reading.state().has("finished"));
        total=writes[0];
        assertTrue(total>0);
      }catch(Interrupted crash){
        assertEquals(cut,writes[0]);
        reading.source.hour=4;
      }
      var end=reading.finish();
      reading.checkHeld(end,1,0,3,0);
      if(expected==null)expected=canonical(end.required("outcome"));
      for(String route:List.of(UDP,ONBOARDING))
        assertTrue(Arrays.equals(expected,canonical(reading.source.reports.get(route))));
      assertTrue(reading.source.repeatedReports>0);
      assertEquals(1,reading.source.checkpoints.size());
    }
  }

  private static byte[] removeAt(int revision){
    return canonical(((ObjectNode)LotSource.tree(deletion(3))).put("revision",revision));
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void newestWithdrawalAcrossPages(boolean whole){
    source.whole=whole;
    source.data=List.of(good(1),removeAt(3),wrong(3,4));
    source.next.add(List.of(removeAt(5),good(2)));
    checkHeld(run(),1,0,0,0);
    assertEquals(1,sent("A-3"));
    assertTrue(source.committed.values().stream().anyMatch(doc->
        "5".equals(doc.at("/payload/sourceIdentity/sourceRevision").asText())));
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void withdrawalAfterPresenceBeforeHold(boolean whole){
    source.whole=whole;
    source.data=List.of(item("A-3",5,properties("M03","E03","Gamma")),wrong(3,7));
    source.next.add(List.of(good(1),removeAt(6)));
    checkHeld(run(),1,0,0,0);
    assertEquals(1,sent("A-3"));
    assertTrue(source.committed.values().stream().anyMatch(doc->"TOMBSTONE".equals(doc.at("/payload/operation").asText())));
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void confirmedBadFirstPage(boolean whole){
    source.whole=whole;
    source.data=List.of(wrong(3,4));
    source.next.add(List.of(good(1)));
    checkHeld(run(),1,0,3,0);
    assertEquals(3,source.reads);
  }

  @Test void authenticatedWithdrawalIgnoresPresenceRules(){
    PeriodicWorkerFixture.excludeSecond(source.plan);
    source.data=List.of(good(1),deletion(2));
    checkHeld(run(),0,0,0,0);
    assertEquals(1,sent("A-2"));
  }

  @Test void badPagesAreReadFromTheBeginningWhenOnlyTheFirstRecovers(){
    source.data=List.of(wrong(3,4));
    source.next.add(List.of(wrong(4,4)));
    runtime(0).activatePeriodic(grant,()->{});
    for(int hour=0;hour<4;hour++)LotRecovery.drain(runtime(hour),key);
    assertTrue(state().path("pages").isEmpty());
    assertTrue(source.reports.isEmpty());
    assertEquals(0,source.rawWrites);
    source.data=List.of(good(1));
    checkHeld(finish(),1,0,4,0);
  }

  @Test void periodicReadSurvivesTransportFailuresAndExhaustion(){
    runtime(0).activatePeriodic(grant,()->{});
    assertTrue(runtime(0).tick(key));
    int hour=0;
    for(int status:new int[]{429,500,502,503,504,599,0}){
      source.unavailablePage=status==0?new IllegalStateException(new java.net.SocketException()):
          RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,java.time.Duration.ofHours(2),null);
      runtime(hour).tick(key);
      var job=state().at("/jobs/read");
      assertFalse(job.has("stop"));
      assertTrue(job.path("due").asLong()>LotRecovery.clock(hour).instant().getEpochSecond());
      assertFalse(runtime(hour).tick(key));
      hour+=5;
    }
    assertTrue(state().at("/jobs/read").has("alert"));
    source.unavailablePage=null;
    for(;hour<=50;hour+=5)LotRecovery.drain(runtime(hour),key);
    assertTrue(state().has("finished"));
    assertEquals(1,source.checkpoints.size());
  }

  @Test void duplicateIsNotAnotherWrite(){
    source.whole=true;
    source.data.add(1,source.data.getFirst());
    stage();
    var end=finish();
    assertEquals("DUPLICATE_OBJECT",end.at("/rows/1/quarantine").asText());
    checkHeld(end,0,0,0,0);
    assertEquals(new LotRows.Count(3,2,0,1,0,0),LotRows.count(end));
    assertEquals(4,source.rawWrites);
  }

  static ObjectNode properties(String sigla,String codice,String nome){
    return obj().put("sigla",sigla).put("nome",nome).put("tono","B").put("codice",codice);
  }
  static byte[] item(String id,int revision,ObjectNode properties){
    var item=(ObjectNode)LotSource.tree(MappingExchange.item(properties,0));
    return canonical(item.put("id",id).put("revision",revision));
  }
  ObjectNode run(){
    runtime(0).activatePeriodic(grant,()->{});
    return finish();
  }
  List<String> causes(JsonNode end){
    return end.required("rows").valueStream().map(row->row.path("quarantine").asText("")).toList();
  }
  long sent(String id){
    return source.committed.values().stream().filter(doc->id.equals(doc.at("/payload/sourceIdentity/sourceObjectId").textValue())).count();
  }

  /** Two values and nothing that says which is right: the order in the page must not decide. */
  @ParameterizedTest @ValueSource(strings={"same page","reversed","two pages","two pages, reversed","three times"})
  void differentValuesOfOneRevisionAreNeverChosen(String where){
    source.whole=true;
    var one=item("x",3,properties("M03","E03","Alfa"));
    var other=item("x",3,properties("M03","E03","Beta"));
    var first=where.endsWith("reversed")?other:one;
    var second=where.endsWith("reversed")?one:other;
    source.data.add(first);
    if(where.startsWith("two"))source.next.add(List.of(second,item("y",3,properties("M04","E04","Gamma"))));
    else source.data.add(second);
    if(where.startsWith("three"))source.next.add(List.of(first,item("y",3,properties("M04","E04","Gamma"))));
    var end=run();
    assertEquals(0,sent("x"));
    assertEquals(1,end.at("/outcome/heldRows/ids").size());
    assertEquals(where.startsWith("three")?3:2,Collections.frequency(causes(end),"CONFLICTING_OBJECT"));
    assertEquals(where.startsWith("two")||where.startsWith("three")?3:2,LotRows.count(end).concluded());
  }

  /** The source says which one is later. */
  @ParameterizedTest @ValueSource(strings={"same page","reversed","two pages","two pages, reversed"})
  void theHighestRevisionIsUsedWhateverTheOrder(String where){
    source.whole=true;
    var old=item("x",3,properties("M03","E03","Alfa"));
    var current=item("x",4,properties("M03","E03","Beta"));
    var first=where.endsWith("reversed")?current:old;
    source.data.add(first);
    (where.startsWith("two")?source.next:new ArrayList<List<byte[]>>()).add(List.of(first==old?current:old,
        item("y",3,properties("M04","E04","Gamma"))));
    if(!where.startsWith("two"))source.data.add(first==old?current:old);
    var end=run();
    assertEquals(1,sent("x"));
    assertTrue(source.committed.values().stream().anyMatch(doc->"4".equals(doc.at("/payload/sourceIdentity/sourceRevision").textValue())));
    assertEquals(1,Collections.frequency(causes(end),"OLDER_OBJECT"));
    checkHeld(end,0,0,0,0);
    assertEquals(1,LotRows.count(end).quarantined());
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void twoObjectsWithOneKeyAreBothSetAside(boolean pages){
    source.whole=true;
    source.data.add(item("x",3,properties("M03","E03","Alfa")));
    var rival=item("y",3,properties("M03","E03","Alfa"));
    var good=item("z",3,properties("M04","E04","Gamma"));
    if(pages)source.next.add(List.of(rival,good));
    else source.data.addAll(List.of(rival,good));
    var end=run();
    assertEquals(0,sent("x")+sent("y"));
    assertEquals(1,sent("z"));
    assertEquals(2,Collections.frequency(causes(end),"DUPLICATE_KEY"));
    assertEquals(2,end.at("/outcome/heldRows/ids").size());
  }

  /** A periodic reading without a copy also settles conflicting versions before the first write. */
  @Test void conflictingPagesDoNotPublishAnArbitraryWinner(){
    source.data.add(item("x",3,properties("M03","E03","Alfa")));
    source.next.add(List.of(item("x",3,properties("M03","E03","Beta")),item("y",3,properties("M04","E04","Gamma"))));
    var end=run();
    assertEquals(0,sent("x"));
    assertEquals(List.of("","","CONFLICTING_OBJECT","CONFLICTING_OBJECT",""),causes(end));
    assertEquals(1,end.at("/outcome/heldRows/ids").size());
  }

  /** A certain withdrawal stands even when the source writes it twice in two ways. */
  @ParameterizedTest @ValueSource(strings={"copy","pages","later"})
  void aRepeatedWithdrawalIsStillAWithdrawal(String where){
    source.whole="copy".equals(where);
    var first=canonical(obj().put("op","DELETE").put("changedAt","2026-01-01T00:00:00Z").put("revision",3).put("id","gone"));
    var again=canonical(obj().put("op","DELETE").put("changedAt","2026-01-02T00:00:00Z")
        .put("revision","later".equals(where)?4:3).put("id","gone"));
    source.data.add(first);
    if(source.whole)source.data.add(again);
    else source.next.add(List.of(again,item("other",3,properties("M09","E09","Delta"))));
    var end=run();
    assertEquals(1,sent("gone"));
    if("later".equals(where))assertEquals("OLDER_OBJECT",end.at("/rows/2/quarantine").asText());
    else assertEquals("DUPLICATE_OBJECT",end.at("/rows/3/quarantine").asText());
    // Listed as held, the object would stay visible as long as the source repeats its withdrawal.
    checkHeld(end,0,0,0,0);
  }

  /** The last page can hold one row only. If that row is wrong, the others must not wait for it for ever. */
  @ParameterizedTest @ValueSource(booleans={true,false})
  void aLastPageWithOnlyAWrongRowIsReadAgainOnce(boolean whole){
    source.whole=whole;
    source.next.add(List.of(canonical(obj().put("op","UPSERT"))));
    var end=run();
    assertEquals(3,source.reads);
    assertEquals("UNUSABLE_IDENTITY",end.at("/rows/2/quarantine").asText());
    assertEquals(new LotRows.Count(4,2,0,1,0,1),LotRows.count(end));
    assertEquals(1,source.checkpoints.size());
  }

  /** The form of UDP 570: processed, without a failure code, and the reason beside it. */
  @ParameterizedTest @ValueSource(strings={"SOURCE_ORDER_UNDECIDABLE","TERMINAL_DISCARD","REVOKED","UNPUBLISHED_WITHDRAWAL","A_LATER_REASON","OLDER_SOURCE_REVISION"})
  void aRowNotAppliedForADoubtIsNotConcluded(String reason){
    source.result="SUPERSEDED";
    source.rowReason=reason;
    var end=run();
    boolean settled="OLDER_SOURCE_REVISION".equals(reason);
    assertEquals(settled?0:1,LotRows.count(end).quarantined());
    assertEquals(settled?"SUPERSEDED":"CONFLICT",LotRows.result(end,end.at("/rows/0")));
    assertEquals(1,source.checkpoints.size());
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void systemicFaultOrWrongCountReplaysTheRead(boolean mismatch){
    var good=List.copyOf(source.data);
    if(mismatch)source.declared=3;
    else source.data=List.of(new byte[0],new byte[0]);
    stage();
    assertTrue(runtime(0).tick(key));
    assertFalse(runtime(0).tick(key));
    assertEquals(new LotRows.Count(2,0,0,0,0,2),LotRows.count(state()));
    assertFalse(state().has("outcome"));
    assertEquals(0,source.rawWrites);
    source.declared=-1;
    source.data=good;
    assertEquals(new LotRows.Count(4,2,0,0,0,2),LotRows.count(finish()));
  }

  @ParameterizedTest @ValueSource(strings={"CONFLICT","SUPERSEDED"})
  void publicationCanConcludeWithoutApplyingEveryRow(String result){
    source.result=result;
    stage();
    var end=finish();
    assertEquals(1,source.checkpoints.size());
    assertEquals("CONFLICT".equals(result)?1:0,LotRows.count(end).quarantined());
    assertEquals(result,LotRows.result(end,end.at("/rows/0")));
    assertEquals(0,LotRows.count(end).pending());
    var proof=end.withObject("/jobs/item-0/definitive/published");
    var reason=proof.required("failure_code");
    proof.put("failure_code","UNRECOGNIZED");
    assertThrows(IllegalArgumentException.class,()->checkpointProof(end));
    proof.set("failure_code",reason);
    proof.put("receipt_ref","another");
    assertThrows(IllegalArgumentException.class,()->checkpointProof(end));
  }

  @Test void onlyProvenTombstonesBypassBrokenValues(){
    var removal=obj().put("op","DELETE").put("changedAt","2026-01-01T00:00:00Z").put("revision",3).put("id","gone");
    removal.putObject("properties").put("sigla",false);
    source.data.add(canonical(removal));
    source.data.add(canonical(removal.deepCopy().put("id"," ")));
    source.data.add(MappingExchange.item(obj().put("sigla","M03").put("nome",123).put("tono","B").put("codice","E03"),3));
    stage();
    var end=finish();
    assertEquals("UNCERTAIN_DELETE",end.at("/rows/3/quarantine").asText());
    assertEquals("INVALID_TYPE",end.at("/rows/4/quarantine").asText());
    assertEquals(1,source.committed.values().stream().filter(doc->"TOMBSTONE".equals(doc.at("/payload/operation").asText())).count());
    assertEquals(new LotRows.Count(5,3,0,2,0,0),LotRows.count(end));
  }

  @Test void scalarItemsKeepTheirOffsets(){
    var inputs=LotSource.originals(canonical(obj().set("items",arr().addNull().add("bad").add(7).add(obj()))));
    assertEquals(4,inputs.size());
    assertEquals("bad",LotSource.tree(inputs.get(1)).textValue());
    assertEquals(7,LotSource.tree(inputs.get(2)).intValue());
    assertTrue(LotSource.tree(inputs.get(3)).isObject());
  }

  @Test void duplicateKeysStayInsideTheirItemAndCountsComeFromTheEnvelope(){
    var response="""
        {"itemCount":3,"items":[{"id":"a","id":"b"},{"id":"c"}],"next":null}
        """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var snapshot=LotSource.snapshot(response);
    assertEquals(2,snapshot.originals().size());
    assertEquals(3,MappingInput.declared(snapshot.header(),snapshot.originals().size()));
    assertEquals(2,MappingInput.declared(obj(),2));
    assertThrows(IllegalArgumentException.class,()->LotSource.tree(snapshot.originals().getFirst()));
    assertEquals("c",str(LotSource.tree(snapshot.originals().getLast()),"id"));
    assertThrows(IllegalArgumentException.class,()->LotSource.snapshot(
        "{\"count\":2,\"count\":0,\"items\":[]}".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
  }

  @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="lot.benchmark",matches="true")
  void receiveAndClassifyOneHundredThousandPositions(){
    var state=obj();
    state.set("lot",lot);
    state.putArray("pages");
    state.putArray("rows");
    int represented=0,isolated=0;
    long elapsed=0;
    for(int page=0;page<100;page++){
      var inputs=new ArrayList<Input>();
      for(int n=0;n<1000;n++){
        int id=page*1000+n;
        var properties=obj().put("sigla","M"+id).put("codice","E"+id).put("tono","B").put("nome","Alfa");
        byte[] raw=n%100==0?canonical(arr()):MappingExchange.item(properties,id);
        inputs.add(new Input(raw,str(source.plan.source,"schemaHash"),true,Map.of()));
      }
      var input=new Page(inputs,null,true,MappingExchange.position(source.plan,lot));
      long start=System.nanoTime();
      LotRows.register(state,LotRows.receive(state,input));
      var classified=LotRows.classify(state,source.plan);
      elapsed+=System.nanoTime()-start;
      // The next page is compared with all the rows already received.
      state.withArray("rows").addAll(classified.rows());
      state.withArray("pages").add(obj());
      for(var row:classified.rows()){
        if(row.has("quarantine"))isolated++;
        else if(!row.path("contributions").isEmpty())represented++;
      }
      state.remove("incoming");
    }
    assertEquals(100000,state.required("readCount").longValue());
    assertEquals(99000,represented);
    assertEquals(1000,isolated);
    System.out.println("ING_RECEIVE_CLASSIFY_100K_MS="+elapsed/1_000_000);
  }

  private static final class Interrupted extends Error {}
  @ParameterizedTest @ValueSource(ints={1,2,3,4,5,6,7,8})
  void restartAtEachFrameOrHeadOfReceiptAndClassification(int cut){
    source.data.add(1,canonical(arr()));
    runtime(0).activatePeriodic(grant,()->{});
    runtime(0).tick(key);
    int[] writes={0};
    var journal=new LotJournal(path,4000000,n->{if(++writes[0]==cut)throw new Interrupted();});
    var stopped=new LotRuntime(journal,source,LotRecovery.clock(0),true,true);
    assertThrows(Interrupted.class,()->{stopped.tick(key);stopped.tick(key);});
    var before=state();
    assertTrue(before.path("rows").isEmpty());
    var end=finish();
    if(before.has("incoming"))assertEquals(1,source.reads);
    assertEquals(new LotRows.Count(3,2,0,1,0,0),LotRows.count(end));
    assertEquals(1,source.checkpoints.size());
  }

  @Test void anotherReplicaMayOnlyClassifyAfterTheCurrentLease(){
    source.data.add(1,canonical(arr()));
    stage();
    var second=runtime(0);
    source.duringVerify=()->{
      source.duringVerify=()->{};
      assertFalse(second.tick(key));
    };
    assertTrue(runtime(0).tick(key));
    assertEquals(new LotRows.Count(3,0,0,1,2,0),LotRows.count(state()));
    assertEquals(1,source.reads);
    assertEquals(1,LotRows.count(finish()).quarantined());
  }

  @Test void withdrawalDuringPauseRemovesTheCopyAndKeepsTheBalance(){
    source.whole=true;
    source.declared=9;
    stage();
    runtime(0).tick(key);
    runtime(0).revoke(lot);
    assertFalse(runtime(48).tick(key));
    assertEquals(1,source.reads);
    assertEquals(new LotRows.Count(2,0,0,0,0,2),LotRows.count(state()));
    assertFalse(state().has("incoming"));
    assertEquals("PAGE_COUNT_MISMATCH",state().at("/interrupted/last/reason").asText());
  }
}
