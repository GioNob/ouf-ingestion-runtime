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
    boolean whole;
    int declared=-1;
    String result;
    Source(){
      grant.set("lot",lot);
      grant.set("base",new PeriodicSlot.Checkpoint(PeriodicAssent.id(grant,"scopeId"),0,0,null,null,null)
          .base(lot.required("scope")));
      for(int i=0;i<2;i++)data.add(MappingExchange.item(sample.required("records").required(i),i));
    }
    @Override public boolean wholeCopy(){return whole;}
    @Override public void verifyJournal(JsonNode s,PeriodicGeneration g){g.bind(s,grant);}
    @Override public Page read(JsonNode l,MappingPlan p,String after,Dispatch dispatch){
      reads++;
      var pos=MappingExchange.position(p,l).put("explicitDeletes",true);
      pos.withObject("/snapshot").put("snapshotId","one").put("revisionFromTime",false);
      if(declared>=0)pos.put("declared",declared);
      return new Page(data.stream().map(b->new Input(b,str(p.source,"schemaHash"),true,Map.of())).toList(),null,true,pos);
    }
    @Override public JsonNode outcomes(JsonNode l,String after){
      var page=super.outcomes(l,after);
      for(var entry:page.path("items")){
        var message=committed.get(str(entry,"handoffId"));
        if("TOMBSTONE".equals(message.at("/payload/operation").textValue()))
          ((ObjectNode)entry).put("outcome","RETIRED").putNull("urbanObjectId");
      }
      if(result!=null)((ObjectNode)page.at("/items/0")).put("outcome",result).putNull("urbanObjectId");
      return page;
    }
    @Override public JsonNode conclusions(JsonNode l,String id){
      var status=(ObjectNode)super.conclusions(l,id);
      if("TOMBSTONE".equals(committed.get(id).at("/payload/operation").textValue()))status.put("outcome","RETIRED");
      if(result!=null && id.equals(committed.keySet().iterator().next())){
        status.put("outcome",result);
        if("CONFLICT".equals(result))status.put("state","QUARANTINED").put("failure_code","SOURCE_ORDER_UNDECIDABLE");
        else status.put("failure_code","OLDER_SOURCE_REVISION");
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
    assertTrue(end.path("finished").asBoolean(),end.path("jobs")::toString);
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

  @Test void duplicateIsNotAnotherWrite(){
    source.whole=true;
    source.data.add(1,source.data.getFirst());
    stage();
    var end=finish();
    assertEquals("DUPLICATE_OBJECT",end.at("/rows/1/quarantine").asText());
    assertEquals(new LotRows.Count(3,2,0,1,0,0),LotRows.count(end));
    assertEquals(4,source.rawWrites);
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
      state.withObject("/seen").setAll(classified.seen());
      elapsed+=System.nanoTime()-start;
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
