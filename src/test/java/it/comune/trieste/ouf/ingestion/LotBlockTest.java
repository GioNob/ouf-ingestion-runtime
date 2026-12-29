package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.Tick.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpHeaders;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.function.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

/**
 * Loading of a lot with a simulated clock. The latencies are those measured through the Gateway, and
 * its quotas are the real lanes. The journal is in memory: CsvDispatchTest covers disk and HTTP.
 */
class LotBlockTest {
  private static final long PAIR=190,EVIDENCE=350,ACTIVE=107,REFERENCES=7,RAW=37,HANDOFF=29;
  private long millis=1_800_000_000_000L;
  private final long began=millis;
  private ObjectNode state;
  private JsonNode lot;
  private String id;
  private LotRuntime runtime;
  private Peer peer;

  /** Counts each request that an owner receives, and keeps its effects by idempotency key. */
  private final class Peer implements LotRuntime.Owner {
    final MappingPlan plan=LotVectors.plan("liste");
    final Map<String,Integer> calls=new TreeMap<>();
    final Map<String,String> raw=new LinkedHashMap<>();
    final Map<String,JsonNode> received=new LinkedHashMap<>();
    final Map<String,Integer> sends=new HashMap<>();
    final int rows;
    final Integer quota;
    final GatewayPacing pacing;
    final Map<GatewayPacing.Lane,long[]> windows=new IdentityHashMap<>();
    long pairAt;
    boolean paired,used,allowed=true;
    BiConsumer<String,Integer> before=(kind,ordinal)->{};
    BiConsumer<String,Integer> reply=(kind,ordinal)->{};
    int flying,most;

    Peer(int rows,Integer quota,String configured){
      this.rows=rows;
      this.quota=quota;
      pacing=new GatewayPacing(name->name.endsWith("-per-minute")?configured:null,()->millis*1_000_000L,
          wait->millis+=Math.max(1,wait.toMillis()));
    }
    private void call(String kind,long latency){
      calls.merge(kind,1,Integer::sum);
      millis+=latency;
    }
    /** The Gateway counts a request when it arrives, in windows of a minute. */
    private void admitted(GatewayPacing.Lane lane){
      if(quota==null)return;
      var window=windows.computeIfAbsent(lane,l->new long[]{millis+60_000,0});
      if(millis>=window[0]){
        window[0]=millis+60_000;
        window[1]=0;
      }
      assertTrue(++window[1]<=quota,"The Gateway would have answered 429");
    }
    private void declare(GatewayPacing.Lane lane){
      if(quota==null)return;
      var window=windows.get(lane);
      if(millis>=window[0])return;
      lane.observeQuota(HttpHeaders.of(Map.of("X-RateLimit-Limit",List.of(quota.toString()),
          "X-RateLimit-Remaining",List.of(Long.toString(quota-window[1])),
          "X-RateLimit-Reset",List.of(Long.toString((window[0]-millis+999)/1000))),(k,v)->true));
    }
    private <T> Supplier<T> exchange(String kind,int ordinal,long latency,GatewayPacing.Lane lane,LotRuntime.Dispatch dispatch,Supplier<T> effect){
      before.accept(kind,ordinal);
      lane.acquire();
      var result=new Object[1];
      dispatch.start(()->{
        calls.merge(kind,1,Integer::sum);
        admitted(lane);
        most=Math.max(most,++flying);
        try{result[0]=effect.get();}
        catch(RuntimeException failure){result[0]=failure;}
      });
      long ready=millis+latency;
      return ()->{
        millis=Math.max(millis,ready);
        flying--;
        declare(lane);
        reply.accept(kind,ordinal);
        if(result[0] instanceof RuntimeException failure)throw failure;
        @SuppressWarnings("unchecked") T value=(T)result[0];
        return value;
      };
    }
    @Override public void authorize(JsonNode lot,String capability){
      if(used || millis-pairAt>=LotBlock.STANDARD.age().toMillis())paired=used=false;
      if(!paired){
        call("decision pair",PAIR);
        pairAt=millis;
        paired=true;
      }
      if(!allowed)throw new CodelistExchange.Refusal(403);
    }
    @Override public MappingPlan verify(JsonNode lot){
      call("evidence",EVIDENCE);
      call("active publication",ACTIVE);
      for(int consumer=0;consumer<2;consumer++){
        pacing.references.acquireForRead();
        admitted(pacing.references);
        call("references",REFERENCES);
        declare(pacing.references);
      }
      return plan;
    }
    @Override public LotRuntime.Page read(JsonNode lot,MappingPlan plan,String cursor,LotRuntime.Dispatch dispatch){
      var position=MappingExchange.position(plan,lot);
      position.putObject("fileProof").put("fileHash",str(plan.source.required("observed"),"fileHash"))
          .put("onboardingVersionId",str(plan.bundle,"onboardingVersionId"))
          .set("unitProfileRef",plan.source.required("unitProfileRef"));
      var inputs=new ArrayList<LotRuntime.Input>();
      for(int i=0;i<rows;i++)
        inputs.add(new LotRuntime.Input(canonical(obj().put("sigla","M"+i).put("lista",i%2==0?"A":"B").put("voce","X")),
            str(plan.source,"schemaHash"),true,Map.of()));
      return new LotRuntime.Page(inputs,null,true,position);
    }
    @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode part,LotRuntime.Dispatch dispatch){
      return raw(lot).start(ordinal,row,part,dispatch).get();
    }
    @Override public LotRuntime.Raw raw(JsonNode lot){
      assertTrue(paired && !used);
      used=true;
      return (ordinal,row,part,dispatch)->LotSource.start(lot,row,part,(type,object,bytes,key)->
          exchange("raw",ordinal,RAW,pacing.lake,dispatch,()->{
            assertEquals(digest(bytes),raw.computeIfAbsent(key,k->digest(bytes)));
            sends.merge(key,1,Integer::sum);
            return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(key.getBytes())).put("contentHash",digest(bytes))
                .put("typeCode",type).put("durable",true).put("state","VERIFIED");
          }));
    }
    // UDP announces each handoff with 202 until it knows the whole manifest.
    @Override public LotRuntime.Handoffs handoffs(JsonNode lot){
      assertTrue(paired && !used);
      used=true;
      return (document,key,hash,dispatch)->{
        int ordinal=document.at("/payload/lotOccurrence/ordinal").asInt();
        return exchange("handoff",ordinal,HANDOFF,pacing.handoff,dispatch,()->{
          boolean duplicate=received.containsKey(key);
          assertEquals(document,received.computeIfAbsent(key,k->document.deepCopy()));
          sends.merge(key,1,Integer::sum);
          if(received.size()<rows)throw new LotRuntime.Announced(null);
          return obj().put("duplicate",duplicate).put("durable",true).put("receiptRef","ack:"+key);
        });
      };
    }
    @Override public int available(boolean raw){return (raw?pacing.lake:pacing.handoff).available();}
    @Override public LotQuality.Evidence evidence(JsonNode lot){
      return new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    }
    @Override public JsonNode send(String route,JsonNode document,String key,String hash,LotRuntime.Dispatch dispatch){
      used=true;
      dispatch.start(()->call("outcome",HANDOFF));
      return obj().put("outcomeHash",key).put("receiptRef","ack:"+route).put("duplicate",false);
    }
    @Override public JsonNode outcomes(JsonNode lot,String after){throw new AssertionError();}
    @Override public JsonNode conclusions(JsonNode lot,String id){throw new AssertionError();}
    @Override public void checkpoint(JsonNode state,String proof){throw new AssertionError();}
  }

  private void stage(int rows,Integer quota,String configured,LotBlock block){
    peer=new Peer(rows,quota,configured);
    state=obj();
    lot=CsvVectors.lot(peer.plan);
    id=LotJournal.partition(lot);
    var journal=mock(LotJournal.class,withSettings().stubOnly());
    when(journal.read(id)).thenAnswer(call->state);
    when(journal.update(eq(id),any())).thenAnswer(call->call.<Function<ObjectNode,?>>getArgument(1).apply(state));
    when(journal.transition(eq(id),any())).thenAnswer(call->
        new LotJournal.Change<>(null,null,call.<Function<ObjectNode,?>>getArgument(1).apply(state)));
    when(journal.always(eq(id),any())).thenAnswer(call->
        new LotJournal.Change<>(null,null,call.<Function<ObjectNode,?>>getArgument(1).apply(state)));
    when(journal.control(any(),any())).thenReturn(true); // already admitted
    var clock=mock(Clock.class,withSettings().stubOnly());
    when(clock.instant()).thenAnswer(call->Instant.ofEpochMilli(millis));
    when(clock.millis()).thenAnswer(call->millis);
    runtime=new LotRuntime(journal,peer,clock,true,false,block);
    runtime.activate(lot);
    state.put("csvGrantHash",h(lot));
  }
  private void until(BooleanSupplier reached){
    for(int n=0;n<200_000 && !reached.getAsBoolean();n++)if(runtime.step(id)==IDLE)millis+=1000;
    assertTrue(reached.getAsBoolean(),()->"calls="+peer.calls+" hold="+state.path("hold")+" prepare="+state.at("/jobs/prepare"));
  }
  private void finish(){
    until(()->state.has("finished"));
    assertEquals(peer.rows,state.path("prefix").asInt());
    assertEquals(peer.rows,peer.raw.size());
    assertEquals(peer.rows,peer.received.size());
    var messages=new HashSet<String>();
    for(var message:state.required("handoffs"))messages.add(str(message.required("item"),"handoffId"));
    assertEquals(peer.rows,messages.size());
  }
  private int count(String kind){return peer.calls.getOrDefault(kind,0);}
  private ObjectNode prepare(){return state.withObject("/jobs/prepare");}
  private void loading(){until(()->state.at("/jobs/read").has("receipt"));}

  /** The measure. The first column is the behaviour with one verification for each effect. */
  @ParameterizedTest @CsvSource({"40,true","160,true","240,true","40,false","160,false","240,false","4000,false","10000,false"})
  void verificationsFollowTheBlocksAndNotTheObjects(int rows,boolean each){
    stage(rows,6000,each?"60":null,each?LotBlock.SINGLE:LotBlock.STANDARD);
    finish();
    long seconds=(millis-began)/1000;
    System.out.printf("objects=%d %s seconds=%d calls=%s%n",rows,each?"each":"blocks",seconds,peer.calls);
    assertEquals(rows,count("raw"));
    assertEquals(2*rows-1,count("handoff"));
    if(each){
      assertEquals(rows+2,count("evidence"));
      assertTrue(count("decision pair")>=3*rows);
      assertTrue(seconds>=3*rows-120,"seconds="+seconds);
    }else{
      // The first block is shorter: nobody has declared the quota yet.
      int blocks=rows/LotBlock.STANDARD.effects()+2;
      assertTrue(count("evidence")<=blocks+2,peer.calls::toString);
      assertEquals(2*count("evidence"),count("references"));
      assertTrue(count("decision pair")<=4*blocks+6,peer.calls::toString);
      assertTrue(seconds<=15+rows/30,"seconds="+seconds);
      assertTrue(peer.most<=LotBlock.STANDARD.inFlight());
    }
  }

  @Test void theQuotaOfTheSiteIsFilledAndNeverExceeded(){
    stage(1000,200,null,LotBlock.STANDARD);
    finish();
    // 1000 RAW, then 1999 handoffs, each in windows of 200.
    long seconds=(millis-began)/1000;
    System.out.printf("objects=1000 quota=200 seconds=%d calls=%s%n",seconds,peer.calls);
    assertTrue(seconds>=240+540 && seconds<=1000,"seconds="+seconds);
    assertTrue(count("evidence")<=1000/LotBlock.STANDARD.effects()+12,peer.calls::toString);
  }

  @Test void aWithdrawalStopsTheBlockAtTheNextEffect(){
    stage(100,6000,"6000",LotBlock.STANDARD);
    loading();
    peer.reply=(kind,ordinal)->{if(ordinal==20)runtime.revoke(lot);};
    until(()->state.has("revoked"));
    for(int n=0;n<5;n++)runtime.step(id);
    assertTrue(peer.raw.size()<=20+LotBlock.STANDARD.inFlight(),"raw="+peer.raw.size());
    assertTrue(peer.received.isEmpty());
    assertEquals(0,state.path("prefix").asInt());
    assertFalse(state.has("outcome"));
  }

  @Test void aRefusalOfTheOwnersStopsTheNextBlockAndNothingBecomesVisible(){
    stage(250,6000,"6000",LotBlock.STANDARD);
    loading();
    peer.reply=(kind,ordinal)->{if(ordinal==50)peer.allowed=false;};
    until(()->state.has("hold") || state.at("/jobs/recheck").has("stop"));
    for(int n=0;n<5;n++)runtime.step(id);
    assertEquals(100,peer.raw.size());
    assertTrue(peer.received.isEmpty());
    assertEquals(0,state.path("prefix").asInt());
  }

  @Test void ageClosesTheBlockBeforeTheNumber(){
    stage(100,6000,"6000",LotBlock.STANDARD);
    loading();
    int verified=count("evidence");
    peer.before=(kind,ordinal)->millis+=500;
    until(()->state.path("handoffs").size()>0);
    assertEquals(10,state.path("handoffs").size());
    assertEquals(verified+1,count("evidence"));
  }

  @Test void aRawWriteNeedsRoomForTheWholeExchangeAfterTheOwnerChecks(){
    stage(1,6000,"6000",LotBlock.STANDARD);
    loading();
    peer.before=(kind,ordinal)->{if(kind.equals("raw"))millis+=51_000;};
    runtime.step(id);
    assertEquals(0,count("raw"));
    peer.before=(kind,ordinal)->{};
    peer.reply=(kind,ordinal)->{
      if(kind.equals("raw")){
        assertTrue(prepare().path("due").asLong()*1000-millis>40_000);
        throw new LotRuntime.Transient(null);
      }
    };
    until(()->count("raw")==1);
    peer.reply=(kind,ordinal)->{};
    finish();
    assertEquals(2,count("raw"));
    assertEquals(1,peer.raw.size());
  }

  @Test void oneFaultyObjectKeepsTheOthersAndIsRetriedAlone(){
    stage(30,6000,"6000",LotBlock.STANDARD);
    loading();
    peer.reply=(kind,ordinal)->{if(kind.equals("raw") && ordinal==5)throw new LotRuntime.Transient(Duration.ofSeconds(40));};
    assertEquals(CONTINUE,runtime.step(id));
    assertEquals(5,state.path("handoffs").size());
    long due=prepare().path("due").asLong();
    assertTrue(due>=millis/1000+40);
    assertEquals(1,prepare().path("consecutiveFailures").asInt());
    int written=count("raw");
    millis=due*1000;
    until(()->prepare().path("consecutiveFailures").asInt()==2);
    assertEquals(written+1,count("raw"));
    assertEquals(5,state.path("handoffs").size());
    peer.reply=(kind,ordinal)->{};
    finish();
    // Written twice with the same key and content, prepared once.
    assertTrue(peer.sends.values().stream().allMatch(n->n<=3));
  }

  @Test void aRefusedObjectIsJudgedAloneAfterTheOthers(){
    stage(30,6000,"6000",LotBlock.STANDARD);
    loading();
    peer.reply=(kind,ordinal)->{if(kind.equals("raw") && ordinal==5)throw invalid();};
    until(()->prepare().has("stop"));
    assertEquals(5,state.path("handoffs").size());
    assertEquals("INVALID",prepare().path("reason").asText());
    assertTrue(state.has("hold"));
  }

  @Test void anExhaustedLaneClaimsNothingAndAsksNobody(){
    stage(200,null,"60",LotBlock.STANDARD);
    loading();
    until(()->state.path("handoffs").size()==60 && !state.path("jobs").has("recheck"));
    var before=Map.copyOf(peer.calls);
    var saved=state.deepCopy();
    assertEquals(IDLE,runtime.step(id));
    assertEquals(before,peer.calls);
    assertEquals(saved,state);
    until(()->state.path("handoffs").size()==120);
    assertTrue(count("evidence")<=before.get("evidence")+2,peer.calls::toString);
  }

  @Test void aCrashInsideTheBlockRepeatsTheSameKeysAndContents(){
    stage(50,6000,"6000",LotBlock.STANDARD);
    loading();
    class Crash extends Error{}
    for(String kind:List.of("raw","handoff")){
      peer.reply=(k,ordinal)->{if(k.equals(kind) && ordinal==9)throw new Crash();};
      assertThrows(Crash.class,()->until(()->false));
      peer.reply=(k,ordinal)->{};
      peer.flying=0;
      assertEquals(IDLE,runtime.step(id)); // the lost claim still holds its lease
      millis+=91_000;
      runtime.step(id);
    }
    finish();
    assertTrue(peer.sends.values().stream().allMatch(n->n<=4));
  }

  @Test void eachHandoffKeepsItsOwnResult(){
    stage(20,6000,"6000",LotBlock.STANDARD);
    until(()->count("outcome")==2 && !state.path("jobs").has("recheck"));
    // The transport fails for one of them. The previous ones are announced, those never started are untouched.
    peer.reply=(kind,ordinal)->{if(kind.equals("handoff") && ordinal==5)throw new LotRuntime.Transient(null);};
    assertEquals(YIELD,runtime.step(id));
    assertEquals("ANNOUNCED",state.at("/jobs/item-4/delivery").asText());
    assertEquals(1,state.at("/jobs/item-5/consecutiveFailures").asInt());
    assertEquals("PENDING",state.at("/jobs/item-5/delivery").asText());
    assertFalse(state.at("/jobs/item-19").has("attempts"));
    assertFalse(state.at("/jobs/item-19").has("token"));
    peer.reply=(kind,ordinal)->{};
    finish();
  }

  @Test void aRejectedRowClosesOnlyItself(){
    stage(20,6000,"6000",LotBlock.STANDARD);
    until(()->count("outcome")==2 && !state.path("jobs").has("recheck"));
    peer.reply=(kind,ordinal)->{
      if(kind.equals("handoff") && ordinal==5)
        throw new RuntimePorts.GatewayFailure("ING_EXECUTION_HTTP_422",AdapterSpi.ErrorClass.DATA);
    };
    runtime.step(id);
    assertTrue(state.at("/jobs/item-5").has("stop"),()->state.at("/jobs/item-5").toString());
    assertFalse(state.has("hold"));
    assertEquals(20,peer.received.size());
  }

  private static final class Api extends LotRecovery.Peer {
    Runnable after=()->{};
    @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode part,LotRuntime.Dispatch dispatch){
      var written=super.metadata(lot,ordinal,row,part,dispatch);
      after.run();
      return written;
    }
  }

  @Test void anApiLotReachesTheSameStateWithBlocks(@TempDir Path one,@TempDir Path many){
    var ends=new ArrayList<ObjectNode>();
    JsonNode api=LotVectors.fixture("esempi/esito").required("lot");
    for(var block:List.of(LotBlock.SINGLE,LotBlock.STANDARD)){
      var peer=new Api();
      var store=new LotJournal(ends.isEmpty()?one:many,2000000);
      String partition=LotJournal.partition(api);
      new LotRuntime(store,peer,LotRecovery.clock(0),true,true,block).activate(api);
      for(int hours=0;hours<20;hours+=4)
        LotRecovery.drain(new LotRuntime(store,peer,LotRecovery.clock(hours),true,true,block),partition);
      var end=store.read(partition);
      assertTrue(end.path("finished").asBoolean(),end.path("jobs")::toString);
      assertEquals(end.required("handoffs").size(),peer.rawWrites);
      assertEquals(end.required("handoffs").size(),peer.committed.size());
      ends.add(end);
    }
    for(String part:List.of("rows","handoffs","pages","outcome","checkpoint","prefix","after"))
      assertEquals(ends.getFirst().required(part),ends.getLast().required(part),part);
  }

  @Test void aWithdrawalStopsTheBlockOfAnApiToo(@TempDir Path directory){
    var peer=new Api();
    var store=new LotJournal(directory,2000000);
    JsonNode api=LotVectors.fixture("esempi/esito").required("lot");
    var stopping=new LotRuntime(store,peer,LotRecovery.clock(0),true,true,LotBlock.STANDARD);
    stopping.activate(api);
    peer.after=()->stopping.revoke(api);
    LotRecovery.drain(stopping,LotJournal.partition(api));
    assertEquals(1,peer.rawWrites);
    assertTrue(peer.committed.isEmpty());
  }

  private static final class Effects {
    final List<Integer> started=new ArrayList<>(),awaited=new ArrayList<>();
    Supplier<Integer> start(int n){
      started.add(n);
      return ()->{awaited.add(n);return n;};
    }
  }

  @Test void blockStatesAreExplicit(){
    var effects=new Effects();
    var block=new LotBlock(100,3,Duration.ofSeconds(5));
    // DRAINING: what was in flight is collected, nothing more starts.
    var results=block.run(10,()->0L,n->{
      var reply=effects.start(n);
      return ()->{if(reply.get()==1)throw invalid();return n;};
    },failure->true);
    assertEquals(List.of(0,1,2,3),effects.started);
    assertEquals(effects.started,effects.awaited);
    assertEquals(4,results.size());
    assertNotNull(results.get(1).failure());
    // A failure that concerns one effect does not close the block.
    assertEquals(10,block.run(10,()->0L,n->()->{throw invalid();},failure->false).size());
    assertEquals(0,block.run(0,()->0L,n->{throw new AssertionError();},failure->true).size());
  }

  @Test void aPacingWaitIsNotAFailureOfAnEffectThatNeverStarted(){
    var wait=new RuntimePorts.GatewayFailure("ING_GATEWAY_PACING_WAIT",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofSeconds(9));
    var block=LotBlock.STANDARD;
    assertEquals(3,block.run(10,()->0L,n->{if(n==3)throw wait;return ()->n;},failure->true).size());
    // Nothing started at all: the operation waits for the time asked by the lane.
    var only=block.run(10,()->0L,n->{throw wait;},failure->true);
    assertEquals(1,only.size());
    assertSame(wait,only.getFirst().failure());
  }

  @Test void anInterruptionStopsTheStartsAndCollectsTheReplies(){
    var effects=new Effects();
    try{
      var results=LotBlock.STANDARD.run(10,()->0L,n->{
        if(n==2)Thread.currentThread().interrupt();
        return effects.start(n);
      },failure->true);
      assertEquals(3,results.size());
      assertEquals(effects.started,effects.awaited);
    }finally{assertTrue(Thread.interrupted());}
  }
}
