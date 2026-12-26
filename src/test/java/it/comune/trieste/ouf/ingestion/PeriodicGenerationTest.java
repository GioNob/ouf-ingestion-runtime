package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Offline C8 plus real journal, RAW slicing, handoffs, feed and checkpoint proof. No service credentials. */
class PeriodicGenerationTest {
  private static JsonNode slots() {
    try(var in=PeriodicGenerationTest.class.getResourceAsStream("/periodic-slot-c8.json")){
      return parse(Objects.requireNonNull(in).readAllBytes()).required("slots");
    }catch(Exception e){throw new AssertionError(e);}
  }

  @Test void c8UsesIndependentSuccessorsAndRejectsFalseOrigin(){
    var vectors=slots();
    var scope=PeriodicAssent.id(vectors.at("/0/request"),"scopeId");
    var prior=new PeriodicSlot.Checkpoint(scope,0,0,null,null,null);
    check(vectors.size()==3);
    int n=0;
    for(var vector:vectors){
      var request=vector.required("request");
      check(h(request).equals(str(vector,"requestHash")));
      PeriodicGeneration.successor(request,prior);
      var lot=request.required("lot");
      var outcome=h(JSON.getNodeFactory().textNode("outcome-"+(++n)));
      prior=new PeriodicSlot.Checkpoint(scope,n,n,PeriodicAssent.id(lot,"lotId"),
          PeriodicAssent.id(lot,"ingestionRunId"),outcome);
    }
    ObjectNode first=vectors.at("/0/request").deepCopy();
    first.withObject("/base").put("lotId",str(first.required("lot"),"lotId"));
    rejects(()->PeriodicGeneration.next(first,obj()));
    ObjectNode next=vectors.at("/1/request").deepCopy();
    var base=next.required("base");
    var shifted=new PeriodicSlot.Checkpoint(scope,7,1,PeriodicAssent.id(base,"lotId"),
        PeriodicAssent.id(base,"ingestionRunId"),str(base,"outcomeHash"));
    rejects(()->PeriodicGeneration.successor(next,shifted));
    PeriodicGeneration.successor(next.put("snapshotGeneration",8),shifted);
    next.withObject("/lot").put("sequenceNo",8);
    rejects(()->PeriodicGeneration.successor(next,shifted));
  }

  private static final class Peer implements Owner {
    final MappingPlan plan=plan("attesa");
    final JsonNode sample=fixture("lotto-sintetico").required("records");
    final JsonNode vectors=slots();
    final UUID scope=PeriodicAssent.id(vectors.at("/0/request"),"scopeId");
    final Map<String,JsonNode> sent=new LinkedHashMap<>();
    final List<Long> pages=new ArrayList<>();
    final Set<String> reads=new HashSet<>();
    ObjectNode head=new PeriodicSlot.Checkpoint(scope,0,0,null,null,null)
        .base(plan.bundle.required("scope")).deepCopy();
    JsonNode activeGrant;
    long confirmed;
    int count,number;
    String fault="";
    boolean empty,whole;
    int writes,sends;
    VerticalCursorRepository.Lease lease;

    ObjectNode command(int generation,int pageCount){
      number=generation;
      count=pageCount;
      ObjectNode request=vectors.required(number-1).required("request").deepCopy();
      var lot=request.withObject("/lot");
      // Use the frozen synthetic mapping for actual materialization, preserving C8 slot IDs.
      lot.set("scope",plan.bundle.required("scope"));
      lot.set("bundleHash",plan.bundle.required("bundleHash"));
      lot.set("revision",plan.bundle.at("/model/revision"));
      lot.set("baseVisibleHash",head.required("visibleHash"));
      request.set("base",head.deepCopy());
      request.put("commandHash",h(obj().set("lot",lot)));
      var claim=new RunExecutionRepository.Claim(PeriodicAssent.id(lot,"ingestionRunId"),
          PeriodicSlot.PARTITION,Map.of(),13,"worker");
      lease=new VerticalCursorRepository.Lease(scope,str(lot.required("scope"),"tenant"),29,claim);
      activeGrant=request;
      return request;
    }
    public void verifyJournal(JsonNode state,PeriodicGeneration assigned){assigned.bind(state,activeGrant);}
    public void authorize(JsonNode lot,String capability){}
    public boolean wholeCopy(){return whole;}
    public MappingPlan verify(JsonNode lot){return plan;}
    public long basePage(JsonNode lot){return confirmed;}
    public Page read(JsonNode lot,MappingPlan plan,String cursor,Dispatch dispatch){
      int index=cursor==null?0:Integer.parseInt(cursor);
      check(reads.add(number+"/"+index));
      var position=MappingExchange.position(plan,lot);
      var snapshot=position.withObject("/snapshot").put("generation",number).put("scopeId",scope.toString())
          .put("snapshotId","snapshot-"+number).put("fieldsSha256",VerticalCanonicalJson.hash(arr()))
          .put("revisionFromTime",false);
      if("reuse".equals(fault))snapshot.put("snapshotId","snapshot-1");
      if("generation".equals(fault))snapshot.put("generation",number+1);
      if(index==1 && "schema".equals(fault))snapshot.put("schemaVersion","changed");
      boolean last=index+1==count;
      if(last)position.putObject("resume").put("snapshotAt",str(snapshot,"snapshotAt"));
      var raw=MappingExchange.item(sample.required(index),index);
      return new Page(empty?List.of():List.of(new Input(raw,str(plan.source,"schemaHash"),true,Map.of())),
          last?null:Integer.toString(index+1),last,position);
    }
    public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,Dispatch dispatch){
      writes++;
      check(row.required("page").intValue()==ordinal);
      return MappingExchange.metadata(lot,row,contribution);
    }
    public LotQuality.Evidence evidence(JsonNode lot){
      return new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    }
    public JsonNode send(String route,JsonNode doc,String key,String file,Dispatch dispatch){
      sends++;
      if(HANDOFF.equals(route)){
        check(sent.putIfAbsent(key,doc)==null);
        return obj().put("durable",true).put("duplicate",false).put("receiptRef","ack:"+key);
      }
      check(key.equals(str(doc,"outcomeHash")));
      return obj().put("receiptRef","ack:"+route).put("duplicate",false).put("outcomeHash",key);
    }
    public JsonNode outcomes(JsonNode lot,String after){
      var feed=obj().put("schema","ouf.udp-handoff-outcomes.v1").put("hasMore",false);
      var items=feed.putArray("items");
      sent.forEach((key,doc)->{
        if(doc.required("lot").equals(lot))
          items.addObject().put("handoffId",key).put("position",items.size()).put("outcome","APPLIED")
              .put("sourceObjectId",str(doc.required("item"),"sourceObjectId")).put("sourceRevision","3")
              .put("urbanObjectId",scope.toString());
      });
      return feed.put("nextAfter",items.size());
    }
    public JsonNode conclusions(JsonNode lot,String key){
      var payload=sent.get(key).required("payload");
      var identity=payload.required("sourceIdentity");
      var result=obj().put("receipt_ref","ack:"+key).put("ingestion_id",str(payload,"ingestionId"))
          .put("content_hash",str(payload,"contentHash")).put("type_code",str(identity,"typeCode"))
          .put("source_object_id",str(identity,"sourceObjectId")).put("state","PROCESSED")
          .put("source_id",str(lot.required("scope"),"sourceId")).put("ingestion_run_id",str(lot,"ingestionRunId"))
          .put("handoff_id",key).putNull("failure_code").put("outcome","APPLIED");
      result.putArray("conclusions");
      return result;
    }
    public void checkpoint(JsonNode state,String proof){
      check(proof.equals(checkpointProof(state)));
      var assignment=PeriodicGeneration.saved(state);
      check(assignment.basePage()==confirmed && assignment.generation()==number);
      require(lease.current("cursor".equals(fault)?30:29,"partition".equals(fault)?14:13,"worker",
          !"cursorExpired".equals(fault),!"partitionExpired".equals(fault)));
      for(int i=0;i<count;i++){
        long absolute=PeriodicGeneration.page(confirmed,i);
        check(PeriodicGeneration.delivery(absolute,0)==absolute*1024);
        pages.add(absolute);
        if(empty)continue;
        var row=state.required("rows").required(i);
        if(row.has("excluded")){
          check(row.path("page").intValue()==i && row.required("items").isEmpty());
          continue;
        }
        check(row.path("page").intValue()==i && row.path("items").size()==2);
        for(var item:row.required("items")){
          var job=state.at("/jobs/item-"+item.asInt());
          var payload=state.required("handoffs").required(item.asInt()).required("payload");
          check(("api-page:"+scope+"/"+absolute+"/0").equals(str(job,"occurrenceRef")));
          check(payload.at("/apiObservation/generation").asLong()==number
              && payload.at("/changeRepresentation/eventSequence").asLong()==number
              && "UPSERT".equals(str(payload,"operation")));
        }
      }
      confirmed+=count;
      head=PeriodicAssent.result(state.required("lot"),str(state.required("outcome"),"outcomeHash")).deepCopy();
    }
  }

  private static LotJournal open(Path dir){return new LotJournal(dir,2000000);}
  private static LotRuntime runtime(Path dir,Peer peer){return new LotRuntime(open(dir),peer,LotRecovery.clock(0),true,true);}
  private static ObjectNode run(Path dir,Peer peer,int generation,int count,boolean restart){
    var grant=peer.command(generation,count);
    String key=LotJournal.partition(grant.required("lot"));
    var runtime=runtime(dir,peer);
    runtime.activatePeriodic(grant,()->{});
    runtime.activatePeriodic(grant,()->{throw new AssertionError("double consumption");});
    if(restart){
      for(int i=0;i<12 && !open(dir).read(key).has("cursor");i++)check(runtime.tick(key));
      check(open(dir).read(key).required("pages").size()==1 && peer.confirmed==2);
      runtime=runtime(dir,peer);
    }
    LotRecovery.drain(runtime,key);
    return open(dir).read(key);
  }

  @Test void sixAbsolutePagesWithUnchangedObjectsAndRestart(@TempDir Path dir){
    var peer=new Peer();
    var first=run(dir,peer,1,2,false);
    var second=run(dir,peer,2,2,true);
    var third=run(dir,peer,3,2,false);
    check(peer.pages.equals(List.of(1L,2L,3L,4L,5L,6L)) && peer.reads.size()==6 && peer.sent.size()==12);
    check(first.at("/rows/0/rawHash").equals(third.at("/rows/0/rawHash")));
    for(var state:List.of(first,second,third)){
      check(state.path("finished").booleanValue() && state.at("/checkpoint/page").asInt()==2);
      check(open(dir).evidence(state.required("lot")).equals(state));
      var assignment=PeriodicGeneration.saved(state);
      var receipt=assignment.receipt(state,checkpointProof(state));
      check(receipt.path("page").longValue()==assignment.generation()*2
          && receipt.path("basePage").longValue()==assignment.generation()*2-2
          && receipt.at("/head/sequenceNo").equals(state.at("/lot/sequenceNo")));
    }
    var replay=peer.command(1,2);
    replay.set("lot",first.required("lot"));
    replay.set("base",new PeriodicSlot.Checkpoint(peer.scope,0,0,null,null,null).base(first.at("/lot/scope")));
    replay.put("commandHash",h(obj().set("lot",first.required("lot"))));
    check(h(replay).equals(str(first,"grantHash")));
    rejects(()->runtime(dir,peer).activatePeriodic(replay,()->{throw new AssertionError();}));
    check(open(dir).read(LotJournal.partition(third.required("lot"))).equals(third));
  }

  @Test void aWholeCopyOfTwoPagesRestartsBetweenThemAndEndsLikeTheOthers(@TempDir Path dir,@TempDir Path other){
    var peer=new Peer();
    peer.whole=true;
    var grant=peer.command(1,2);
    String key=LotJournal.partition(grant.required("lot"));
    runtime(dir,peer).activatePeriodic(grant,()->{});
    for(int i=0;i<12 && !open(dir).read(key).has("cursor");i++)check(runtime(dir,peer).tick(key));
    check(open(dir).read(key).required("pages").size()==1 && peer.writes==0);
    PeriodicGeneration.journal(open(dir).read(key));
    check(runtime(dir,peer).tick(key));
    // The second page has a receipt before classification, even across a restart.
    var received=open(dir).read(key);
    check(received.at("/incoming/actual").asInt()==1 && LotRows.count(received).pending()==2);
    check(runtime(dir,peer).tick(key));
    check(open(dir).read(key).required("pages").size()==2 && peer.writes==0 && peer.reads.size()==2);
    PeriodicGeneration.journal(open(dir).read(key));
    LotRecovery.drain(runtime(dir,peer),key);
    var whole=open(dir).read(key);
    var page=run(other,new Peer(),1,2,false);
    check(whole.path("finished").booleanValue() && peer.reads.size()==2);
    for(String part:List.of("pages","rows","checkpoint","outcome"))check(whole.required(part).equals(page.required(part)));
  }

  @Test void variablePageCountsAndEmptySnapshotNeverCreateDeletes(@TempDir Path dir){
    var peer=new Peer();
    check(run(dir,peer,1,1,false).path("finished").booleanValue());
    check(run(dir,peer,2,2,false).path("finished").booleanValue());
    peer.empty=true;
    var last=run(dir,peer,3,1,false);
    check(last.path("finished").booleanValue() && last.path("handoffs").isEmpty());
    check(peer.pages.equals(List.of(1L,2L,3L,4L)) && peer.sent.size()==6);
  }

  @Test void falseBaseOrderAndIdentityPreservePreviousBytes(@TempDir Path dir)throws Exception{
    var peer=new Peer();
    var first=run(dir,peer,1,2,false);
    var key=LotJournal.partition(first.required("lot"));
    var bytes=Files.readAllBytes(dir.resolve(key+".lot"));
    var next=peer.command(2,2);
    for(String field:List.of("base","scope","generation","sequence","lot","run")){
      var bad=next.deepCopy();
      switch(field){
        case "base" -> {
          bad.withObject("/base").put("visibleHash",h(arr()));
          bad.withObject("/lot").put("baseVisibleHash",h(arr()));
        }
        case "scope" -> bad.put("scopeId",UUID.randomUUID().toString());
        case "generation" -> bad.put("snapshotGeneration",3);
        case "sequence" -> bad.withObject("/lot").put("sequenceNo",3);
        case "lot" -> bad.withObject("/lot").set("lotId",first.at("/lot/lotId"));
        case "run" -> bad.withObject("/lot").set("ingestionRunId",first.at("/lot/ingestionRunId"));
      }
      rejects(()->runtime(dir,peer).activatePeriodic(bad,()->{throw new AssertionError();}));
      check(Arrays.equals(bytes,Files.readAllBytes(dir.resolve(key+".lot"))) && peer.confirmed==2);
    }
  }

  @Test void staleOrExpiredLeaseAndHeaderDriftKeepCheckpoint(@TempDir Path root)throws Exception{
    for(String fault:List.of("cursor","partition","cursorExpired","partitionExpired","schema","generation","reuse")){
      var dir=Files.createDirectory(root.resolve(fault));
      var peer=new Peer();
      var first=run(dir,peer,1,2,false);
      var oldHead=peer.head.deepCopy();
      peer.fault=fault;
      var failed=run(dir,peer,2,2,false);
      check(peer.confirmed==2 && peer.head.equals(oldHead) && !failed.has("finished"));
      check(open(dir).evidence(first.required("lot")).equals(first));
      String job=fault.startsWith("cursor")||fault.startsWith("partition")?"checkpoint":"read";
      if(Set.of("schema","reuse").contains(fault)){
        // A stale answer cannot advance the generation. The same source can recover.
        check(!failed.at("/jobs/read").has("stop") && failed.at("/jobs/read").has("due"));
        check(LotRows.count(failed).interrupted()==1);
      }else check("INTERVENTION_REQUIRED".equals(failed.at("/jobs/"+job+"/stop").asText()));
      rejects(()->runtime(dir,peer).activatePeriodic(peer.command(3,2),()->{throw new AssertionError();}));
    }
  }

  @Test void disabledAndPartialProfilesCannotStart(@TempDir Path dir){
    var peer=new Peer();
    var command=peer.command(1,2);
    check(!PeriodicProfile.empty().configured());
    rejects(()->new PeriodicProfile("tenant","{\"source\":{}}"));
    for(var disabled:List.of(new LotRuntime(open(dir),peer,LotRecovery.clock(0),false,true),
        new LotRuntime(open(dir),peer,LotRecovery.clock(0),true,false)))
      rejects(()->disabled.activatePeriodic(command,()->{throw new AssertionError();}));
    check(peer.reads.isEmpty() && open(dir).read(LotJournal.partition(command.required("lot"))).isEmpty());
  }

  @Test void mappedExclusionOnSecondSnapshotBindsReasonAndPosition(@TempDir Path dir){
    var peer=new Peer();
    PeriodicWorkerFixture.excludeSecond(peer.plan);
    check(run(dir,peer,1,1,false).path("finished").asBoolean());
    var state=run(dir,peer,2,2,false);
    check(state.path("finished").asBoolean() && peer.confirmed==3 && peer.sent.size()==4 && peer.writes==4);
    check(state.at("/rows/1/items").isEmpty() && "skip".equals(state.at("/rows/1/group").asText()));
    check(state.at("/outcome/excluded/0/count").asInt()==1);
    check(LotRows.count(state).equals(new LotRows.Count(2,1,1,0,0,0)));
    var slot=new PeriodicRunRepository.Slot(peer.activeGrant,"SUCCEEDED",null,null,null,1,"snapshot-1");
    slot.checkJournal(state,PeriodicGeneration.journal(state));
    var wrongBase=state.deepCopy().put("basePage",2);
    rejects(()->slot.checkJournal(wrongBase,PeriodicGeneration.journal(wrongBase)));
    var wrongPrior=state.deepCopy().put("priorSnapshot","other");
    rejects(()->slot.checkJournal(wrongPrior,PeriodicGeneration.journal(wrongPrior)));
    var proof=checkpointProof(state);
    check(str(state.at("/jobs/checkpoint"),"receipt").equals(proof));
    for(String field:List.of("group","excluded","rawHash","offset","page")){
      var bad=state.deepCopy();
      bad.withObject("/rows/1").put(field,"forged");
      rejects(()->checkpointProof(bad));
    }
    var forged=state.deepCopy();
    var included=state.at("/rows/0");
    for(String field:List.of("original","raw","rawHash","rootId"))
      forged.withObject("/rows/1").set(field,included.required(field));
    rejects(()->checkpointProof(forged));
  }

  @Test void oldJournalCannotReadItemsAfterRestart(@TempDir Path root)throws Exception{
    for(String fault:List.of("old","scopeId","snapshotGeneration","grantHash","periodic","basePage","cursor")){
      var f=new PeriodicWorkerFixture(Files.createDirectory(root.resolve(fault)));
      f.poll(true);
      check(f.journal().at("/jobs/verify").has("receipt"));
      f.store.update(f.key,s->{
        switch(fault){
          case "old" -> s.remove(List.of("scopeId","snapshotGeneration","grantHash"));
          case "scopeId" -> s.put(fault,UUID.randomUUID().toString());
          case "snapshotGeneration" -> s.put(fault,2);
          case "grantHash" -> s.put(fault,h(arr()));
          case "periodic" -> s.remove(fault);
          case "basePage" -> s.put(fault,1);
          case "cursor" -> s.put(fault,"unstaged");
        }
        return null;
      });
      f.poll(true);
      check(f.reads==0 && "INTERVENTION_REQUIRED".equals(f.journal().at("/jobs/read/stop").asText()));
      var paused=f.journal();
      f.poll(true);
      check(paused.equals(f.journal()) && f.reads==0 && f.receipts==0);
    }
  }

  @Test void resumedPrepareAndDeliveryValidateEvidenceBeforeEffects(@TempDir Path root)throws Exception{
    for(String stage:List.of("prepare","udp","item-0","feed","checkpoint")){
      var dir=Files.createDirectory(root.resolve(stage));
      var peer=new Peer();
      var grant=peer.command(1,1);
      String key=LotJournal.partition(grant.required("lot"));
      var rt=runtime(dir,peer);
      rt.activatePeriodic(grant,()->{});
      for(int i=0;i<40;i++){
        var jobs=open(dir).read(key).required("jobs");
        if(jobs.has(stage) && (!stage.equals("item-0") || jobs.path("onboarding").has("receipt")))break;
        check(rt.tick(key));
      }
      var before=open(dir).read(key);
      check(before.required("jobs").has(stage));
      int writes=peer.writes,sends=peer.sends;
      open(dir).update(key,s->{
        if(stage.equals("udp"))s.withObject("/pages/0/position/snapshot").put("generation",99);
        else s.remove("grantHash");
        return null;
      });
      var restarted=runtime(dir,peer);
      check(restarted.tick(key));
      var stopped=open(dir).read(key);
      check(peer.writes==writes && peer.sends==sends && peer.confirmed==0 && !stopped.has("finished"));
      check("INTERVENTION_REQUIRED".equals(stopped.at("/jobs/"+stage+"/stop").asText()));
      check(!restarted.tick(key) && open(dir).read(key).equals(stopped));
      check(before.required("rows").equals(stopped.required("rows")));
    }
  }

  @Test void committedRunNeedsMatchingJournalBeforeReceipt(@TempDir Path root)throws Exception{
    for(boolean lost:List.of(true,false)){
      var f=new PeriodicWorkerFixture(Files.createDirectory(root.resolve("lost-"+lost)));
      f.loseCheckpoint=lost;
      f.throughCheckpoint();
      if(lost)f.retryJob("checkpoint");
      f.store.update(f.key,s->s.put("grantHash",h(arr())));
      f.poll(false);
      f.poll(true);
      check(f.receipts==0 && !f.db().has("reconciled") && f.db().path("commits").asInt()==1);
      if(lost)check(!f.journal().has("finished") && f.journal().at("/jobs/checkpoint").has("stop"));
    }
  }

  @Test void absolutePositionDoesNotNarrowToInt(){
    long base=Integer.MAX_VALUE+5L;
    check(PeriodicGeneration.delivery(PeriodicGeneration.page(base,1),2)==(base+2)*1024+2);
    rejects(()->PeriodicGeneration.page(PeriodicSlot.MAX,0));
    rejects(()->PeriodicGeneration.delivery(1,1024));
  }
}
