package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;

final class LotRecovery {
  private static final class Crash extends Error {}
  static class Peer implements Owner {
    final MappingPlan plan;
    Peer(){this("attesa");}
    Peer(String name){plan=plan(name);}
    final JsonNode sample=fixture("lotto-sintetico");
    final Map<String,JsonNode> committed=new LinkedHashMap<>();
    final Map<String,JsonNode> reports=new HashMap<>();
    int reads,posts,rawWrites;
    final Map<String,String> checkpoints=new HashMap<>();
    boolean crashBefore,crashAfter;
    @Override public void checkpoint(JsonNode state,String proof){
      check(!state.has("finished") && state.path("prefix").intValue()==state.path("rows").size());
      if(crashBefore){crashBefore=false;throw new Crash();}
      String previous=checkpoints.putIfAbsent(h(state.required("lot")),proof);
      check(previous==null || previous.equals(proof));
      if(crashAfter){crashAfter=false;throw new Crash();}
    }
    boolean unavailable,conflict,drift,silent,client=true;
    int lookups;
    Runnable duringVerify=()->{};
    String forbidden="";
    @Override public void authorize(JsonNode lot,String capability){
      require(client && !forbidden.equals(capability) && lot.path("scope").equals(plan.bundle.path("scope")));
    }
    @Override public MappingPlan verify(JsonNode lot){
      duringVerify.run();
      if(unavailable)throw new Transient(Duration.ofHours(2));
      return plan;
    }
    @Override public Page read(JsonNode lot,MappingPlan plan,String cursor,Dispatch dispatch){
      if(plan.csv){
        var pos=MappingExchange.position(plan,lot);
        pos.putObject("fileProof").put("fileHash",str(plan.source.required("observed"),"fileHash"))
            .put("onboardingVersionId",str(plan.bundle,"onboardingVersionId"))
            .set("unitProfileRef",plan.source.required("unitProfileRef"));
        var inputs=new ArrayList<Input>();
        for(String sigla:List.of("M01","M02")){
          var data=obj().put("sigla",sigla).put("lista","M01".equals(sigla)?"A":"B").put("voce","X");
          inputs.add(new Input(canonical(data),str(plan.source,"schemaHash"),true,Map.of()));
        }
        return new Page(inputs,null,true,pos);
      }
      var fields=List.copyOf(plan.fields.keySet());
      check(fields.equals(List.of("/sigla","/tono","/codice","/nome")));
      reads++;
      int i=cursor==null?0:1;
      byte[] raw=MappingExchange.item(sample.path("records").get(i),i);
      var position=MappingExchange.position(plan,lot);
      position.withObject("/snapshot").put("fieldsSha256",VerticalCanonicalJson.hash(arr())).put("snapshotId","first");
      if(i==1)position.putObject("resume").put("snapshotAt","2026-01-01T00:00:00Z").put("cursor","after-base");
      return new Page(List.of(new Input(raw,drift?"changed":str(plan.source,"schemaHash"),true,Map.of())),i==0?"page-2":null,i==1,position);
    }
    @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode c,Dispatch dispatch){
      dispatch.start(()->rawWrites++);
      return MappingExchange.metadata(lot,row,c);
    }
    @Override public LotQuality.Evidence evidence(JsonNode lot){
      return new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    }
    @Override public JsonNode send(String route,JsonNode document,String key,String fileHash,Dispatch dispatch){
      dispatch.start(()->posts++);
      if(plan.csv && HANDOFF.equals(route)){
        String expected=str(plan.source.required("observed"),"fileHash");
        check(expected.equals(ExecutionGatewayClient.lotHeaders(route,document,key,fileHash).get("X-OUF-File-Hash")));
      }else check(fileHash==null);
      if(HANDOFF.equals(route)){
        var first=committed.putIfAbsent(key,document);
        if(first!=null)check(first.equals(document));
        if((plan.csv || "r0".equals(document.at("/item/sourceObjectId").asText())) && first==null)throw new Transient(Duration.ofHours(3));
        return obj().put("durable",true).put("duplicate",first!=null).put("receiptRef","receipt:"+key);
      }
      check(UDP.equals(route)||ONBOARDING.equals(route));
      check(key.equals(str(document,"outcomeHash")));
      var first=reports.putIfAbsent(route,document);
      if(ONBOARDING.equals(route) && first==null)throw new Transient(Duration.ofHours(1));
      return obj().put("outcomeHash",key).put("receiptRef","receipt:"+route).put("duplicate",first!=null);
    }
    @Override public JsonNode outcomes(JsonNode lot,String after){
      check("0".equals(after));
      var page=obj().put("schema","ouf.udp-handoff-outcomes.v1").put("hasMore",false);
      var items=page.putArray("items");
      if(silent)return page.put("nextAfter",0);
      for(String id:committed.keySet())items.addObject().put("handoffId",id).put("position",12+items.size())
          .put("outcome",conflict?"CONFLICT":"APPLIED").put("sourceObjectId",committed.get(id).at("/item/sourceObjectId").asText()).put("sourceRevision","3")
          .put("urbanObjectId","b93f0906-42ed-4db4-bf76-775779464507");
      return page.put("nextAfter",12+items.size());
    }
    @Override public JsonNode conclusions(JsonNode lot,String id){
      lookups++;
      var payload=committed.get(id).required("payload");
      var identity=payload.required("sourceIdentity");
      var result=obj().put("receipt_ref","receipt:"+id).put("ingestion_id",str(payload,"ingestionId"))
          .put("content_hash",str(payload,"contentHash")).put("type_code",str(identity,"typeCode"))
          .put("source_object_id",str(identity,"sourceObjectId")).put("state","QUARANTINED").put("source_id",str(lot.path("scope"),"sourceId")).put("ingestion_run_id",str(lot,"ingestionRunId"))
          .put("handoff_id",id);
      result.putArray("conclusions");
      if(!conflict && !silent)result.put("state","PROCESSED").putNull("failure_code").put("outcome","APPLIED");
      return result;
    }
  }
  static void drain(LotRuntime rt,String id){
    for(int i=0;i<32;i++)if(!rt.tick(id))return;
    throw new AssertionError("unbounded loop");
  }
  static Clock clock(int hours){return Clock.fixed(Instant.parse("2026-01-01T00:00:00Z").plusSeconds(hours*3600L),ZoneOffset.UTC);}
  static ObjectNode ready(JsonNode lot,Path directory){
    var peer=new Peer();
    var store=new LotJournal(directory,2000000);
    var runtime=new LotRuntime(store,peer,clock(0),true,true);
    runtime.activate(lot);
    String id=LotJournal.partition(lot);
    drain(runtime,id);
    peer.crashBefore=true;
    try{drain(new LotRuntime(store,peer,clock(4),true,true),id);throw new AssertionError();}
    catch(Crash expected){}
    var state=store.read(id);
    state.withObject("/jobs/checkpoint").put("due",Instant.now().plusSeconds(120).getEpochSecond());
    return state;
  }
  static void run(Path directory)throws Exception{
    var store=new LotJournal(directory,2000000);
    var p=new Peer();
    ObjectNode lot=fixture("esempi/esito").path("lot").deepCopy();
    var id=LotJournal.partition(lot);
    var csv=new Peer("liste");
    var fileLot=lot.deepCopy();
    fileLot.set("scope",csv.plan.bundle.required("scope"));
    fileLot.set("revision",csv.plan.bundle.at("/model/revision"));
    fileLot.set("bundleHash",csv.plan.bundle.required("bundleHash"));
    String fileId=LotJournal.partition(fileLot);
    var fileRuntime=new LotRuntime(store,csv,clock(0),true,false);
    fileRuntime.activate(fileLot);
    drain(fileRuntime,fileId);
    check(csv.committed.size()==2 && !store.read(fileId).has("finished"));
    drain(new LotRuntime(new LotJournal(directory,2000000),csv,clock(4),true,false),fileId);
    check(csv.committed.size()==2 && store.read(fileId).path("finished").booleanValue()
        && store.read(fileId).at("/jobs/item-0/attempts").asInt()==2);
    var stoppedCsv=fileLot.deepCopy().put("partitionKey","revoked-before-raw");
    var stoppedId=LotJournal.partition(stoppedCsv);
    fileRuntime.activate(stoppedCsv);
    check(fileRuntime.tick(stoppedId) && fileRuntime.tick(stoppedId));
    int beforeWrites=csv.rawWrites;
    csv.duringVerify=()->fileRuntime.revoke(stoppedCsv);
    check(fileRuntime.tick(stoppedId));
    check(csv.rawWrites==beforeWrites && store.read(stoppedId).path("revoked").booleanValue());
    csv.duringVerify=()->{};
    var off=new LotRuntime(store,p,clock(0),false,true);
    rejects(()->off.activate(lot));
    check(!off.tick(id) && store.read(id).isEmpty() && p.reads==0);
    var rt=new LotRuntime(store,p,clock(0),true,true);
    var noVertical=new LotRuntime(store,p,clock(0),true,false);
    var stopped=lot.deepCopy().put("partitionKey","vertical-off");
    noVertical.activate(stopped);
    drain(noVertical,LotJournal.partition(stopped));
    check(p.reads==0 && !store.read(LotJournal.partition(stopped)).has("run"));
    var stale=lot.deepCopy().put("partitionKey","changed").put("revision",9);
    rt.activate(stale);
    drain(rt,LotJournal.partition(stale));
    check(p.reads==0 && !store.read(LotJournal.partition(stale)).has("run"));
    var interrupted=lot.deepCopy().put("partitionKey","interrupted");
    p.duringVerify=()->rt.revoke(interrupted);
    rt.activate(interrupted);
    drain(rt,LotJournal.partition(interrupted));
    check(!store.read(LotJournal.partition(interrupted)).has("run"));
    p.duringVerify=()->{};
    p.client=false;
    rejects(()->rt.activate(lot));
    p.client=true;
    ObjectNode other=lot.deepCopy();
    other.withObject("/scope").put("sourceId","other");
    rejects(()->rt.activate(other));
    p.forbidden=READ;
    rejects(()->rt.activate(lot));
    for(String cap:List.of(WRITE,UDP_WRITE,ONBOARDING_WRITE)){
      p.forbidden=cap;
      var denied=lot.deepCopy().put("partitionKey",cap);
      rt.activate(denied);
      drain(rt,LotJournal.partition(denied));
      check(!store.read(LotJournal.partition(denied)).has("run"));
    }
    p.forbidden="";
    var revokedOnResume=lot.deepCopy().put("partitionKey","revoked-on-resume");
    rt.activate(revokedOnResume);
    var resumeId=LotJournal.partition(revokedOnResume);
    check(rt.tick(resumeId) && store.read(resumeId).has("run"));
    p.client=false;
    drain(new LotRuntime(new LotJournal(directory,2000000),p,clock(1),true,true),resumeId);
    check(p.reads==0 && p.posts==0 && store.read(resumeId).at("/jobs/read").has("stop"));
    p.client=true;
    var paused=lot.deepCopy().put("partitionKey","paused");
    var pausedId=LotJournal.partition(paused);
    p.unavailable=true;
    rt.activate(paused);
    drain(rt,pausedId);
    check(p.reads==0 && !store.read(pausedId).has("run"));
    var late=new LotRuntime(store,p,clock(25),true,true);
    late.activate(paused);
    drain(late,pausedId);
    // More than a day of outage leaves an alert, never a stop.
    check("EXHAUSTED".equals(store.read(pausedId).at("/jobs/verify/alert").asText())
        && !store.read(pausedId).at("/jobs/verify").has("stop"));
    rejects(()->late.activate(paused.deepCopy().put("ingestionRunId",UUID.randomUUID().toString())));
    var grant=new Renewal("human","verified outage","decision-1",1,60,0);
    rejects(()->late.renew(paused,"verify",grant,(l,o,g)->{throw invalid();}));
    late.renew(paused,"verify",grant,(l,o,g)->check(g.equals(grant)));
    rejects(()->late.renew(paused,"verify",grant,(l,o,g)->{}));
    drain(late,pausedId);
    check(!store.read(pausedId).at("/jobs/verify").has("stop"));
    check(store.read(pausedId).at("/jobs/verify/cumulative").asInt()==2);
    check(store.read(pausedId).at("/sessions/0/grant/decisionRef").asText().equals("decision-1"));
    var revoked=lot.deepCopy().put("partitionKey","revoked");
    rt.activate(revoked);
    drain(rt,LotJournal.partition(revoked));
    rt.revoke(revoked);
    p.unavailable=false;
    check(!late.tick(LotJournal.partition(revoked)));
    var drift=lot.deepCopy().put("partitionKey","drift");
    p.drift=true;
    rt.activate(drift);
    drain(rt,LotJournal.partition(drift));
    var isolated=store.read(LotJournal.partition(drift));
    check(!isolated.has("outcome") && isolated.at("/jobs/read/detail").asText().equals("ALL_ROWS_INCOMPATIBLE_DRIFT")
        && isolated.path("prefix").intValue()==0 && LotRows.count(isolated).interrupted()==1);
    p.drift=false;
    p.reports.clear();
    rt.activate(lot);
    rt.activate(lot);
    drain(rt,id);
    var state=store.read(id);
    check(state.path("handoffs").size()==4 && p.committed.size()==4 && state.path("prefix").intValue()==0);
    check(p.reports.size()==2 && p.reports.get(UDP).equals(p.reports.get(ONBOARDING)));
    check(state.at("/jobs/udp").has("receipt") && !state.at("/jobs/onboarding").has("receipt"));
    var review=state.at("/outcome/reviews/0");
    var request=obj().put("outcomeHash",state.at("/outcome/outcomeHash").asText()).put("field","/tono")
        .put("criterion","NOTATION").put("period","atemporal").put("distinctRef",str(review,"distinctRef"))
        .put("distinctHash",str(review,"distinctHash"));
    request.set("lot",lot);
    var result=LotDistinct.resolve(request,state,Set.of("/tono"));
    check(result.size()==4 && result.at("/values/0/count").asInt()==1 && "Z".equals(result.at("/values/0/code").asText())
        && str(result,"distinctHash").equals(fixture("esempi/esito").at("/reviews/0/distinctHash").asText()));
    rejects(()->LotDistinct.resolve(request,state,Set.of("/nome")));
    rejects(()->LotDistinct.resolve(request.deepCopy().put("period","wrong"),state,Set.of("/tono")));
    rejects(()->LotDistinct.resolve(request.deepCopy().put("outcomeHash",h(obj())),state,Set.of("/tono")));
    var bad=(ObjectNode)p.outcomes(lot,"0");
    check(LotFeed.decode(state,bad).size()==4);
    rejects(()->LotFeed.decode(state,bad.deepCopy().put("nextAfter",0)));
    ((ObjectNode)bad.at("/items/0")).put("sourceRevision","4");
    rejects(()->LotFeed.decode(state,bad));
    check(!off.tick(id));
    // A crash before atomic replace can leave an apparently complete, but uncommitted ACK.
    var pendingAck=state.deepCopy();
    pendingAck.withObject("/jobs/item-0").put("receipt","uncommitted");
    Files.write(directory.resolve(id+".lot.pending"),canonical(pendingAck.put("checksum",h(pendingAck))));
    var reopened=new LotJournal(directory,2000000);
    check(!reopened.read(id).at("/jobs/item-0").has("receipt") && reopened.read(id).path("prefix").asInt()==0);
    var reboot=new LotRuntime(reopened,p,clock(2),true,true);
    drain(reboot,id);
    check(store.read(id).at("/jobs/onboarding").has("receipt") && store.read(id).path("prefix").intValue()==0);
    reboot=new LotRuntime(store,p,clock(4),true,true);
    check(reboot.tick(id));
    check(store.read(id).path("prefix").intValue()==0);
    check(reboot.tick(id) && store.read(id).at("/jobs/feed/pending").isObject());
    check(store.read(id).path("after").asInt()==0 && !store.read(id).at("/jobs/item-0").has("definitive"));
    for(int count=1;count<=4;count++){
      check(reboot.tick(id) && store.read(id).at("/jobs/feed/checked").size()==count);
      check(store.read(id).required("prefix").intValue()==0);
    }
    check(reboot.tick(id) && store.read(id).at("/jobs/item-0").has("definitive"));
    check(store.read(id).path("after").asInt()==0 && !store.read(id).has("checkpoint"));
    p.crashBefore=true;
    try{drain(reboot,id);throw new AssertionError();}catch(Crash expected){}
    check(p.checkpoints.isEmpty() && !store.read(id).has("finished"));
    p.crashAfter=true;
    try{drain(new LotRuntime(reopened,p,clock(5),true,true),id);throw new AssertionError();}catch(Crash expected){}
    check(p.checkpoints.size()==1 && !store.read(id).has("finished"));
    drain(new LotRuntime(store,p,clock(6),true,true),id);
    check(p.checkpoints.size()==1 && store.read(id).at("/jobs/checkpoint/receipt").asText().equals(p.checkpoints.get(h(lot))));
    check(store.read(id).path("prefix").intValue()==2 && store.read(id).path("finished").asBoolean());
    check(p.reads==3 && store.read(id).at("/checkpoint/prefix").asInt()==2);
    var complete=store.read(id);
    for(String path:List.of("/jobs/item-1","/jobs/udp","/jobs/onboarding")){
      var missing=complete.deepCopy();
      missing.withObject(path).remove("receipt");
      rejects(()->checkpointProof(missing));
    }
    var missingFeed=complete.deepCopy();
    missingFeed.remove("feedPages");
    rejects(()->checkpointProof(missingFeed));
    var corrupt=complete.deepCopy();
    corrupt.withObject("/jobs/item-1/rawReceipt").put("state","COMPACTED").put("contentHash",h(obj()));
    rejects(()->checkpointProof(corrupt));
    var gap=lot.deepCopy().put("partitionKey","gap");
    p.conflict=true;
    p.committed.clear();
    rt.activate(gap);
    drain(rt,LotJournal.partition(gap));
    drain(reboot,LotJournal.partition(gap));
    var pending=store.read(LotJournal.partition(gap));
    check(pending.at("/jobs/feed/pending").isObject() && pending.path("after").asInt()==0);
    var entry=(ObjectNode)pending.at("/jobs/feed/pending/items/0");
    var status=(ObjectNode)p.conclusions(gap,str(entry,"handoffId"));
    var conclusion=status.withArray("conclusions").addObject().put("decisionRef","synthetic:decision")
        .put("occurrenceRef",pending.at("/jobs/item-0/occurrenceRef").asText()).put("disposition","RETRY_AUTHORIZED")
        .put("itemSha256",pending.at("/handoffs/0/payload/apiObservation/itemSha256").asText());
    check(!LotFeed.terminal(pending,0,entry,status));
    conclusion.put("disposition","TERMINAL_DISCARD");
    var ref=str(conclusion,"occurrenceRef");
    conclusion.put("occurrenceRef","different");
    rejects(()->LotFeed.terminal(pending,0,entry,status));
    conclusion.put("occurrenceRef",ref).put("decisionRef","");
    rejects(()->LotFeed.terminal(pending,0,entry,status));
    conclusion.put("decisionRef","synthetic:decision");
    check(!LotFeed.terminal(pending,0,entry,status));
    status.put("state","PROCESSED");
    check(LotFeed.terminal(pending,0,entry,status));
    status.withArray("conclusions").add(conclusion.deepCopy().put("decisionRef","second"));
    rejects(()->LotFeed.terminal(pending,0,entry,status));
    status.withArray("conclusions").remove(1);
    conclusion.put("itemSha256","sha256:"+str(conclusion,"itemSha256"));
    rejects(()->LotFeed.terminal(pending,0,entry,status));
    check(store.read(LotJournal.partition(gap)).path("prefix").intValue()==0);
    var silent=lot.deepCopy().put("partitionKey","silent");
    p.silent=true;
    p.committed.clear();
    int probes=p.lookups;
    rt.activate(silent);
    String silentId=LotJournal.partition(silent);
    drain(rt,silentId);
    drain(reboot,silentId);
    var held=store.read(silentId);
    check(p.lookups==probes+1 && held.required("after").intValue()==0 && !held.has("checkpoint")
        && held.at("/jobs/feed/attempts").asInt()==1 && !held.at("/jobs/item-0").has("definitive"));
    reboot.revoke(silent);
    check(!late.tick(silentId) && p.lookups==probes+1);
    System.out.println("OK lot restart, isolated drift, durable ACK, independent receipts, conflict and finite retry");
  }
  public static void main(String[] args)throws Exception{
    run(Files.createTempDirectory("lot-recovery"));
  }
}
