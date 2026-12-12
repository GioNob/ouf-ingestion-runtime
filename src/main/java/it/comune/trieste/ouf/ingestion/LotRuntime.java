package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.time.*;
import java.util.*;

/** One finite operation per tick. Acquisition progress is distinct from the committed prefix. */
final class LotRuntime {
  static final String READ="ouf.onboarding.configuration.read", WRITE="udp.candidate.write";
  static final String HANDOFF="/api/internal/v1/udp/lot-handoffs";
  static final String UDP="/api/internal/v1/udp/lot-outcomes";
  static final String ONBOARDING="/api/internal/v1/onboarding/lot-outcomes";
  static final String FEED="/api/internal/v1/handoff-outcomes";
  static final String UDP_WRITE="ouf.udp.lot-outcome.write", ONBOARDING_WRITE="ouf.onboarding.lot-outcome.write";
  record Input(byte[] original, String schemaHash, boolean baseVerified, Map<String,String> listChanges) {}
  record Page(List<Input> records,String next,boolean closed){}
  record Decision(String handoffId,String outcome,String decisionRef,String occurrenceRef,String itemSha256){}
  record Feed(List<Decision> decisions,String next){}
  record Renewal(String actor,String reason,String decisionRef,int attempts,int seconds,int expectedSession){}
  @FunctionalInterface interface HumanGrant {
    void verify(JsonNode lot,String operation,Renewal renewal);
  }
  /** Only authenticated installation adapters may implement this interface. No ambient defaults. */
  interface Owner {
    void authorize(JsonNode lot,String capability);
    MappingPlan verify(JsonNode lot);
    Page read(JsonNode lot,List<String> fields,String after);
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution);
    LotQuality.Evidence evidence(JsonNode lot);
    JsonNode send(String route,JsonNode document,String key);
    Feed outcomes(JsonNode lot,String after);
  }
  static final class Transient extends RuntimeException {
    final Duration after;
    Transient(Duration after){super("ING_LOT_TRANSIENT");this.after=after;}
  }
  private final LotJournal store;
  private final Owner owner;
  private final Clock clock;
  private final boolean enabled,vertical;

  LotRuntime(LotJournal store,Owner owner,Clock clock,boolean enabled,boolean vertical){
    this.store=store;this.owner=owner;this.clock=clock;this.enabled=enabled;this.vertical=vertical;
  }
  /** Called only by the explicit activation owner. No run or ITEMS at discovery. */
  void activate(JsonNode lot){
    require(enabled);
    CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lot",lot);
    owner.authorize(lot,READ);
    String id=LotJournal.partition(lot);
    store.update(id,s->{
      if(s.has("lot")){
        if(s.path("lot").equals(lot))return null;
        require(s.path("finished").asBoolean() && !s.has("revoked")
            && !str(s.path("lot"),"lotId").equals(str(lot,"lotId"))
            && lot.path("sequenceNo").longValue()==s.at("/lot/sequenceNo").longValue()+1);
        store.archive(s,lot);
        s.removeAll();
      }
      s.set("lot",lot.deepCopy());
      s.putObject("jobs").putObject("verify");
      s.putArray("rows");
      s.putArray("handoffs");
      s.put("prefix",0);
      return null;
    });
  }
  void revoke(JsonNode lot){
    store.update(LotJournal.partition(lot),s->{
      require(s.path("lot").equals(lot));
      s.put("revoked",true);
      return null;
    });
  }
  void renew(JsonNode lot,String operation,Renewal request,HumanGrant authority){
    require(enabled && request.attempts>0 && request.attempts<=RetryPolicy.ATTEMPTS
        && request.seconds>0 && request.seconds<=RetryPolicy.SECONDS
        && !request.actor.isBlank() && !request.reason.isBlank() && !request.decisionRef.isBlank());
    authority.verify(lot,operation,request);
    owner.authorize(lot,READ);
    store.update(LotJournal.partition(lot),s->{
      require(s.path("lot").equals(lot) && !s.has("revoked"));
      var job=(ObjectNode)s.path("jobs").required(operation);
      require("EXHAUSTED".equals(job.path("stop").textValue()) && !job.has("receipt")
          && job.path("session").asInt()==request.expectedSession);
      var sessions=s.withArray("sessions");
      for(var entry:sessions)require(!request.decisionRef.equals(entry.at("/grant/decisionRef").textValue()));
      var history=sessions.addObject().put("operation",operation);
      history.set("previous",job.deepCopy());
      history.set("grant",JSON.valueToTree(request));
      job.put("cumulative",job.path("cumulative").asLong()+job.path("attempts").asLong())
          .put("session",request.expectedSession+1).put("maxAttempts",request.attempts)
          .put("seconds",request.seconds).put("attempts",0).put("start",now()).put("due",now());
      job.remove(List.of("stop","token"));
      return null;
    });
  }
  private record Claim(String name,String token,long deadline,ObjectNode snapshot){}
  private long now(){return clock.instant().getEpochSecond();}
  private Claim claim(ObjectNode s){
    if(s.isEmpty() || s.has("revoked") || s.path("finished").asBoolean())return null;
    var now=now();
    var jobs=s.path("jobs");
    // Close and measure before draining a long handoff backlog. No dependency on ACK or visibility.
    var order=new ArrayList<String>();
    for(String name:List.of("verify","read","measure","udp","onboarding","feed"))if(jobs.has(name))order.add(name);
    jobs.fieldNames().forEachRemaining(k->{if(k.startsWith("item-"))order.add(k);});
    for(String name:order){
      var job=(ObjectNode)jobs.get(name);
      if(job.has("receipt") || job.has("stop") || job.path("due").asLong()>now)continue;
      int attempts=job.path("attempts").asInt();
      long start=job.path("start").asLong(now);
      long end=start+job.path("seconds").asInt(RetryPolicy.SECONDS);
      if(attempts>=job.path("maxAttempts").asInt(RetryPolicy.ATTEMPTS) || now>=end){
        job.put("stop","EXHAUSTED");
        continue;
      }
      String token=UUID.randomUUID().toString();
      job.put("token",token).put("start",start).put("attempts",attempts+1).put("due",Math.min(end,now+90));
      return new Claim(name,token,end,s.deepCopy());
    }
    return null;
  }
  private static boolean current(ObjectNode s,Claim c){
    return !s.has("revoked") && c.token.equals(s.path("jobs").path(c.name).path("token").asText());
  }
  private interface Commit {void apply(ObjectNode s,ObjectNode job);}
  boolean tick(String id){
    if(!enabled)return false;
    var c=store.update(id,this::claim);
    if(c==null)return false;
    Commit result;
    try{result=perform(c);}
    catch(Transient retry){
      result=(s,job)->{
        int attempts=job.path("attempts").asInt();
        long delay=RetryPolicy.delay(attempts,0,retry.after);
        if(attempts>=job.path("maxAttempts").asInt(RetryPolicy.ATTEMPTS) || delay>=c.deadline-now())job.put("stop","EXHAUSTED");
        else job.put("due",now()+delay);
      };
    }catch(RuntimeException refused){
      result=(s,job)->job.put("stop","INTERVENTION_REQUIRED");
    }
    final Commit commit=result;
    store.update(id,s->{
      if(!current(s,c))return null;
      var job=(ObjectNode)s.path("jobs").get(c.name);
      job.remove("token");
      if(now()>=c.deadline || now()>=job.path("due").asLong())job.put("stop","EXHAUSTED");
      else commit.apply(s,job);
      advance(s);
      return null;
    });
    return true;
  }
  private static void verifyLot(MappingPlan plan,JsonNode lot){
    require(plan.bundle.required("bundleHash").equals(lot.required("bundleHash"))
        && plan.bundle.required("scope").equals(lot.required("scope"))
        && plan.bundle.at("/model/revision").equals(lot.required("revision")));
  }
  private Commit perform(Claim c){
    var s=c.snapshot;
    var lot=s.required("lot");
    var jobs=(ObjectNode)s.required("jobs");
    String name=c.name;
    switch(name){
      case "verify","read" -> {
        owner.authorize(lot,READ);
        var plan=owner.verify(lot);
        verifyLot(plan,lot);
        require(plan.csv || vertical);
        if(name.equals("verify")){
          owner.authorize(lot,WRITE);
          owner.authorize(lot,UDP_WRITE);
          owner.authorize(lot,ONBOARDING_WRITE);
          return (state,job)->{
            state.set("bundle",plan.bundle);
            state.put("run",str(lot,"ingestionRunId"));
            state.put("vertical",!plan.csv);
            job.put("receipt",str(plan.bundle,"bundleHash"));
            state.withObject("/jobs").putObject("read");
          };
        }
        require(plan.bundle.equals(s.path("bundle")));
        return acquire(s,lot,plan);
      }
      case "measure" -> {
        owner.authorize(lot,READ);
        require(s.path("closed").asBoolean());
        var proof=obj();
        var refs=owner.evidence(lot);
        var outcome=LotQuality.measure(s.required("bundle"),lot,s.path("rows"),s.path("handoffs"),refs,proof);
        return (state,job)->{
          state.set("evidence",proof);
          state.set("references",JSON.valueToTree(refs));
          state.set("outcome",outcome);
          job.put("receipt",str(outcome,"outcomeHash"));
          state.withObject("/jobs").putObject("udp");
          state.withObject("/jobs").putObject("onboarding");
        };
      }
      case "udp","onboarding" -> {
        boolean udp=name.equals("udp");
        owner.authorize(lot,udp?UDP_WRITE:ONBOARDING_WRITE);
        var out=s.required("outcome");
        var ack=owner.send(udp?UDP:ONBOARDING,out,str(out,"outcomeHash"));
        require(ack.size()==3 && ack.path("duplicate").isBoolean() && str(ack,"outcomeHash").equals(str(out,"outcomeHash")));
        String receipt=str(ack,"receiptRef");
        return (state,job)->job.put("receipt",receipt);
      }
      case "feed" -> {
        owner.authorize(lot,WRITE);
        var feed=owner.outcomes(lot,s.path("after").asText(""));
        return reconcile(s,feed);
      }
      default -> {
        require(name.startsWith("item-"));
        int i=Integer.parseInt(name.substring(5));
        owner.authorize(lot,WRITE);
        var ack=owner.send(HANDOFF,s.path("handoffs").required(i),str(jobs.path(name),"key"));
        require(ack.size()==3 && ack.path("duplicate").isBoolean() && ack.path("durable").booleanValue());
        String receipt=str(ack,"receiptRef");
        return (state,job)->job.put("receipt",receipt);
      }
    }
  }
  private Commit acquire(ObjectNode s,JsonNode lot,MappingPlan plan){
    int start=s.path("rows").size();
    String from=s.path("cursor").textValue();
    var page=owner.read(lot,List.copyOf(plan.fields.keySet()),from);
    require(page.closed || page.next!=null && !page.next.isBlank() && !page.next.equals(from));
    var rows=arr();
    var deliveries=new ArrayList<LotHandoff.Entry>();
    var ids=new HashSet<String>();
    var keys=new HashSet<String>();
    for(var job:s.path("jobs"))if(job.has("key"))keys.add(str(job,"key"));
    for(var message:s.path("handoffs"))ids.add(str(message.path("item"),"handoffId"));
    boolean blocked=false;
    for(var input:page.records){
      var row=input.baseVerified && str(plan.source,"schemaHash").equals(input.schemaHash)
          ?new LotCells(plan,input.listChanges).read(input.original):LotCells.blocked("INCOMPATIBLE_DRIFT");
      int ordinal=start+rows.size();
      row.put("ordinal",ordinal);
      row.put("traceId",h(arr().add(lot).add(ordinal)));
      var items=row.putArray("items");
      for(var contribution:row.path("contributions")){
        owner.authorize(lot,WRITE);
        var nativeValues=owner.metadata(lot,ordinal,row.deepCopy(),contribution.deepCopy());
        var entry=LotHandoff.build(plan,lot,row,contribution,nativeValues);
        require(ids.add(nativeValues.handoffId()) && keys.add(entry.idempotencyKey()));
        items.add(s.path("handoffs").size()+deliveries.size());
        deliveries.add(entry);
      }
      rows.add(row);
      if(row.has("block")){blocked=true;break;}
    }
    boolean close=page.closed || blocked;
    return (state,job)->{
      var jobs=state.withObject("/jobs");
      var handoffs=state.withArray("handoffs");
      state.withArray("rows").addAll(rows);
      if(close){
        state.put("closed",true);
        job.put("receipt","CLOSED");
        jobs.putObject("measure");
      }else{
        state.put("cursor",page.next);
        jobs.putObject("read");
      }
      for(var entry:deliveries){
        jobs.putObject("item-"+handoffs.size()).put("key",entry.idempotencyKey()).put("occurrenceRef",entry.occurrenceRef());
        handoffs.add(entry.message());
      }
    };
  }
  private Commit reconcile(ObjectNode s,Feed feed){
    var resolved=new HashMap<Integer,Decision>();
    for(var d:feed.decisions){
      for(int i=0;i<s.path("handoffs").size();i++){
        var msg=s.path("handoffs").get(i);
        if(!str(msg.path("item"),"handoffId").equals(d.handoffId))continue;
        if("CONFLICT".equals(d.outcome))return (state,job)->job.put("stop","CONFLICT");
        if("TERMINAL_DISCARD".equals(d.outcome)){
          require(d.decisionRef!=null && !d.decisionRef.isBlank() && d.occurrenceRef!=null
              && d.occurrenceRef.equals(s.path("jobs").path("item-"+i).path("occurrenceRef").textValue())
              && d.itemSha256!=null && d.itemSha256.equals(msg.at("/payload/apiObservation/itemSha256").textValue()));
        }else require(Set.of("APPLIED","DUPLICATE","DUPLICATE_REPUBLISHED","SUPERSEDED","RETIRED","REACTIVATED","SEEN","REVISION_ADVANCED").contains(d.outcome));
        var existing=s.path("jobs").path("item-"+i);
        if(existing.has("definitive"))require(existing.path("definitive").equals(JSON.valueToTree(d)));
        else require(resolved.put(i,d)==null);
      }
    }
    if(resolved.isEmpty() && (feed.next==null || Objects.equals(feed.next,s.path("after").asText(""))))throw new Transient(null);
    return (state,job)->{
      var jobs=state.withObject("/jobs");
      resolved.forEach((i,v)->jobs.withObject("/item-"+i).set("definitive",JSON.valueToTree(v)));
      if(feed.next!=null)state.put("after",feed.next);
      if(resolved.isEmpty())job.put("due",now()+RetryPolicy.delay(job.path("attempts").asInt(),0,null));
      else jobs.putObject("feed");
    };
  }
  private static void advance(ObjectNode s){
    var jobs=s.withObject("/jobs");
    int prefix=s.path("prefix").asInt();
    boolean vertical=s.path("vertical").asBoolean();
    while(prefix<s.path("rows").size()){
      var row=s.path("rows").get(prefix);
      if(row.has("block"))return;
      for(var i:row.path("items")){
        var job=jobs.path("item-"+i.asInt());
        if(!job.has("receipt"))return;
        if(vertical && !job.has("definitive")){
          if(s.has("outcome") && !jobs.has("feed"))jobs.putObject("feed");
          return;
        }
      }
      s.put("prefix",++prefix);
    }
    if(s.path("closed").asBoolean() && "COMPLETE".equals(s.at("/outcome/status").textValue())
        && jobs.path("udp").has("receipt") && jobs.path("onboarding").has("receipt")){
      s.put("finished",true);
      jobs.remove("feed");
    }
  }
}
