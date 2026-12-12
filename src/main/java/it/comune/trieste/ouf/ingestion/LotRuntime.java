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
  record Input(byte[] original, String schemaHash, boolean baseVerified, Map<String,String> listChanges,String stableId) {
    Input(byte[] original,String schemaHash,boolean baseVerified,Map<String,String> listChanges){
      this(original,schemaHash,baseVerified,listChanges,null);
    }
  }
  record Page(List<Input> records,String next,boolean closed,JsonNode position){
    Page(List<Input> records,String next,boolean closed){this(records,next,closed,obj());}
  }
  record Renewal(String actor,String reason,String decisionRef,int attempts,int seconds,int expectedSession){}
  @FunctionalInterface interface HumanGrant {
    void verify(JsonNode lot,String operation,Renewal renewal);
  }
  /** Only authenticated installation adapters may implement this interface. No ambient defaults. */
  interface Owner {
    void authorize(JsonNode lot,String capability);
    MappingPlan verify(JsonNode lot);
    Page read(JsonNode lot,MappingPlan plan,String after);
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution);
    LotQuality.Evidence evidence(JsonNode lot);
    JsonNode send(String route,JsonNode document,String key);
    JsonNode outcomes(JsonNode lot,String after);
    JsonNode conclusions(JsonNode lot,String id);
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
      else require(lot.path("sequenceNo").longValue()==1);
      s.set("lot",lot.deepCopy());
      s.putObject("jobs").putObject("verify");
      s.putArray("rows");
      s.putArray("handoffs");
      s.put("prefix",0).put("after",0);
      s.putArray("pages");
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
          .put("seconds",request.seconds).put("attempts",0).put("start",now()).put("due",Math.max(now(),job.path("notBefore").asLong()));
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
    for(String name:List.of("verify","read","prepare","measure","udp","onboarding","feed"))if(jobs.has(name))order.add(name);
    jobs.fieldNames().forEachRemaining(k->{if(k.startsWith("item-"))order.add(k);});
    for(String name:order){
      var job=(ObjectNode)jobs.get(name);
      if(job.has("receipt") || job.has("stop"))continue;
      int attempts=job.path("attempts").asInt();
      long start=job.path("start").asLong(now);
      long end=start+job.path("seconds").asInt(RetryPolicy.SECONDS);
      if(job.has("token") && job.path("due").asLong()>now)continue;
      if(attempts>=job.path("maxAttempts").asInt(RetryPolicy.ATTEMPTS) || now>=end){
        job.remove("token");
        job.put("stop","EXHAUSTED");
        continue;
      }
      if(job.path("due").asLong()>now)continue;
      String token=UUID.randomUUID().toString();
      job.put("token",token).put("start",start).put("attempts",attempts+1).put("due",Math.min(end,now+90));
      return new Claim(name,token,end,s.deepCopy());
    }
    return null;
  }
  private static boolean current(ObjectNode s,Claim c){
    return !s.has("revoked") && !s.path("jobs").path(c.name).has("stop") && c.token.equals(s.path("jobs").path(c.name).path("token").asText());
  }
  private interface Commit {void apply(ObjectNode s,ObjectNode job);}
  boolean tick(String id){
    if(!enabled)return false;
    var c=store.update(id,this::claim);
    if(c==null)return false;
    Commit result;
    try{
      result=perform(c);
      owner.authorize(c.snapshot.required("lot"),READ);
    }
    catch(Transient retry){
      result=(s,job)->{
        int attempts=job.path("attempts").asInt();
        long delay=RetryPolicy.delay(attempts,0,retry.after);
        if(retry.after!=null)job.put("notBefore",now()+Math.min(Long.MAX_VALUE-now(),RetryPolicy.seconds(retry.after)));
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
      case "prepare" -> {return prepare(s,lot);}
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
        var pending=jobs.path("feed").get("pending");
        var page=pending==null?owner.outcomes(lot,Long.toString(LotFeed.position(s.required("after")))):pending;
        return reconcile(s,page);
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
    var page=owner.read(lot,plan,from);
    require(page.closed ? page.next==null : page.next!=null && !page.next.isBlank() && !page.next.equals(from));
    if(page.next!=null)for(var prior:s.path("pages"))require(!page.next.equals(prior.path("next").textValue()));
    if(!s.path("pages").isEmpty() && !s.at("/pages/0/position/snapshot").equals(page.position.path("snapshot")))
      page=new Page(List.of(new Input(new byte[0],"",false,Map.of())),null,true,obj());
    var rows=arr();
    int number=s.path("pages").size();
    for(var input:page.records){
      var row=input.baseVerified && str(plan.source,"schemaHash").equals(input.schemaHash)
          ?new LotCells(plan,input.listChanges).read(input.original,page.position.has("snapshot"))
          :LotCells.blocked("INCOMPATIBLE_DRIFT");
      if(plan.csv && input.stableId!=null && !row.has("block"))row.put("stableId",input.stableId);
      int ordinal=start+rows.size();
      row.put("ordinal",ordinal).put("page",number).put("offset",rows.size());
      row.put("traceId",h(arr().add(lot).add(ordinal)));
      row.putArray("items");
      rows.add(row);
      if(row.has("block"))break;
    }
    var staged=page;
    boolean blocked=!rows.isEmpty() && rows.get(rows.size()-1).has("block");
    return (state,job)->{
      state.withArray("rows").addAll(rows);
      var saved=state.withArray("pages").addObject().put("end",start+rows.size()).put("next",staged.next)
          .put("closed",staged.closed || blocked).put("blocked",blocked);
      saved.set("position",staged.position);
      job.put("receipt","STAGED");
      state.withObject("/jobs").putObject("prepare").put("row",start).put("contribution",0);
    };
  }

  // No external RAW write before the authorized input, ordinal and identity have been frozen.
  private Commit prepare(ObjectNode s,JsonNode lot){
    var job=s.at("/jobs/prepare");
    int i=job.path("row").intValue(),k=job.path("contribution").intValue();
    var pages=s.required("pages");
    var page=pages.get(pages.size()-1);
    while(i<s.path("rows").size() && k>=s.path("rows").get(i).path("contributions").size()){i++;k=0;}
    if(i==s.path("rows").size())return (state,current)->{
      var jobs=state.withObject("/jobs");
      current.put("receipt","PREPARED");
      pageComplete(state);
      if(page.path("closed").asBoolean()){
        state.put("closed",true);
        jobs.putObject("measure");
      }else{
        state.put("cursor",str(page,"next"));
        jobs.putObject("read");
      }
    };
    owner.authorize(lot,WRITE);
    var row=(ObjectNode)s.path("rows").get(i);
    var contribution=row.path("contributions").required(k);
    var plan=owner.verify(lot);
    require(plan.bundle.equals(s.path("bundle")));
    var work=row.deepCopy();
    work.set("position",page.required("position"));
    var n=owner.metadata(lot,i,work,contribution.deepCopy());
    var entry=LotHandoff.build(plan,lot,row,contribution,n);
    for(var old:s.path("jobs"))require(!entry.idempotencyKey().equals(old.path("key").textValue()));
    for(var old:s.path("handoffs"))require(!n.handoffId().equals(str(old.path("item"),"handoffId")));
    int ordinal=i,next=k+1;
    return (state,current)->{
      var jobs=state.withObject("/jobs");
      var handoffs=state.withArray("handoffs");
      jobs.putObject("item-"+handoffs.size()).put("key",entry.idempotencyKey()).put("occurrenceRef",entry.occurrenceRef());
      row.withArray("items").add(handoffs.size());
      state.withArray("rows").set(ordinal,row);
      handoffs.add(entry.message());
      jobs.putObject("prepare").put("row",ordinal).put("contribution",next);
    };
  }
  private static void pageComplete(ObjectNode state){
    var pages=state.withArray("pages");
    ((ObjectNode)pages.get(pages.size()-1)).put("prepared",true);
  }
  private Commit reconcile(ObjectNode s,JsonNode page){
    var resolved=LotFeed.decode(s,page);
    var confirmed=new LinkedHashMap<Integer,ObjectNode>();
    boolean wait=false;
    for(var entry:resolved.entrySet()){
      var d=entry.getValue();
      if("CONFLICT".equals(str(d,"outcome"))){
        var status=owner.conclusions(s.required("lot"),str(d,"handoffId"));
        if(!LotFeed.terminal(s,entry.getKey(),d,status)){wait=true;break;}
      }
      confirmed.put(entry.getKey(),d);
    }
    if(wait && !confirmed.isEmpty())return (state,job)->{
      var jobs=state.withObject("/jobs");
      confirmed.forEach((i,v)->{
        jobs.withObject("/item-"+i).set("definitive",v);
        state.set("after",v.required("position"));
      });
      jobs.putObject("feed");
    };
    if(wait || page.path("items").isEmpty())return (state,job)->{
      if(!page.path("items").isEmpty())job.set("pending",page);
      job.put("due",now()+RetryPolicy.delay(job.path("attempts").asInt(),0,null));
    };
    return (state,job)->{
      var jobs=state.withObject("/jobs");
      resolved.forEach((i,v)->jobs.withObject("/item-"+i).set("definitive",v));
      state.set("after",page.required("nextAfter"));
      job.remove("pending");
      job.put("due",now());
      if(!resolved.isEmpty())jobs.putObject("feed");
    };
  }
  private static void checkpoint(ObjectNode state){
    if(!state.path("vertical").asBoolean())return;
    var pages=state.path("pages");
    for(int i=state.at("/checkpoint/page").asInt(0);i<pages.size();i++){
      var page=pages.get(i);
      if(!page.path("prepared").asBoolean() || page.path("blocked").asBoolean()
          || page.path("end").asInt()>state.path("prefix").asInt())break;
      var point=state.putObject("checkpoint").put("schema","ouf.delta-position.v1").put("page",i+1)
          .put("prefix",page.path("end").asInt());
      point.set("next",page.required("next"));
      point.set("position",page.required("position"));
    }
  }
  private static void advance(ObjectNode s){
    var jobs=s.withObject("/jobs");
    int prefix=s.path("prefix").asInt();
    boolean vertical=s.path("vertical").asBoolean();
    while(prefix<s.path("rows").size()){
      var row=s.path("rows").get(prefix);
      if(row.has("block") || !s.path("pages").get(row.path("page").intValue()).path("prepared").asBoolean())break;
      for(var i:row.path("items")){
        var job=jobs.path("item-"+i.asInt());
        if(!job.has("receipt"))return;
        if(vertical && !job.has("definitive")){
          if(s.has("outcome") && !jobs.has("feed"))jobs.putObject("feed");
          return;
        }
      }
      s.put("prefix",++prefix);
      checkpoint(s);
    }
    checkpoint(s);
    if(prefix==s.path("rows").size() && s.path("closed").asBoolean() && "COMPLETE".equals(s.at("/outcome/status").textValue())
        && jobs.path("udp").has("receipt") && jobs.path("onboarding").has("receipt")){
      s.put("finished",true);
      jobs.remove("feed");
    }
  }
}
