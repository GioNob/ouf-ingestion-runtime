package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import it.comune.trieste.ouf.ingestion.LotBulkContract.*;
import it.comune.trieste.ouf.ingestion.LotRuntime.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * A lot from a file, delivered in groups.
 *
 * <pre>
 * VERIFY -> ORIGINAL -> MEASURE -> UDP + ONBOARDING -> MANIFEST -> GROUPS -> CLOSE -> finished
 *              ^                       ^                  ^ |         |
 *              |                       |                  | +---------+  group unknown to UDP, or divided after a 413
 *              +-----------------------+------------------+             original or outcome unknown to UDP
 * </pre>
 *
 * A blocked outcome stops after its two deliveries. The journal records facts: the original, the outcome, the groups and
 * their receipts. {@link #advance} derives from them the one phase that follows, and going back means removing a fact.
 * Only ordinal bitmaps identify held relations. After a crash the groups are composed again from the approved file, and
 * must have the declared hashes. Every phase is a job of LotRetry: anything that is not a refusal waits and resumes.
 */
final class LotBulkRuntime {
  static final String TRANSPORT="BULK";
  /** Longer, a step would delay the other lots. The requests in flight at its end are waited for. */
  static final Duration SLICE=Duration.ofSeconds(5);
  private static final int LEASE=90,CLOCK_ROWS=64;
  private static final Duration IDLE=Duration.ofMinutes(10);

  enum Phase {
    VERIFY, ORIGINAL, MEASURE, UDP, ONBOARDING, MANIFEST, GROUPS, CLOSE;
    final String job=name().toLowerCase(Locale.ROOT);
  }

  interface Owner extends LotRuntime.Owner {
    /** The request, the approval, the installation and the recorded withdrawals, proved at every step. Returns the grant. */
    JsonNode grant(JsonNode state);
    /** The rows approved with the file, and a stamp that changes if that local copy is written again. */
    JsonNode asset(JsonNode grant);
    Object stamp(JsonNode grant);
    /** The approved bytes, verified. The previous lot, or this one after its outcome, must still be the visible one. */
    byte[] file(JsonNode state,MappingPlan plan,Dispatch dispatch);
    /** Asks both owners unless their answer is recent, then sends through the fence. */
    Supplier<JsonNode> send(JsonNode lot,Request request,Dispatch dispatch);
    /** True when UDP already shows this lot. Refuses any head that is neither this lot nor the one before it. */
    boolean promoted(JsonNode state);
    int availableGroups();
  }

  private record Claim(Phase phase,String token,long expiry,ObjectNode snapshot,LotRetry.Warnings warnings){}
  private interface Commit {void apply(ObjectNode s,ObjectNode job);}
  /** Receipts are saved whatever happened meanwhile. The rest needs a live lot. A failure excludes only the second. */
  private record Step(Commit receipts,Commit then,RuntimeException failure,Duration longest){
    Step(Commit receipts,Commit then,RuntimeException failure){this(receipts,then,failure,null);}
    static final Commit NONE=(s,job)->{};
    static Step receipt(Commit c){return new Step(c,NONE,null);}
    static Step then(Commit c){return new Step(NONE,c,null);}
    static final Step AGAIN=new Step(NONE,NONE,null);
  }

  private final LotJournal store;
  private final Owner owner;
  private final Clock clock;
  private final LotBulkSettings settings;
  private final ThreadPoolExecutor pool;
  private final Map<String,Work> works=new LinkedHashMap<>();

  LotBulkRuntime(LotJournal store,Owner owner,Clock clock,LotBulkSettings settings){
    this.store=store;
    this.owner=owner;
    this.clock=clock;
    this.settings=settings;
    pool=new ThreadPoolExecutor(settings.workers(),settings.workers(),30,TimeUnit.SECONDS,new LinkedBlockingQueue<>(),
        Thread.ofPlatform().daemon().name("lot-bulk-",0).factory());
    pool.allowCoreThreadTimeOut(true);
  }

  /** Chosen once, when the lot is activated, and written in its journal. A lot in progress ends as it began. */
  boolean chosen(MappingPlan plan){
    int rows=Math.toIntExact(LotFeed.position(plan.source.at("/observed/rowCount")));
    long bytes=PublishedActivation.number(plan.execution.configuration(),"expectedSize");
    if(settings.enabled() && supportsGroups(plan) && rows<=settings.maxRows() && bytes<=settings.maxOriginalBytes())return true;
    if(rows>LotBulkSettings.SINGLE_ROWS)
      throw new RuntimePorts.GatewayFailure("ING_LOT_BULK_REQUIRED",AdapterSpi.ErrorClass.CONFIGURATION);
    return false;
  }

  // Human decisions on a local list read the rows from the single-delivery journal.
  static boolean supportsGroups(MappingPlan plan){
    return plan.fields.values().stream().noneMatch(l->l.has("codelist") && !l.at("/codelist/rule").isObject());
  }

  /**
   * What a lot keeps in memory from one step to the next. Losing it costs time and nothing else.
   * A failure, a wait, a withdrawal, the end of the lot or a new copy of its approved rows closes it.
   */
  private final class Work implements AutoCloseable {
    final JsonNode lot;
    final Object stamp;
    final LotBulkFile.Source source;
    final byte[] csv;
    LotBulkFile rows;
    Measure measure;
    byte[] outcome;
    LotBulkGroup ahead;
    long used;
    Work(JsonNode lot,Object stamp,LotBulkFile.Source source,byte[] csv){
      this.lot=lot;
      this.stamp=stamp;
      this.source=source;
      this.csv=csv;
    }
    LotBulkFile read(int from,boolean trace,java.util.function.IntPredicate wanted){
      return new LotBulkFile(source,csv,from,trace,wanted,pool,2*settings.workers());
    }
    /** Opening the file reads it whole and compares every row with the approval. */
    JsonNode judge(){
      try(var file=read(0,false,row->false)){return file.relations;}
    }
    void stopReading(){
      if(rows!=null)rows.close();
      rows=null;
      measure=null;
      ahead=null;
    }
    @Override public void close(){stopReading();}
  }
  private final class Measure {
    final LotQuality.Rows rows;
    final LotBulkItems items=new LotBulkItems();
    final ArrayNode groups=arr();
    LotBulkGroup open=new LotBulkGroup();
    Measure(LotBulkFile.Source source){rows=new LotQuality.Rows(source.plan().bundle,source.lot(),true,source.asset().get("version"));}
    void add(LotBulkFile.Row row){
      rows.add(row.trace());
      if(row.elements().isEmpty())return;
      if(!open.fits(row,settings.groupElements(),settings.groupBytes()))close();
      open.add(row);
      for(var element:row.elements())items.add(element.item());
    }
    void close(){
      if(!open.isEmpty())groups.add(open.declared());
      open=new LotBulkGroup();
    }
  }
  private record Measured(ObjectNode outcome,ObjectNode evidence,LotQuality.Evidence references,ArrayNode groups){}

  synchronized void release(String id){
    var work=works.remove(id);
    if(work!=null)work.close();
  }
  /** Only a new commit can move this lot. Its file goes away with it, unless a person can still resume it. */
  void closed(String id,JsonNode state){
    release(id);
    if(TRANSPORT.equals(state.path("transport").textValue()) && (state.path("finished").asBoolean() || state.has("revoked")))
      store.drop(state.required("lot"));
  }
  synchronized void releaseIdle(){
    long now=clock.millis();
    for(var id:List.copyOf(works.keySet()))if(now-works.get(id).used>=IDLE.toMillis())release(id);
  }

  private long now(){return clock.instant().getEpochSecond();}

  private Claim claim(String id,ObjectNode s){
    if(!TRANSPORT.equals(s.path("transport").textValue()) || LotRest.closed(s))return null;
    if(!CsvAdmission.completed(store,s.required("lot")))return null;
    long now=now();
    var jobs=s.required("jobs");
    for(var job:jobs)if(job.has("token") && job.path("due").asLong()>now)return null;
    for(var phase:Phase.values()){
      if(!(jobs.get(phase.job) instanceof ObjectNode job) || LotRetry.state(job,now)!=LotRetry.State.READY)continue;
      if(phase!=Phase.VERIFY && phase!=Phase.CLOSE && phase!=Phase.MANIFEST && !room(id))return null;
      if(phase==Phase.GROUPS && owner.availableGroups()<=0)return null;
      String token=UUID.randomUUID().toString();
      if(s.path("journalVersion").asInt()==2)job.put("codelistV1",true);
      if(s.path("codelistV2").asBoolean())job.put("codelistV2",true);
      if(s.has("csvVersion"))job.put("csvVersion",true);
      else job.put("csv",true);
      var warnings=new LotRetry.Warnings();
      warnings.claim(phase.job,job,token,now,LEASE,owner.exchangesEnabled());
      return new Claim(phase,token,now+LEASE,s.deepCopy(),warnings);
    }
    return null;
  }
  /** The lots with their file in memory are few. One of them leaves its place as soon as it waits. */
  private synchronized boolean room(String id){return works.containsKey(id) || works.size()<settings.maxOpen();}

  Tick step(String id){
    var taken=store.transition(id,s->claim(id,s));
    var c=taken.value();
    if(c==null)return Tick.IDLE;
    c.warnings.write();
    try(var deadline=ExchangeDeadline.enter(ExchangeDeadline.reservation(c.expiry,clock));
        var round=owner.begin(taken.before())){
      boolean exchange=owner.exchangesEnabled() && c.snapshot.path("jobs").path(c.phase.job).path("codelistV1").asBoolean();
      Step step;
      try{step=ExchangeScope.run(exchange,()->perform(id,c));}
      catch(RuntimeException failure){step=new Step(Step.NONE,Step.NONE,failure);}
      if(round!=null && step.receipts!=Step.NONE)round.consumed();
      var tick=Tick.YIELD;
      try{
        var saved=settle(id,c,step);
        c.warnings.write();
        tick=saved.value();
        if(round!=null && tick==Tick.CONTINUE)round.advance(saved.after());
        return tick;
      }finally{
        // Also when the result could not be saved: the next step starts from the journal.
        if(tick!=Tick.CONTINUE)release(id);
      }
    }
  }

  private LotJournal.Change<Tick> settle(String id,Claim c,Step step){
    var failure=step.failure;
    var lot=c.snapshot.required("lot");
    var verdict=failure==null?null:LotFailure.of(failure,()->owner.closure(lot));
    return store.transition(id,s->{
      var jobs=s.withObject("/jobs");
      // A replaced token cannot write. A withdrawal never erases what UDP has already acknowledged.
      if(!lot.equals(s.path("lot")) || !(jobs.get(c.phase.job) instanceof ObjectNode job)
          || !c.token.equals(job.path("token").textValue()) || job.has("stop"))return Tick.YIELD;
      long at=now();
      boolean late=at>=c.expiry,waited=job.has("reason");
      step.receipts.apply(s,job);
      if(s.has("revoked"))return Tick.YIELD;
      if(failure instanceof MappingDecisions.CsvDenial denial){
        if(late)return Tick.YIELD;
        denial.record(store,lot.required("scope"));
        denial.record(s);
      }
      job.remove("token");
      boolean received=job.has("receipt") || step.receipts!=Step.NONE;
      if(failure!=null || late && !received){
        var reason=failure==null?LotFailure.of(null):verdict;
        if(reason.definitive()){
          LotRetry.close(job,reason.reason(),at);
          describe(job,failure);
          LotRuntime.hold(s,failure instanceof MappingDecisions.CsvDenial?"VETO":reason.reason().name(),at);
        }else{
          if(received)LotRetry.progress(job);
          describe(job,failure);
          if(step.longest!=null && (reason.after()==null || step.longest.compareTo(reason.after())>0))
            reason=new LotFailure(reason.reason(),step.longest,reason.soon());
          c.warnings.pause(c.phase.job,job,reason,at);
        }
        owner.report(s);
        return Tick.YIELD;
      }
      step.then.apply(s,job);
      if(job.has("receipt"))LotRetry.progress(job);
      // The next slice of the same phase is a new operation: only consecutive failures spend a budget.
      else if(jobs.get(c.phase.job)==job && !job.has("stop"))jobs.putObject(c.phase.job);
      advance(s);
      if(waited || job.has("stop"))owner.report(s);
      // A blocked outcome has no phase after its deliveries.
      boolean over=jobs.valueStream().allMatch(j->j.has("receipt") || j.has("stop"));
      return over || job.has("stop")?Tick.YIELD:Tick.CONTINUE;
    });
  }
  /** A code, a line and a size. Never a value of the file. */
  private static void describe(ObjectNode job,RuntimeException failure){
    job.remove(List.of("errorCode","errorLine","errorRow","errorBytes"));
    switch(failure){
      case LotBulkGroup.TooLarge row -> job.put("errorCode",row.getMessage()).put("errorRow",row.row).put("errorBytes",row.bytes);
      case Refused refused -> job.put("errorCode",refused.code==null?"HTTP_"+refused.status:refused.code);
      case CsvKeys.Difference mismatch -> job.put("errorCode",LotFailure.Reason.CSV_APPROVAL_MISMATCH.name());
      case CsvVersion.Refused refused -> job.put("errorCode",refused.code);
      case CsvLocalKey.Refusal refused -> job.put("errorCode",refused.getMessage());
      case CsvPropertyConflict conflict -> job.put("errorCode",conflict.getMessage());
      case AdapterSpi.AdapterException f when f.errorLine()>0 -> job.put("errorCode",f.code()).put("errorLine",f.errorLine());
      case RuntimePorts.GatewayFailure f -> job.put("errorCode",f.safeCode());
      case null,default -> {}
    }
  }

  /** The first missing fact names the phase that follows. There is no other rule. */
  static void advance(ObjectNode s){
    var jobs=s.withObject("/jobs");
    if(!done(jobs,Phase.VERIFY))return;
    if(!done(jobs,Phase.ORIGINAL))return;
    if(!s.has("outcome")){
      done(jobs,Phase.MEASURE);
      return;
    }
    // Two independent deliveries. The groups wait for both.
    if(!done(jobs,Phase.UDP)&!done(jobs,Phase.ONBOARDING))return;
    if(!done(jobs,Phase.UDP) || !done(jobs,Phase.ONBOARDING))return;
    if(CsvSuccession.stop(s) || !"COMPLETE".equals(s.at("/outcome/status").textValue()))return;
    if(!s.required("groups").isEmpty()){
      if(!done(jobs,Phase.MANIFEST))return;
      if(!done(jobs,Phase.GROUPS))return;
    }
    if(done(jobs,Phase.CLOSE))s.put("finished",true);
  }
  private static boolean done(ObjectNode jobs,Phase phase){
    if(!jobs.has(phase.job))jobs.putObject(phase.job);
    return jobs.path(phase.job).has("receipt");
  }

  /** UDP does not know something that was already sent: it is sent again. At once the first time, then less and less often. */
  private void again(ObjectNode s,Phase phase,Duration after){
    var jobs=s.withObject("/jobs");
    jobs.remove(List.of(Phase.MANIFEST.job,Phase.GROUPS.job));
    int times=s.path("returns").asInt();
    s.put("returns",times+1);
    var job=jobs.putObject(phase.job);
    if(times==0 && after==null)return;
    LotRetry.pause(job,LotFailure.Reason.PENDING,now(),times==0?0:LotRetry.delay(times,null),after);
  }

  private Dispatch fence(Claim c){
    var lot=c.snapshot.required("lot");
    String id=LotJournal.partition(lot);
    return submit->store.update(id,live->{
      long at=now();
      if(!lot.equals(live.path("lot")) || LotRest.closed(live) || at+settings.requestSeconds()>=c.expiry
          || !c.token.equals(live.path("jobs").path(c.phase.job).path("token").textValue()))throw new Transient(null);
      submit.run();
      return null;
    });
  }

  private Step perform(String id,Claim c){
    var s=c.snapshot;
    var lot=s.required("lot");
    var grant=owner.grant(s);
    // A repeated request may follow one that had its effect, up to the promotion of the lot.
    boolean replay=s.path("jobs").path(c.phase.job).path("attempts").asInt()>1;
    if(s.has("outcome")){
      require(lot.equals(s.at("/outcome/lot")));
      if(replay && c.phase!=Phase.CLOSE)owner.promoted(s);
    }
    owner.authorize(lot,LotRuntime.READ);
    try{
      return switch(c.phase){
        case VERIFY -> verify(lot,grant);
        case ORIGINAL -> {
          var work=work(id,c,grant);
          // UDP keeps the original for good. A file whose keys do not give the approved rows must not get there, as in
          // the single delivery, where nothing leaves before the whole file is judged.
          var relations=work.judge();
          var receipt=owner.send(lot,LotBulkContract.original(lot,work.csv),fence(c)).get();
          yield Step.receipt((state,job)->{
            // Every payload names the original: with another reference it would not be the declared one.
            if(state.has("original") && !str(receipt,"objectRef").equals(state.at("/original/ref").textValue()))
              throw new IllegalStateException("ING_LOT_ORIGINAL_DIFFERS");
            state.putObject("original").put("ref",str(receipt,"objectRef")).put("part",1)
                .put("contentHash",str(receipt,"contentHash")).set("bytes",receipt.required("bytes"));
            if(relations!=null)state.set("csvRelations",relations);
            job.put("receipt",str(receipt,"objectRef"));
          });
        }
        case MEASURE -> {
          var work=work(id,c,grant);
          var measured=measure(work,lot);
          if(measured==null)yield Step.AGAIN;
          if(!measured.groups.isEmpty() && "COMPLETE".equals(str(measured.outcome,"status"))){
            var common=LotBulkContract.common(lot,work.source.position());
            try{
              LotBulkContract.manifest(lot,common,s.required("original"),measured.groups,str(measured.outcome,"outcomeHash"));
            }catch(Refused refused){
              if(refused.status!=413)throw refused;
              throw new RuntimePorts.GatewayFailure("ING_LOT_MANIFEST_TOO_LARGE",AdapterSpi.ErrorClass.CONFIGURATION);
            }
          }
          yield Step.then((state,job)->{
            state.set("evidence",measured.evidence);
            state.set("references",JSON.valueToTree(measured.references));
            state.set("outcome",summary(measured.outcome));
            state.set("groups",measured.groups);
            job.put("receipt",str(measured.outcome,"outcomeHash"));
          });
        }
        case UDP -> outcome(id,c,grant,Route.UDP);
        case ONBOARDING -> outcome(id,c,grant,Route.ONBOARDING);
        case MANIFEST -> {
          var plan=plan(s);
          var common=LotBulkContract.common(lot,MappingInput.position(lot,plan,plan.execution,str(s,"acquiredAt")));
          var request=LotBulkContract.manifest(lot,common,s.required("original"),s.required("groups"),
              str(s.required("outcome"),"outcomeHash"));
          var receipt=owner.send(lot,request,fence(c)).get();
          yield Step.receipt((state,job)->job.put("receipt",str(receipt,"manifestHash")));
        }
        case GROUPS -> groups(id,c,grant);
        case CLOSE -> {
          // UDP may still show the previous lot: promotion is its own work. Any other head is refused here.
          boolean quarantined=s.required("groups").valueStream().anyMatch(g->g.has("rejected"));
          if(!owner.promoted(s) && (s.has("csvVersion") || quarantined))throw new Transient(null);
          long accounted=0;
          for(var group:s.required("groups")){
            require(group.has("receipt"));
            int refused=group.path("quarantine").size();
            require(group.path("rejected").asInt()==refused);
            long count=group.required("elements").longValue();
            require(group.path("received").asLong(count)+refused==count);
            accounted+=count;
          }
          require(accounted==s.at("/outcome/handoffCount").longValue());
          owner.authorize(lot,LotRuntime.WRITE);
          yield Step.then((state,job)->job.put("receipt",str(state.required("outcome"),"outcomeHash")));
        }
      };
    }catch(Refused refused){
      var way=recover(s,refused,-1,null,refused.after);
      if(way==null)throw refused;
      return Step.then(way);
    }
  }

  private Step verify(JsonNode lot,JsonNode grant){
    var plan=owner.verify(lot);
    require(plan.csv && plan.bundle.required("bundleHash").equals(lot.required("bundleHash"))
        && plan.bundle.required("scope").equals(lot.required("scope"))
        && plan.bundle.at("/model/revision").equals(lot.required("revision")));
    for(String capability:List.of(LotRuntime.WRITE,LotRuntime.UDP_WRITE,LotRuntime.ONBOARDING_WRITE))owner.authorize(lot,capability);
    String at=clock.instant().toString();
    return Step.then((state,job)->{
      if(plan.controlled)state.put("journalVersion",2);
      if(plan.v2)state.put("codelistV2",true);
      state.set("bundle",plan.bundle);
      state.set("csvLabels",MappingInput.position(lot,plan,plan.execution,at).required("labels"));
      state.put("run",str(lot,"ingestionRunId")).put("vertical",false).put("acquiredAt",at);
      state.set("fileProof",grant.required("fileProof"));
      job.put("receipt",str(plan.bundle,"bundleHash"));
    });
  }
  private MappingPlan plan(JsonNode state){
    var plan=owner.verify(state.required("lot"));
    require(plan.csv && plan.bundle.equals(state.required("bundle")));
    return plan;
  }

  /** The publication is resolved again at every step, whatever is in memory. */
  private Work work(String id,Claim c,JsonNode grant){
    var s=c.snapshot;
    var lot=s.required("lot");
    var plan=plan(s);
    require(grant.required("fileProof").equals(s.required("fileProof")));
    var stamp=owner.stamp(grant);
    String reference=s.at("/original/ref").asText("");
    synchronized(this){
      var known=works.get(id);
      if(known!=null && known.lot.equals(lot) && Objects.equals(known.stamp,stamp)
          && known.source.reference().equals(reference)){
        known.used=clock.millis();
        return known;
      }
    }
    var position=MappingInput.position(lot,plan,plan.execution,str(s,"acquiredAt"));
    if(plan.access.csvV1)plan.access.handoff(plan,position.required("labels"));
    var source=new LotBulkFile.Source(lot,plan,position,owner.asset(grant),MappingInput.listChanges(grant),reference);
    byte[] csv;
    synchronized(this){
      var known=works.get(id);
      csv=known!=null && known.lot.equals(lot)?known.csv:null;
    }
    String hash=str(plan.source.at("/observed"),"fileHash");
    if(csv==null)csv=store.kept(id,hash);
    if(csv==null){
      csv=owner.file(s,plan,fence(c));
      ExecutionGatewayClient.verifyCsv(csv,Math.toIntExact(PublishedActivation.number(plan.execution.configuration(),"expectedSize")),hash);
      store.keep(lot,csv);
    }
    var work=new Work(lot,stamp,source,csv);
    work.used=clock.millis();
    synchronized(this){
      release(id);
      works.put(id,work);
    }
    return work;
  }

  /** Null when the time of this step is over. */
  private Measured measure(Work work,JsonNode lot){
    if(work.measure==null){
      work.stopReading();
      work.measure=new Measure(work.source);
      work.rows=work.read(0,true,row->true);
    }
    var m=work.measure;
    long end=clock.millis()+SLICE.toMillis();
    for(int n=1;;n++){
      var row=work.rows.next();
      if(row==null)break;
      m.add(row);
      // As in the single delivery, nothing is read after a blocked row.
      if(row.trace().has("block"))break;
      if(n%CLOCK_ROWS==0 && clock.millis()>=end)return null;
    }
    m.close();
    // Each value of a column with a codelist is listed, in about a hundred bytes. Check before building the outcome.
    if(m.rows.listed()*100>settings.maxOutcomeBytes())throw LotForecast.outcomeTooLarge();
    var refs=owner.evidence(lot);
    var proof=obj();
    var outcome=m.rows.finish(m.items.size(),m.items.hash(),refs,proof);
    byte[] body=canonical(outcome);
    if(body.length>settings.maxOutcomeBytes())throw LotForecast.outcomeTooLarge();
    work.stopReading();
    work.outcome=body;
    return new Measured(outcome,proof,refs,m.groups);
  }
  private static ObjectNode summary(ObjectNode outcome){
    var summary=shallow(outcome);
    summary.remove("measures");
    return summary;
  }

  private Step outcome(String id,Claim c,JsonNode grant,Route route){
    var s=c.snapshot;
    var lot=s.required("lot");
    String hash=str(s.required("outcome"),"outcomeHash");
    byte[] body;
    Work known;
    synchronized(this){known=works.get(id);}
    if(known!=null && known.lot.equals(lot) && known.outcome!=null){
      plan(s);
      body=known.outcome;
    }else{
      var work=work(id,c,grant);
      var measured=measure(work,lot);
      if(measured==null)return Step.AGAIN;
      same(hash.equals(str(measured.outcome,"outcomeHash")));
      body=work.outcome;
    }
    var receipt=owner.send(lot,LotBulkContract.outcome(route,body,hash),fence(c)).get();
    return Step.receipt((state,job)->job.put("receipt",str(receipt,"receiptRef")));
  }
  /** The file cannot have changed: this version does not convert it as the one that declared the lot. */
  private static void same(boolean equal){
    if(!equal)throw new CsvKeys.Difference();
  }

  private Step groups(String id,Claim c,JsonNode grant){
    var s=c.snapshot;
    var lot=s.required("lot");
    var groups=s.required("groups");
    var missing=new ArrayList<Integer>();
    var ranges=new TreeMap<Integer,Integer>();
    for(int i=0;i<groups.size();i++)if(!groups.get(i).has("receipt")){
      missing.add(i);
      ranges.put(groups.get(i).required("firstRow").intValue(),groups.get(i).required("lastRow").intValue());
    }
    if(missing.isEmpty())return Step.then((state,job)->conclude(state,job));
    var work=work(id,c,grant);
    if(work.rows==null || work.measure!=null){
      work.stopReading();
      work.rows=work.read(ranges.firstKey(),false,row->{
        var range=ranges.floorEntry(row);
        return range!=null && row<=range.getValue();
      });
    }
    work.outcome=null;
    var results=new LotBlock(missing.size(),settings.inFlight(),SLICE).run(missing.size(),clock::millis,n->{
      var declared=groups.get(missing.get(n));
      String hash=str(declared,"itemsHash");
      if(work.ahead==null)work.ahead=compose(work.rows,declared);
      // Same key, same bytes, also when another process sent it before.
      var request=LotBulkContract.group(lot,hash,work.ahead);
      var reply=owner.send(lot,request,fence(c));
      work.ahead=null;
      return reply;
    },failure->true);
    Commit receipts=(state,job)->{
      var saved=state.withArray("groups");
      for(int n=0;n<results.size();n++){
        var receipt=results.get(n).value();
        if(receipt==null)continue;
        var group=(ObjectNode)saved.required(missing.get(n));
        group.put("receipt",str(receipt,"receiptRef")).set("received",receipt.required("received"));
        group.set("duplicate",receipt.required("duplicate"));
        var rejected=receipt.required("rejected");
        if(!rejected.isEmpty()){
          group.put("rejected",rejected.size()).set("quarantine",rejected);
          group.set("rejectionPolicy",receipt.required("rejectionPolicy"));
        }
      }
      state.remove("returns");
    };
    if(results.stream().allMatch(r->r.value()==null))receipts=Step.NONE;
    // Among the answers in flight the most serious decides. The others are asked again.
    RuntimeException failure=null;
    int at=-1;
    Duration longest=null;
    for(int n=0;n<results.size();n++){
      var one=results.get(n).failure();
      if(one==null)continue;
      var delay=LotFailure.of(one).after();
      if(delay!=null && (longest==null || delay.compareTo(longest)>0))longest=delay;
      if(failure==null || rank(one)<rank(failure) || rank(one)==rank(failure) && after(one)>after(failure)){
        failure=one;
        at=missing.get(n);
      }
    }
    if(failure==null)return new Step(receipts,(state,job)->conclude(state,job),null);
    work.stopReading();
    try{
      var way=failure instanceof Refused refused?recover(s,refused,at,work,longest):null;
      return new Step(receipts,way==null?Step.NONE:way,way==null?failure:null,longest);
    }catch(RuntimeException unresolved){return new Step(receipts,Step.NONE,unresolved,longest);}
  }
  private static int rank(RuntimeException failure){
    if(!(failure instanceof Refused r)){
      var reason=LotFailure.of(failure).reason();
      return reason.definitive?0:reason.administrative()?4:5;
    }
    return switch(r.action){
      case STOP -> 0;
      case AS_SINGLE -> 1;
      case READ_STATE -> 2;
      case SPLIT,SEND_ORIGINAL,SEND_OUTCOME,SEND_MANIFEST -> 3;
      case PERMISSION,WAIT_RELEASE -> 4;
      case RETRY_SAME -> 5;
    };
  }
  private static long after(RuntimeException failure){
    var after=LotFailure.of(failure).after();
    return after==null?0:after.toSeconds();
  }
  private static LotBulkGroup compose(LotBulkFile rows,JsonNode declared){
    var group=new LotBulkGroup();
    int last=declared.required("lastRow").intValue();
    while(group.isEmpty() || group.last()<last){
      var row=rows.next();
      same(row!=null && row.ordinal()<=last);
      if(!row.elements().isEmpty())group.add(row);
    }
    var found=group.declared();
    same(found.properties().stream().allMatch(e->e.getValue().equals(declared.get(e.getKey()))));
    return group;
  }
  /** Quarantine and receipt are one fenced journal transition. UDP alone can confirm publication. */
  private void conclude(ObjectNode state,ObjectNode job){
    for(var group:state.required("groups"))if(!group.has("receipt"))return;
    job.put("receipt","RECEIVED");
  }

  /** What to do when the answer is not simply to wait. Null: it is. */
  private Commit recover(JsonNode s,Refused refused,int index,Work work,Duration after){
    return switch(refused.action){
      case SEND_ORIGINAL -> (state,job)->again(state,Phase.ORIGINAL,after);
      case SEND_OUTCOME -> (state,job)->again(state,Phase.UDP,after);
      case SEND_MANIFEST -> (state,job)->again(state,Phase.MANIFEST,after);
      case SPLIT -> {
        var declared=s.required("groups").required(index);
        List<LotBulkGroup> halves;
        // Once indivisible, dropping the row would change the approved manifest.
        try(var rows=work.read(declared.required("firstRow").intValue(),false,row->row<=declared.required("lastRow").intValue())){
          halves=compose(rows,declared).halves();
        }
        yield (state,job)->{
          var groups=state.withArray("groups");
          require(groups.required(index).required("itemsHash").equals(declared.required("itemsHash")));
          groups.set(index,halves.getFirst().declared());
          groups.insert(index+1,halves.getLast().declared());
          state.remove("returns");
          again(state,Phase.MANIFEST,after);
        };
      }
      case READ_STATE -> {
        // A promoted lot can include quarantines. Obtain every missing receipt by key.
        if(!owner.promoted(s) || index>=0)yield null;
        yield (state,job)->job.put("receipt","PROMOTED");
      }
      default -> null;
    };
  }
}
