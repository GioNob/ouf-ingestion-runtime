package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;
import org.slf4j.*;

/** One finite operation, or one block of effects, per tick. Acquisition progress is distinct from the committed prefix. */
final class LotRuntime {
  static final String READ="ouf.onboarding.configuration.read", WRITE="udp.candidate.write";
  static final String HANDOFF="/api/internal/v1/udp/lot-handoffs";
  static final String UDP="/api/internal/v1/udp/lot-outcomes";
  static final String ONBOARDING="/api/internal/v1/onboarding/lot-outcomes";
  static final String FEED="/api/internal/v1/handoff-outcomes";
  static final String UDP_WRITE="ouf.udp.lot-outcome.write", ONBOARDING_WRITE="ouf.onboarding.lot-outcome.write";
  record Input(byte[] original, String schemaHash, boolean baseVerified, Map<String,String> listChanges) {}
  record Page(List<Input> records,String next,boolean closed,JsonNode position){
    Page(List<Input> records,String next,boolean closed){this(records,next,closed,obj());}
  }
  record Renewal(String actor,String reason,String decisionRef,int attempts,int seconds,int expectedSession){}
  @FunctionalInterface interface HumanGrant {
    void verify(JsonNode lot,String operation,Renewal renewal);
  }
  /** Synchronous entry into sendAsync only. Never wait for the response inside the fence. */
  @FunctionalInterface interface Dispatch {
    Dispatch DIRECT=Runnable::run;
    void start(Runnable submit);
  }
  /** Effects sharing one grant. Starting sends the request through its fence, the supplier waits for the reply. */
  @FunctionalInterface interface Raw {
    Supplier<LotHandoff.Native> start(int ordinal,ObjectNode row,JsonNode contribution,Dispatch dispatch);
  }
  @FunctionalInterface interface Handoffs {
    Supplier<JsonNode> start(JsonNode document,String key,String fileHash,Dispatch dispatch);
  }
  /** Only authenticated installation adapters may implement this interface. No ambient defaults. */
  interface Owner {
    default Raw raw(JsonNode lot){
      return (ordinal,row,contribution,dispatch)->{
        var written=metadata(lot,ordinal,row,contribution,dispatch);
        return ()->written;
      };
    }
    default Handoffs handoffs(JsonNode lot){
      return (document,key,fileHash,dispatch)->{
        var acknowledged=send(HANDOFF,document,key,fileHash,dispatch);
        return ()->acknowledged;
      };
    }
    /** Requests of that kind that can start now. With none, nothing is claimed and no owner is asked. */
    default int available(boolean raw){return Integer.MAX_VALUE;}
    /** The outcome that the services of this installation accept. */
    default int maxOutcomeBytes(){return LotBulkSettings.SINGLE_BYTES;}
    /** Before the first page of a file: refuses a lot that could not end, when nothing has been written yet. */
    default void forecast(JsonNode state,MappingPlan plan,Dispatch dispatch){}
    default boolean localReplica(JsonNode lot){return true;}
    default MappingDecisions.Round begin(String head){return null;}
    default LotJournal.Change<Tick> periodicCommit(Supplier<LotJournal.Change<Tick>> write){return write.get();}
    void authorize(JsonNode lot,String capability);
    MappingPlan verify(JsonNode lot);
    Page read(JsonNode lot,MappingPlan plan,String after,Dispatch dispatch);
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,Dispatch dispatch);
    LotQuality.Evidence evidence(JsonNode lot);
    JsonNode send(String route,JsonNode document,String key,String fileHash,Dispatch dispatch);
    JsonNode outcomes(JsonNode lot,String after);
    JsonNode conclusions(JsonNode lot,String id);
    default void verifyJournal(JsonNode state,PeriodicGeneration assigned){require(assigned==null);}
    /** The same proof for a state read at that head. It may start from what is already proven of that head. */
    default void verifyJournal(JsonNode state,PeriodicGeneration assigned,String head){verifyJournal(state,assigned);}
    /** A commit of this process moved the journal from one head to the other. */
    default void committed(String id,String before,String after){}
    default void lease(JsonNode lot){}
    default long basePage(JsonNode lot){return 0;}
    /** Recorded facts only: a refusal by a person, a withdrawal or the end of the mandate. Null while the lot is valid. */
    default boolean exchangesEnabled(){return false;}
    /** A new lot of an API is downloaded in full, and the source left alone, before its first record is prepared (D-154). */
    default boolean wholeCopy(){return false;}
    /** The free bytes without which a download does not begin. */
    default long copySpace(){return 0;}
    default LotFailure.Reason closure(JsonNode lot){return null;}
    /** What a person must see: a stop, a wait with its reason, or the return to work. Never fails. */
    default void report(JsonNode state){}
    void checkpoint(JsonNode state,String proof);

  }
  static final class Transient extends RuntimeException {
    final Duration after;
    Transient(Duration after){this(after,null);}
    Transient(Duration after,RuntimeException cause){this(after,cause,0);}
    /** The HTTP status of the answer, or zero. */
    final int status;
    Transient(Duration after,RuntimeException cause,int status){
      super("ING_LOT_TRANSIENT",cause);
      this.after=after;
      this.status=status;
    }
  }
  // A verified CSV handoff 202 has no receipt body. Keep it out of the gateway failure path.
  static final class Announced extends RuntimeException {
    final Duration after;
    Announced(Duration after){super(null,null,false,false);this.after=after;}
  }
  private static final Logger LOG=LoggerFactory.getLogger(LotRuntime.class);
  private final LotJournal store;
  private final Owner owner;
  private final Clock clock;
  private final boolean enabled,vertical;
  private final LotBlock block;

  LotRuntime(LotJournal store,Owner owner,Clock clock,boolean enabled,boolean vertical){
    this(store,owner,clock,enabled,vertical,LotBlock.SINGLE);
  }
  LotRuntime(LotJournal store,Owner owner,Clock clock,boolean enabled,boolean vertical,LotBlock block){
    this.store=store;this.owner=owner;this.clock=clock;this.enabled=enabled;this.vertical=vertical;this.block=block;
  }
  /** Called only by the explicit activation owner. No run or ITEMS at discovery. */
  void activate(JsonNode lot){
    require(enabled);
    CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lot",lot);
    owner.authorize(lot,READ);
    activateAuthorized(lot,null,null,false,()->{});
  }
  void activatePeriodic(JsonNode grant,Runnable consume){
    activateAuthorized(grant.required("lot"),grant,null,false,consume);
  }
  void activateCsv(CsvPublication csv,JsonNode grant,Runnable consume){activateCsv(csv,grant,false,consume);}
  /** A bulk lot has no rows and no handoffs in its journal. LotBulkRuntime carries it on. */
  void activateCsv(CsvPublication csv,JsonNode grant,boolean bulk,Runnable consume){
    activateAuthorized(grant.required("lot"),grant,csv,bulk,consume);
  }
  private void activateAuthorized(JsonNode lot,JsonNode grant,CsvPublication csv,boolean bulk,Runnable consume){
    boolean periodic=grant!=null && csv==null;
    require(enabled && (!periodic || vertical));
    String id=LotJournal.partition(lot);
    store.update(id,s->{
      if(s.path("lot").equals(lot)){
        require(periodic==s.path("periodic").booleanValue());
        if(csv!=null)require(h(grant).equals(str(s,"csvGrantHash")));
        if(periodic)PeriodicGeneration.journal(s).bind(s,grant);
        return null;
      }
      if(csv!=null){
        CsvSuccession.check(store,csv,grant,s);
        if(csv.versioned())store.csvSource(lot,!s.has("lot"),true);
      }
      var assigned=periodic?PeriodicGeneration.next(grant,s):null;
      store.requireUnused(lot);
      if(s.has("lot")){
        require(periodic==s.path("periodic").booleanValue() && s.path("finished").asBoolean()
            && (!s.has("revoked") || CsvSuccession.released(s))
            && !str(s.path("lot"),"lotId").equals(str(lot,"lotId"))
            && lot.path("sequenceNo").longValue()==s.at("/lot/sequenceNo").longValue()
                +(csv!=null && csv.versioned() && s.has("csvStopped")?0:1));
        String priorSnapshot=periodic?str(s.at("/pages/0/position/snapshot"),"snapshotId"):null;
        store.archive(s,lot);
        s.removeAll();
        if(periodic)s.put("priorSnapshot",priorSnapshot);
      }
      else require(lot.path("sequenceNo").longValue()==1);
      consume.run();
      s.set("lot",lot.deepCopy());
      if(csv!=null)s.put("csvGrantHash",h(grant));
      if(csv!=null && csv.versioned()){
        s.set("csvBase",grant.required("base"));
        for(String name:List.of("csvVersion","csvHeader","csvAssetHash"))s.set(name,csv.binding().required(name));
      }
      if(periodic){
        s.put("periodic",true).put("scopeId",assigned.scopeId().toString())
            .put("snapshotGeneration",assigned.generation()).put("basePage",assigned.basePage()).put("grantHash",h(grant));
        begin(s);
      }
      var verify=s.putObject("jobs").putObject("verify");
      if(grant!=null && grant.has("extensions")){
        verify.put("codelistV1",true);
        if(CodelistV2Exchange.selected(grant))s.put("codelistV2",true);
      }
      if(bulk){
        s.put("transport",LotBulkRuntime.TRANSPORT);
        return null;
      }
      s.putArray("rows");
      s.putArray("handoffs");
      s.put("prefix",0).put("after",0);
      s.putArray("pages");
      return null;
    });
    if(csv!=null && csv.versioned())store.csvOrigin(lot);
  }
  void revoke(JsonNode lot){
    store.always(LotJournal.partition(lot),s->{
      require(s.path("lot").equals(lot));
      s.put("revoked",true);
      s.remove("denial");
      withdrawCopy(s);
      if(s.path("periodic").asBoolean() && !s.path("finished").asBoolean()){
        s.put("blockedAt",now());
        owner.report(s);
      }
      if(s.has("csvGrantHash") && !s.path("finished").asBoolean()){
        hold(s,"REVOKED",now());
        owner.report(s);
      }
      return null;
    });
  }
  /** Still has source data that a withdrawal must remove. A finished lot keeps its rows as evidence. */
  static boolean withdrawable(JsonNode s){
    return wholeReading(s) && !s.has("revoked") && !s.path("finished").asBoolean();
  }
  /** Nothing leaves before the last page: the journal holds the whole reading, with the copy enabled or not. */
  static boolean wholeReading(JsonNode s){return s.has("copy") || s.path("periodic").asBoolean();}
  /**
   * For a lot at rest, stopped or waiting for any reason: it performs no operation that could find the withdrawal.
   * Asks the owners, and removes the data only for a recorded withdrawal. No job is reopened. True when removed.
   */
  boolean withdrawal(JsonNode lot){
    if(!enabled || !withdrawn(lot))return false;
    String id=LotJournal.partition(lot);
    var removed=store.always(id,s->{
      if(!lot.equals(s.path("lot")) || !withdrawable(s))return false;
      // Another replica is at work: its result finds the withdrawal, or its lease ends.
      for(var job:s.path("jobs"))if(job.has("token") && job.path("due").asLong()>now())return false;
      withdrawCopy(s);
      owner.report(s);
      return true;
    });
    owner.committed(id,removed.before(),removed.after());
    return removed.value();
  }
  private boolean withdrawn(JsonNode lot){
    if(owner.closure(lot)==LotFailure.Reason.REVOKED)return true;
    // A live veto is recorded while it is read. Any other failure proves nothing about the mandate.
    try{owner.authorize(lot,READ);}
    catch(RuntimeException unproved){LOG.debug("ING_LOT_WITHDRAWAL_UNPROVED");}
    return owner.closure(lot)==LotFailure.Reason.REVOKED;
  }
  private void withdrawCopy(ObjectNode s){
    if(!s.has("copy") && !(s.path("periodic").asBoolean() && !s.path("finished").asBoolean()))return;
    if(s.path("periodic").asBoolean())s.put("blockedAt",now());
    s.put("revoked",true);
    s.withObject(s.has("copy")?"/copy":"/reading").put("state","WITHDRAWN");
    LotRows.interrupt(s,"WITHDRAWN",true);
    s.putArray("handoffs");
    // Distinct values and the continuation token also belong to the source. Keep jobs, keys,
    // acknowledgements, outcome hashes and the prefix for reconciliation.
    for(var proof:s.path("evidence"))if(proof instanceof ObjectNode field)field.remove("distinct");
    s.remove("cursor");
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
      require(LotRetry.spent(job) && !job.has("receipt")
          && job.path("session").asInt()==request.expectedSession);
      var sessions=s.withArray("sessions");
      for(var entry:sessions)require(!request.decisionRef.equals(entry.at("/grant/decisionRef").textValue()));
      var history=sessions.addObject().put("operation",operation);
      history.set("previous",job.deepCopy());
      history.set("grant",JSON.valueToTree(request));
      LotRetry.initialize(job);
      job.put("cumulative",job.path("cumulative").asLong()+job.path("attempts").asLong())
          .put("session",request.expectedSession+1).put("maxAttempts",request.attempts)
          .put("seconds",request.seconds).put("attempts",0).put("start",now()).put("due",Math.max(now(),job.path("notBefore").asLong()));
      LotRetry.renew(job);
      return null;
    });
  }
  // Handoffs are claimed together under one token. The jobs as they were return to the ones that never started.
  private record Claim(String name,String token,long tokenExpiry,ObjectNode snapshot,Map<String,ObjectNode> items,int room,
                       LotRetry.Warnings warnings){}
  private long now(){return clock.instant().getEpochSecond();}
  private static boolean outcomeDelivered(JsonNode jobs){
    return jobs.path("udp").has("receipt") && jobs.path("onboarding").has("receipt");
  }
  static boolean closingCsv(JsonNode state){
    var jobs=state.required("jobs");
    if(!jobs.path("recheck").has("token") || !"COMPLETE".equals(state.at("/outcome/status").textValue())
        || !outcomeDelivered(jobs))return false;
    for(int i=0;i<state.required("handoffs").size();i++)if(!jobs.path("item-"+i).has("receipt"))return false;
    return true;
  }
  private Claim claim(ObjectNode s){
    if(s.isEmpty() || s.path("finished").asBoolean())return null;
    reopen(s);
    if(s.has("revoked") || s.has("hold") || s.has("reconciliationRequired"))return null;
    // Check the actual lot under its partition lock, even if polling observed its predecessor.
    if(s.has("csvGrantHash") && !CsvAdmission.completed(store,s.required("lot")))return null;
    var now=now();
    if(s.at("/full/due").asLong()>now)return null;
    var jobs=s.path("jobs");
    for(var job:jobs)if(job.has("token") && job.path("due").asLong()>now)return null;
    var order=new ArrayList<String>();
    // A saved CSV receipt survives a crash or a veto. Only its pending authority
    // check may run until the next step is admitted, including final closure.
    if(jobs.has("recheck"))order.add("recheck");
    else {
      for(String name:List.of("verify","read","prepare","measure","udp","onboarding","feed","checkpoint"))if(jobs.has(name))order.add(name);
      // CSV items exist from RAW preparation, even while measurement or delivery is paused.
      if(!s.has("csvGrantHash"))
        jobs.fieldNames().forEachRemaining(k->{if(k.startsWith("item-"))order.add(k);});
      else if(s.has("outcome") && outcomeDelivered(jobs)
          && (!s.has("csvVersion") || "COMPLETE".equals(s.at("/outcome/status").textValue())))CsvDelivery.order(s,order,now);
    }
    String token=UUID.randomUUID().toString();
    var items=new LinkedHashMap<String,ObjectNode>();
    var warnings=new LotRetry.Warnings();
    int room=0;
    for(String name:order){
      var job=(ObjectNode)jobs.get(name);
      if(LotRetry.state(job,now)!=LotRetry.State.READY)continue;
      if(items.isEmpty() && s.path("periodic").asBoolean() && !owner.localReplica(s.required("lot")))return null;
      boolean item=name.startsWith("item-");
      if(!item){
        if("prepare".equals(name) && nextPart(s)!=null && (room=owner.available(true))<=0)continue;
        claim(s,name,job,token,now,warnings);
        return new Claim(name,token,now+LEASE,s.deepCopy(),Map.of(),room,warnings);
      }
      if(items.isEmpty())room=Math.min(block.effects(),owner.available(false));
      if(room<=0)return null;
      items.put(name,job.deepCopy());
      claim(s,name,job,token,now,warnings);
      if(items.size()==room)break;
    }
    return items.isEmpty()?null:new Claim(items.keySet().iterator().next(),token,now+LEASE,s.deepCopy(),items,room,warnings);
  }
  private void claim(ObjectNode s,String name,ObjectNode job,String token,long now,LotRetry.Warnings warnings){
    if(s.path("journalVersion").asInt()==2)job.put("codelistV1",true);
    if(s.path("codelistV2").asBoolean())job.put("codelistV2",true);
    if(s.path("periodic").asBoolean())job.put("periodic",true);
    if(s.has("csvVersion"))job.put("csvVersion",true);
    else if(s.has("csvGrantHash"))job.put("csv",true);
    // Classifying a received page continues the same source attempt under a fresh fence.
    if("read".equals(name) && job.remove("received")!=null){
      require(s.has("incoming"));
      job.put("token",token).put("due",now+LEASE);
      return;
    }
    // A wait clears the token. A crash leaves it alongside the last reason until this claim replaces it.
    if("read".equals(name) && s.path("periodic").asBoolean() && !s.has("incoming") && s.path("pages").isEmpty()
        && job.has("reason") && !job.has("token"))begin(s);
    warnings.claim(name,job,token,now,LEASE,owner.exchangesEnabled());
  }
  /** The instant of the reading that is delivered: every page carries it, and a resumed reading keeps it. */
  private void begin(ObjectNode s){s.put("acquiredAt",clock.instant().toString());}
  private static final int LEASE=90;
  // The previous version stopped a CSV lot for an expired token, a service 403 or a closed connection, and
  // did not record which. Ask once more: no effect precedes the live decision of both owners, so a real
  // refusal closes the lot again. An explicit revocation has no denial and is never reopened.
  private void reopen(ObjectNode s){
    boolean old=false;
    for(var job:s.path("jobs"))old|=LotRetry.stoppedByPredecessor((ObjectNode)job);
    if(s.has("revoked")){
      if(!s.has("csvGrantHash") || !MappingDecisions.CsvDenial.reopen(s))return;
      old=true;
    }
    if(old && s.has("csvGrantHash"))MappingDecisions.CsvDenial.reopen(store,s.at("/lot/scope"));
    if(!old)return;
    s.remove("reconciliationRequired");
    for(var job:s.path("jobs"))LotRetry.reopen((ObjectNode)job,now());
  }
  private static boolean current(ObjectNode s,Claim c,String name){
    return !s.has("revoked") && !s.path("jobs").path(name).has("stop") && c.token.equals(s.path("jobs").path(name).path("token").asText());
  }
  private interface Commit {void apply(ObjectNode s,ObjectNode job);}
  private interface Receipt extends Commit {}
  /** What happened to each claimed handoff, in order. The missing tail never left this process. */
  private record Deliveries(List<LotBlock.Result<Commit>> results,List<LotFailure> verdicts) implements Commit {
    public void apply(ObjectNode s,ObjectNode job){throw new IllegalStateException();}
    boolean received(){return results.stream().anyMatch(r->r.value() instanceof Receipt);}
  }
  enum Tick { IDLE, YIELD, CONTINUE }
  boolean tick(String id){return step(id)!=Tick.IDLE;}
  Tick step(String id){return tick(id,null,null);}
  @FunctionalInterface interface CheckpointVerifier {
    // Empty only for a proven RUNNING slot. A normal, enabled claim must do the write.
    Optional<java.util.function.Consumer<Runnable>> verify(JsonNode state,String proof);
  }
  void reconcileCheckpoint(JsonNode lot,CheckpointVerifier verify){
    tick(LotJournal.partition(lot),lot,verify);
  }
  private Tick tick(String id,JsonNode lot,CheckpointVerifier verify){
    if(!enabled)return Tick.IDLE;
    var transition=store.always(id,s->{
      if(verify!=null)require(s.path("periodic").booleanValue() && lot.equals(s.path("lot")));
      var claim=claim(s);
      if(verify!=null && claim!=null)require("checkpoint".equals(claim.name));
      return claim;
    });
    owner.committed(id,transition.before(),transition.after());
    var c=transition.value();
    if(c==null)return Tick.IDLE;
    c.warnings.write();
    try(var deadline=ExchangeDeadline.enter(ExchangeDeadline.reservation(c.tokenExpiry,clock));
        var attempt=c.snapshot.path("periodic").asBoolean()?new PeriodicAttempt():null;
        var round=owner.begin(transition.before())){
      boolean exchange=owner.exchangesEnabled() && c.snapshot.path("jobs").path(c.name).path("codelistV1").asBoolean();
      return ExchangeScope.run(exchange,()->execute(id,c,transition.after(),verify,round));
    }
  }
  private Tick execute(String id,Claim c,String head,CheckpointVerifier verify,MappingDecisions.Round round){
    Commit result=null;
    RuntimeException error=null;
    boolean checkingJournal=true;
    try{
      var state=c.snapshot;
      boolean periodic=state.path("periodic").booleanValue();
      require(periodic || !state.has("grantHash") && !state.has("snapshotGeneration")
          && !state.has("scopeId") && !state.has("basePage"));
      var assigned=periodic?PeriodicGeneration.journal(state):null;
      if(state.has("csvGrantHash") && state.has("outcome")){
        var outcome=state.required("outcome");
        require(state.path("closed").booleanValue() && state.at("/jobs/read").has("receipt")
            && state.at("/jobs/prepare").has("receipt") && outcome.required("lot").equals(state.required("lot"))
            && outcome.required("outcomeHash").equals(state.at("/jobs/measure/receipt"))
            && h(without(outcome,"outcomeHash")).equals(str(outcome,"outcomeHash")));
      }
      if(verify==null)owner.verifyJournal(state,assigned,head);
      checkingJournal=false;
      if(verify!=null){
        String proof=checkpointProof(c.snapshot);
        var fence=verify.verify(c.snapshot,proof);
        result=(s,job)->{
          require(proof.equals(checkpointProof(s)));
          if(fence.isPresent())fence.get().accept(()->job.put("receipt",proof));
          else {
            job.remove("reconciling");
            job.put("due",now());
          }
        };
      }else{
        result=perform(c);
        // A 202 is also a dispatch. An exception or a lost commit never
        // exports this round to another claim.
        if(round!=null && (result instanceof Receipt || result instanceof Deliveries || "checkpoint".equals(c.name)))
          round.consumed();
        // A CSV receipt is saved first and its recheck is a job of its own. A block without receipts has nothing to recheck.
        if(result instanceof Deliveries d?d.received() && !state.has("csvGrantHash")
            :!(result instanceof Receipt && state.has("csvGrantHash"))){
          if(now()>=c.tokenExpiry)throw new Transient(null);
          owner.authorize(state.required("lot"),READ);
        }
      }
    }
    catch(RuntimeException failure){error=failure;}
    final Commit commit=result;
    final RuntimeException failure=error;
    var classified=verdict(c.snapshot,failure);
    // Unreadable feed replies are not a decision, even if a field failed local validation.
    final var verdict=c.snapshot.path("periodic").asBoolean() && !checkingJournal && "feed".equals(c.name)
        && classified.reason()==LotFailure.Reason.INVALID
        ?new LotFailure(LotFailure.Reason.SERVICE,classified.after()):classified;
    final boolean invalidJournal=checkingJournal;
    LotJournal.Change<Tick> saved;
    Supplier<LotJournal.Change<Tick>> write=()->store.transition(id,s->{
      if(failure==null)s.remove("full");
      if(failure==null && commit instanceof Deliveries block)return settle(s,c,block);
      if(failure==null && commit instanceof Receipt && c.snapshot.has("csvGrantHash")){
        // Record the acknowledged effect even if revoked in flight. A replaced
        // token cannot write, and this transition never advances the prefix.
        var jobs=s.withObject("/jobs");
        var job=(ObjectNode)jobs.get(c.name);
        if(job==null || !c.token.equals(job.path("token").textValue()) || job.has("stop"))return Tick.YIELD;
        job.remove("token");
        commit.apply(s,job);
        LotRetry.progress(job);
        jobs.putObject("recheck").put("after",c.name).put("start",now());
        if(waited(c) || s.at("/jobs/prepare").has("reason"))owner.report(s);
        return s.has("revoked")?Tick.YIELD:Tick.CONTINUE;
      }
      if(!current(s,c,c.name))return Tick.YIELD;
      var job=(ObjectNode)s.path("jobs").get(c.name);
      long at=now();
      if(s.has("csvGrantHash") && failure instanceof MappingDecisions.CsvDenial denial){
        if(at>=c.tokenExpiry || at>=job.path("due").asLong())return Tick.YIELD;
        denial.record(store,s.at("/lot/scope"));
        denial.record(s);
      }
      job.remove("token");
      // Only a live claim may publish. A late reply can still require reconciliation.
      boolean paused=failure!=null || at>=c.tokenExpiry || at>=job.path("due").asLong();
      if(paused){
        if(commit instanceof Received page){
          // A failed post-read check never publishes source bytes. Account for the answer under its own token.
          LotRows.register(s,page.receipt());
          LotRows.interrupt(s,"READ_UNCONFIRMED",false);
        }
        pause(c,c.name,job,failure,verdict,at);
        // Nothing of the block was sent. A wait concerns all its handoffs, a refusal is recorded once.
        for(var other:c.items.entrySet())
          if(!other.getKey().equals(c.name) && current(s,c,other.getKey())){
            if(verdict.definitive())s.withObject("/jobs").set(other.getKey(),other.getValue());
            else pause(c,other.getKey(),(ObjectNode)s.path("jobs").get(other.getKey()),failure,verdict,at);
          }
        if(s.has("csvGrantHash") && verdict.definitive())
          hold(s,failure instanceof MappingDecisions.CsvDenial?"VETO":verdict.reason().name(),at);
        if(verdict.reason()==LotFailure.Reason.REVOKED)withdrawCopy(s);
        if(invalidJournal && verdict.reason()==LotFailure.Reason.INVALID)
          s.put("reconciliationRequired",true);
        if(s.path("periodic").asBoolean() && s.has("reconciliationRequired"))s.put("blockedAt",at);
      }else commit.apply(s,job);
      boolean changed=paused || job.has("stop") || waited(c) || s.at("/jobs/prepare").has("reason")
          || s.path("periodic").asBoolean() && (job.has("reason") || s.has("blockedAt")
              || s.has("uncertainDelete") && !c.snapshot.has("uncertainDelete"));
      if(changed && !s.path("periodic").asBoolean())owner.report(s);
      if(job.has("receipt")){
        LotRetry.progress(job);
        job.remove("reconciling");
      }
      if(changed && s.path("periodic").asBoolean())owner.report(s);
      if(!s.has("revoked") && !s.has("reconciliationRequired") && !s.path("jobs").has("recheck"))advance(s);
      if(paused || job.has("stop") || s.has("finished") || s.has("reconciliationRequired"))return Tick.YIELD;
      if("feed".equals(c.name) && s.at("/jobs/feed/due").asLong()>now())return Tick.YIELD;
      return Tick.CONTINUE;
    });
    try{saved=failure==null && c.snapshot.path("periodic").asBoolean()?owner.periodicCommit(write):write.get();}
    catch(LotLog.Full full){
      c.warnings.forget();
      saved=wait(id,c,full);
    }
    c.warnings.write();
    owner.committed(id,saved.before(),saved.after());
    if(round!=null && saved.value()==Tick.CONTINUE)round.advance(saved.after());
    return saved.value();
  }
  // Nothing of the result was saved. The same effects have the same keys, and are repeated when there is room. The whole
  // lot waits: another operation would send its effects, and its result would not fit either.
  private LotJournal.Change<Tick> wait(String id,Claim c,LotLog.Full full){
    LOG.atError().addKeyValue("event","LOT_JOURNAL_FULL").addKeyValue("operation",c.name)
        .addKeyValue("limitBytes",store.limit()).log(full.getMessage());
    return store.always(id,s->{
      var room=s.withObject("/full");
      if(s.path("periodic").asBoolean()){
        room.put("periodic",true).put("attempts",room.path("attempts").asInt()+1);
        if(!room.has("start"))room.put("start",now());
      }
      LotRetry.initialize(room);
      LotRetry.pause(room,LotFailure.of(full),now());
      for(var name:c.items.isEmpty()?Set.of(c.name):c.items.keySet())
        if(current(s,c,name))
          LotRetry.pause((ObjectNode)s.path("jobs").get(name),LotFailure.of(full),now());
      owner.report(s);
      return Tick.YIELD;
    });
  }
  // One result for each handoff: a failure never touches the others. Announcements and failures come
  // first, because the first receipt also releases the announced ones.
  private Tick settle(ObjectNode s,Claim c,Deliveries block){
    var jobs=s.withObject("/jobs");
    boolean csv=s.has("csvGrantHash"),revoked=s.has("revoked"),halted=revoked,report=false;
    long at=now();
    int first=Integer.MAX_VALUE;
    var names=List.copyOf(c.items.keySet());
    for(boolean receipts:new boolean[]{false,true})for(int n=0;n<names.size();n++){
      String name=names.get(n);
      var job=(ObjectNode)jobs.get(name);
      var result=n<block.results.size()?block.results.get(n):null;
      if(receipts!=(result!=null && result.value() instanceof Receipt))continue;
      if(job==null || !c.token.equals(job.path("token").textValue()) || job.has("stop")){
        halted=true;
        continue;
      }
      if(result==null){
        jobs.set(name,c.items.get(name));
        continue;
      }
      boolean late=at>=c.tokenExpiry || at>=job.path("due").asLong();
      // Record the acknowledged CSV effect even if revoked in flight. Everything else needs a live lot.
      if(revoked && !(csv && receipts))continue;
      var failure=result.failure();
      if(failure instanceof MappingDecisions.CsvDenial denial){
        if(late){
          halted=true;
          continue;
        }
        denial.record(store,s.at("/lot/scope"));
        denial.record(s);
        revoked=true;
      }
      job.remove("token");
      if(failure!=null || receipts && late && !csv){
        var verdict=block.verdicts.get(n);
        pause(c,name,job,failure,verdict,at);
        if(!csv && wholeReading(s) && verdict.reason()==LotFailure.Reason.REVOKED){
          withdrawCopy(s);
          revoked=true;
        }
        if(csv && verdict.definitive() && !rejectedRow(failure,verdict))
          hold(s,failure instanceof MappingDecisions.CsvDenial?"VETO":verdict.reason().name(),at);
        halted=report=true;
        continue;
      }
      // An announcement only schedules the next probe: late or not, keep the wait asked by the server.
      result.value().apply(s,job);
      report|=c.snapshot.path("jobs").path(name).has("reason");
      if(receipts){
        LotRetry.progress(job);
        job.remove("reconciling");
        first=Math.min(first,Integer.parseInt(name.substring(5)));
      }
    }
    // The prefix is contiguous: up to the recheck it stops before the first receipt of the block.
    if(csv && first<Integer.MAX_VALUE)jobs.putObject("recheck").put("after","item-"+first).put("start",at);
    if(report)owner.report(s);
    if(revoked)return Tick.YIELD;
    if(!s.has("reconciliationRequired") && !jobs.has("recheck"))advance(s);
    return halted || s.has("finished")?Tick.YIELD:Tick.CONTINUE;
  }
  // A rejected execution handoff closes only its row. Journal and authority failures still fence the lot.
  private static boolean rejectedRow(RuntimeException failure,LotFailure verdict){
    var cause=failure instanceof Transient ? failure.getCause() : failure;
    return verdict.reason()==LotFailure.Reason.INVALID
        && (cause instanceof RuntimePorts.GatewayFailure gateway && gateway.safeCode().startsWith("ING_EXECUTION_")
            || cause instanceof CodelistExchange.Refusal refusal && refusal.getMessage().startsWith("ING_EXECUTION_"));
  }
  static void hold(ObjectNode state,String reason,long at){
    if(state.has("hold"))return;
    state.putObject("hold").put("state","HELD").put("reason",reason).put("since",at)
        .put("alert","Richiesta nuova conferma in THS");
    LOG.atWarn().addKeyValue("event","CSV_HELD").addKeyValue("reason",reason)
        .log("Lotto CSV sospeso. Richiesta nuova conferma in THS");
  }
  /** A CSV outcome rejected for its content cannot change on replay. */
  private static JsonNode deliver(boolean csv,Supplier<JsonNode> send){
    try{return send.get();}
    catch(CodelistExchange.Refusal|RuntimePorts.GatewayFailure refused){
      int status=refused instanceof CodelistExchange.Refusal r?r.status:((RuntimePorts.GatewayFailure)refused).httpStatus();
      if(csv && (status==413 || status==422 || status==400 && refused instanceof RuntimePorts.GatewayFailure
          && LotFailure.of(refused).definitive()))
        throw new LotBulkContract.Refused(LotBulkContract.Action.STOP,status,"HTTP_"+status,null);
      if(!Set.of(400,404,405,413,415,422).contains(status))throw refused;
      LOG.atError().addKeyValue("event","LOT_OUTCOME_REFUSED").addKeyValue("status",status)
          .log("Esito del lotto rifiutato da un servizio ouf. Il lotto resta in attesa e la consegna riprende da sola");
      throw new RuntimePorts.GatewayFailure("ING_OUTCOME_REFUSED",AdapterSpi.ErrorClass.CONFIGURATION);
    }
  }
  private static boolean waited(Claim c){
    return c.snapshot.path("jobs").path(c.name).has("reason");
  }
  private static void pause(Claim c,String name,ObjectNode job,RuntimeException failure,LotFailure verdict,long at){
    boolean periodic=c.snapshot.path("periodic").booleanValue();
    if(verdict.definitive()){
      LotRetry.close(job,verdict.reason(),at);
      if(failure instanceof LotBulkContract.Refused refused)job.put("errorCode",refused.code);
      if(failure instanceof CsvLocalKey.Refusal || failure instanceof CsvPropertyConflict)
        job.put("errorCode",failure.getMessage());
      if("read".equals(c.name) && !c.snapshot.path("vertical").asBoolean()
          && failure instanceof AdapterSpi.AdapterException error && error.errorLine()>0
          && Set.of("ING_MANAGED_CSV_SHORT_ROW","ING_MANAGED_TOO_MANY_COLUMNS").contains(error.code()))
        job.put("errorCode",error.code()).put("errorLine",error.errorLine());
      return;
    }
    if(periodic && "checkpoint".equals(c.name))job.put("reconciling",true);
    c.warnings.pause(name,job,verdict,at);
  }
  private static void verifyLot(MappingPlan plan,JsonNode lot){
    require(plan.bundle.required("bundleHash").equals(lot.required("bundleHash"))
        && plan.bundle.required("scope").equals(lot.required("scope"))
        && plan.bundle.at("/model/revision").equals(lot.required("revision")));
  }
  // Owner checks can span a withdrawal or a lease takeover. Do not start a new
  // CSV effect with the snapshot taken before those checks.
  private Dispatch csvFence(Claim claim){
    return claim.snapshot.path("vertical").booleanValue() && !claim.snapshot.path("periodic").asBoolean()
        ?Dispatch.DIRECT:fence(claim,claim.name);
  }
  // Before each effect of a block, of a file or of an API: a withdrawal stops the ones that have not started.
  private Dispatch fence(Claim claim,String name){
    var lot=claim.snapshot.required("lot");
    var id=LotJournal.partition(lot);
    store.update(id,live->{
      checkClaim(claim,name,lot,live);
      return null;
    });
    if(claim.snapshot.path("vertical").booleanValue() && !claim.snapshot.path("periodic").asBoolean())return Dispatch.DIRECT;
    return submit->store.update(id,live->{
      checkClaim(claim,name,lot,live);
      submit.run();
      return null;
    });
  }
  private void checkClaim(Claim claim,String name,JsonNode lot,ObjectNode live){
    long at=now();
    if(!lot.equals(live.path("lot")) || !current(live,claim,name) || live.has("reconciliationRequired")
        || live.has("finished") || at+ExchangeDeadline.CSV.toSeconds()>=Math.min(claim.tokenExpiry,
            live.path("jobs").path(name).path("due").asLong()))
      throw new Transient(null);
  }
  // An invalid input or a failed authorization call alone does not prove withdrawal. The owner
  // records its veto independently, including when verification fails before the job is performed.
  private LotFailure verdict(JsonNode state,RuntimeException failure){
    if(failure==null)return LotFailure.of(null);
    if(state.has("csvGrantHash") || state.path("periodic").asBoolean()){
      var result=LotFailure.of(failure,()->owner.closure(state.required("lot")));
      return state.path("periodic").asBoolean()?result.periodic(failure):result;
    }
    var result=LotFailure.of(failure);
    if(!state.has("copy") || result.reason()==LotFailure.Reason.REVOKED)return result;
    try{
      return owner.closure(state.required("lot"))==LotFailure.Reason.REVOKED
          ?new LotFailure(LotFailure.Reason.REVOKED,null):result;
    }catch(RuntimeException unavailable){
      // A recorded veto may have caused the failed check. Retry its verification before closing.
      return result.definitive()?new LotFailure(LotFailure.Reason.SERVICE,LotFailure.of(unavailable).after()):result;
    }
  }

  private Commit perform(Claim c){
    var s=c.snapshot;
    var lot=s.required("lot");
    var jobs=(ObjectNode)s.required("jobs");
    String name=c.name;
    if(s.path("vertical").booleanValue() && !Set.of("read","prepare","checkpoint").contains(name)){
      if(s.path("periodic").booleanValue()){
        var plan=owner.verify(lot);
        require(!plan.csv && plan.bundle.equals(s.required("bundle"))
            && owner.basePage(lot)==PeriodicGeneration.saved(s).basePage());
        if("measure".equals(name))PeriodicGeneration.verifyExclusions(s,plan);
      }else owner.lease(lot);
    }
    switch(name){
      case "recheck" -> {
        require(s.has("csvGrantHash"));
        return (state,job)->state.withObject("/jobs").remove("recheck");
      }
      case "verify","read" -> {
        owner.authorize(lot,READ);
        var plan=owner.verify(lot);
        verifyLot(plan,lot);
        require(plan.csv || vertical);
        if(name.equals("verify")){
          owner.authorize(lot,WRITE);
          owner.authorize(lot,UDP_WRITE);
          owner.authorize(lot,ONBOARDING_WRITE);
          if(s.path("periodic").booleanValue())
            require(!plan.csv && owner.basePage(lot)==PeriodicGeneration.saved(s).basePage());
          return (state,job)->{
            if(plan.controlled)state.put("journalVersion",2);
            if(plan.v2)state.put("codelistV2",true);
            state.set("bundle",plan.bundle);
            state.put("run",str(lot,"ingestionRunId"));
            state.put("vertical",!plan.csv);
            if(state.path("periodic").asBoolean() && job.has("reason"))begin(state);
            if(!plan.csv && owner.wholeCopy())state.putObject("copy").put("state","DOWNLOADING");
            job.put("receipt",str(plan.bundle,"bundleHash"));
            state.withObject("/jobs").putObject("read");
          };
        }
        require(plan.bundle.equals(s.path("bundle")));
        var asset=plan.csv && plan.execution!=null?MappingAuthority.installedAsset(store,s):null;
        if(plan.csv && s.path("pages").isEmpty()){
          var dispatch=fence(c,c.name);
          if(asset==null)owner.forecast(s,plan,dispatch);
          else new ManagedTabularAdapter.Reading(plan,asset,0).run(()->{
            owner.forecast(s,plan,dispatch);
            return null;
          });
        }
        return acquire(s,lot,plan,csvFence(c),asset);
      }
      case "prepare" -> {return prepare(c,lot);}
      case "measure" -> {
        owner.authorize(lot,READ);
        require(s.path("closed").asBoolean());
        var proof=obj();
        var refs=owner.evidence(lot);
        int limit=owner.maxOutcomeBytes();
        var outcome=LotQuality.measure(s.required("bundle"),lot,s.path("rows"),s.path("handoffs"),refs,proof,s.get("csvVersion"),
            s.at("/pages/0/position/snapshot/revisionFromTime").asBoolean(),limit,s);
        LotForecast.outcome(canonical(outcome).length,limit);
        return (state,job)->{
          if(outcome.has("heldRows"))state.put("outcomeLimit",limit);
          state.set("evidence",proof);
          state.set("references",JSON.valueToTree(refs));
          state.set("outcome",outcome);
          if(state.path("periodic").asBoolean() && "BLOCKED".equals(str(outcome,"status")))state.put("blockedAt",now());
          job.put("receipt",str(outcome,"outcomeHash"));
          state.withObject("/jobs").putObject("udp");
          state.withObject("/jobs").putObject("onboarding");
        };
      }
      case "udp","onboarding" -> {
        boolean udp=name.equals("udp");
        owner.authorize(lot,udp?UDP_WRITE:ONBOARDING_WRITE);
        var out=s.required("outcome");
        boolean csv=s.has("csvGrantHash");
        var ack=deliver(csv,()->owner.send(udp?UDP:ONBOARDING,out,str(out,"outcomeHash"),null,csvFence(c)));
        boolean valid=LotBulkContract.outcomeReceipt(ack,str(out,"outcomeHash"));
        if(csv && !valid)throw LotBulkContract.invalidReply(ack,"outcomeHash",str(out,"outcomeHash"));
        acknowledged(valid);
        String receipt=str(ack,"receiptRef");
        return (Receipt)(state,job)->job.put("receipt",receipt);
      }
      case "checkpoint" -> {
        owner.authorize(lot,WRITE);
        var proof=checkpointProof(s);
        owner.checkpoint(s,proof);
        return (state,job)->job.put("receipt",proof);
      }
      case "feed" -> {
        owner.authorize(lot,WRITE);
        var pending=jobs.path("feed").get("pending");
        if(pending==null){
          var page=owner.outcomes(lot,Long.toString(LotFeed.position(s.required("after"))));
          LotFeed.decode(s,page);
          if(page.path("items").isEmpty())return inspect(s);
          return (state,job)->{
            job.set("pending",page);
            LotRetry.progress(job);
            job.put("due",now());
          };
        }
        if(jobs.path("feed").has("resolved")){
          return (state,job)->{
            var page=state.withArray("feedPages").addObject();
            page.set("after",state.required("after"));
            page.set("page",pending);
            state.set("after",pending.required("nextAfter"));
            state.set("feedMore",pending.required("hasMore"));
            // Every row has its conclusion: an owner that has not yet answered is no reason to ask UDP again.
            if(!state.path("feedMore").asBoolean() && concluded(state))state.withObject("/jobs").remove("feed");
            else if(job.path("progress").asBoolean())state.withObject("/jobs").putObject("feed");
            else {
              job.remove(List.of("resolved","pending","checked"));
              LotRetry.progress(job);
              job.put("due",now());
            }
          };
        }
        return reconcile(s,pending);
      }
      default -> {
        require(name.startsWith("item-"));
        return deliver(c,lot);
      }
    }
  }
  // One grant for the block. Each handoff keeps its own proof, key, fence, result and backoff.
  private Commit deliver(Claim c,JsonNode lot){
    owner.authorize(lot,WRITE);
    var handoffs=owner.handoffs(lot);
    var names=List.copyOf(c.items.keySet());
    var results=block.run(names.size(),clock::millis,n->handoff(c,lot,names.get(n),handoffs),
        failure->!rejectedRow(failure,LotFailure.of(failure)));
    var verdicts=new ArrayList<LotFailure>();
    for(var result:results)verdicts.add(verdict(c.snapshot,result.failure()));
    return new Deliveries(results,verdicts);
  }
  private Supplier<Commit> handoff(Claim c,JsonNode lot,String name,Handoffs handoffs){
    var s=c.snapshot;
    int i=Integer.parseInt(name.substring(5));
    verifyRaw(s,i);
    long sent=clock.millis();
    var message=s.required("handoffs").required(i);
    var item=s.required("jobs").required(name);
    boolean api=s.required("vertical").booleanValue();
    if(!api){
      int ordinal=message.at("/payload/lotOccurrence/ordinal").intValue();
      var row=s.required("rows").required(ordinal);
      var proof=s.required("pages").required(row.required("page").intValue()).at("/position/fileProof");
      String technical=LotHandoff.key(lot,proof.required("unitProfileRef"),message.at("/payload/lotOccurrence"));
      require(technical.equals(str(message.required("item"),"sourceObjectId"))
          && technical.equals(str(message.at("/payload/sourceIdentity"),"sourceObjectId"))
          && str(item,"fileHash").equals(str(proof,"fileHash")) && proof.equals(s.required("fileProof"))
          && ("handoff:"+technical.substring(7)).equals(str(item,"key")));
    }
    String fileHash=api?null:str(item,"fileHash");
    try{
      // Only API handoffs have a receipt to read. A CSV row is redelivered with the same key and UDP deduplicates it.
      var prior=api && s.path("journalVersion").asInt()==2 && (item.path("attempts").asLong()>1 || item.has("cumulative"))
          ?priorReceipt(lot,message):null;
      if(prior!=null)return ()->receipt(prior,sent);
      var reply=handoffs.start(message,str(item,"key"),fileHash,fence(c,name));
      return ()->{
        try{return receipt(reply.get(),sent);}
        catch(Announced pending){return announced(s,item,pending);}
      };
    }catch(Announced pending){return ()->announced(s,item,pending);}
  }
  private Commit announced(JsonNode s,JsonNode item,Announced pending){
    require(s.has("csvGrantHash"));
    long end=item.path("start").asLong()+item.path("seconds").asInt(RetryPolicy.SECONDS);
    return (state,job)->{
      CsvDelivery.ANNOUNCED.save(job);
      LotRetry.announced(job);
      int streak=Math.incrementExact(job.path("announcements").asInt());
      job.put("announcements",streak);
      long at=now(), delay=LotRetry.delay(streak,pending.after), left=end-at;
      // Waiting is the protocol here: bring the last probe forward, with a minute left to run it,
      // instead of giving up early. Never before the wait asked by the server.
      long floor=Math.max(5,pending.after==null?0:LotRetry.seconds(pending.after));
      if(left>60)delay=Math.min(delay,Math.max(floor,left-60));
      LotRetry.pause(job,LotFailure.Reason.PENDING,at,delay,pending.after);
    };
  }
  private Commit receipt(JsonNode ack,long sent){
    acknowledged(ack.size()==3 && ack.path("duplicate").isBoolean() && ack.path("durable").booleanValue()
        && ack.path("receiptRef").isTextual() && !ack.path("receiptRef").asText().isBlank());
    String receipt=str(ack,"receiptRef");
    long acknowledged=clock.millis();
    return (Receipt)(state,job)->{
      job.put("receipt",receipt).put("sentMs",sent).put("ackMs",acknowledged);
      if(state.has("csvGrantHash"))CsvDelivery.received(state.withObject("/jobs"),job,now());
    };
  }
  // A transient or unrecognized reply is never proof of absence.
  private JsonNode priorReceipt(JsonNode lot,JsonNode message){
    var payload=message.required("payload");
    var identity=payload.required("sourceIdentity");
    String id=str(payload,"handoffId");
    JsonNode status;
    try{status=owner.conclusions(lot,id);}
    catch(RuntimePorts.UdpOutcomePort.UnknownHandoff absent){return null;}
    acknowledged(status!=null && status.hasNonNull("receipt_ref") && status.hasNonNull("content_hash"));
    require(id.equals(str(status,"handoff_id")) && str(lot,"ingestionRunId").equals(str(status,"ingestion_run_id"))
        && str(identity,"sourceId").equals(str(status,"source_id"))
        && str(identity,"typeCode").equals(str(status,"type_code"))
        && str(identity,"sourceObjectId").equals(str(status,"source_object_id"))
        && str(payload,"ingestionId").equals(str(status,"ingestion_id"))
        && str(payload,"contentHash").equals(str(status,"content_hash")));
    return obj().put("durable",true).put("duplicate",true).put("receiptRef",str(status,"receipt_ref"));
  }
  private static void acknowledged(boolean valid){
    if(!valid)throw new RuntimePorts.GatewayFailure("ING_LOT_RECEIPT_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
  }
  private static void verifyRaw(JsonNode state,int index){
    var payload=state.required("handoffs").required(index).required("payload");
    int ordinal=payload.at("/lotOccurrence/ordinal").intValue();
    var row=state.required("rows").required(ordinal);
    var receipt=state.at("/jobs/item-"+index).required("rawReceipt");
    String actual=state.required("vertical").booleanValue()
        ?digest(Base64.getDecoder().decode(str(row,"raw"))):h(row.required("original"));
    require(actual.equals(str(row,"rawHash")) && str(payload,"rawObjectRef").equals(LotSource.verifiedRaw(receipt,
        str(payload.required("sourceIdentity"),"typeCode"),str(row,"rawHash"))));
  }
  static ObjectNode stageRow(JsonNode lot,ObjectNode row,int page,int start,int offset){
    int ordinal=start+offset;
    row.put("ordinal",ordinal).put("page",page).put("offset",offset);
    row.put("traceId",h(arr().add(lot).add(ordinal)));
    row.putArray("items");
    return row;
  }
  private record Received(ObjectNode receipt,long at) implements Commit {
    public void apply(ObjectNode state,ObjectNode job){
      LotRows.register(state,receipt);
      job.remove("probeAfter");
      job.put("received",true).put("due",at);
    }
  }

  private Commit acquire(ObjectNode s,JsonNode lot,MappingPlan plan,Dispatch dispatch,JsonNode asset){
    int start=s.path("rows").size();
    String from=s.path("cursor").textValue();
    if(s.path("periodic").booleanValue())require(owner.basePage(lot)==LotFeed.position(s.required("basePage")));
    // DOWNLOADING -> DOWNLOADING with every page, -> COMPLETE with the last one. Only then the first record is prepared.
    boolean copying=s.has("copy");
    if(!plan.csv && s.has("incoming"))return classify(s,plan);
    if(copying && from==null && !store.room(owner.copySpace()))throw new Transient(null);
    var reading=asset==null?null:new ManagedTabularAdapter.Reading(plan,asset,start);
    Page page;
    try{
      page=reading==null?owner.read(lot,plan,from,dispatch):reading.run(()->owner.read(lot,plan,from,dispatch));
    }catch(RuntimeException failure){
      if(!plan.csv && cursorExpired(failure)){
        // Without a position nothing can be lost: ask again later.
        if(from==null)throw new Transient(null);
        if(copying || s.path("periodic").asBoolean())return downloadAgain("CURSOR_EXPIRED");
      }
      throw failure;
    }
    if(!plan.csv){
      if(s.path("periodic").asBoolean())
        page=new Page(page.records,page.next,page.closed,shallow(page.position).put("acquiredAt",str(s,"acquiredAt")));
      return new Received(LotRows.receive(s,page),now());
    }
    require(page.closed ? page.next==null : page.next!=null && !page.next.isBlank() && !page.next.equals(from));
    if(page.next!=null)for(var prior:s.path("pages"))require(!page.next.equals(prior.path("next").textValue()));
    if(!s.path("pages").isEmpty() && !s.at("/pages/0/position/snapshot").equals(page.position.path("snapshot")))
      page=new Page(List.of(new Input(new byte[0],"",false,Map.of())),null,true,obj());
    var rows=arr();
    int number=s.path("pages").size();
    for(var input:page.records){
      ObjectNode row;
      if(!input.baseVerified || !str(plan.source,"schemaHash").equals(input.schemaHash))row=LotCells.blocked("INCOMPATIBLE_DRIFT");
      else{
        var cells=new LotCells(plan,input.listChanges);
        String acquired=page.position.path("acquiredAt").textValue();
        int ordinal=start+rows.size();
        row=reading==null?cells.read(input.original,page.position.has("snapshot"),acquired)
            :cells.csv(input.original,acquired,asset,ordinal,reading.unreadable(ordinal));
      }
      rows.add(stageRow(lot,row,number,start,rows.size()));
      if(row.has("block"))break;
    }
    if(plan.csv){
      var proof=page.position.required("fileProof");
      require(str(proof,"fileHash").equals(str(plan.source.required("observed"),"fileHash"))
          && (!s.has("fileProof") || s.required("fileProof").equals(proof)));
    }
    var staged=page;
    boolean blocked=!rows.isEmpty() && rows.get(rows.size()-1).has("block");
    boolean last=staged.closed || blocked;
    return (state,job)->{
      if(plan.csv)state.set("fileProof",staged.position.required("fileProof"));
      // The first page opens and verifies the entire file. Later pages can reuse its cursor.
      if(reading!=null && reading.relations()!=null && !state.has("csvRelations"))
        state.set("csvRelations",reading.relations());
      state.withArray("rows").addAll(rows);
      var saved=state.withArray("pages").addObject().put("end",start+rows.size()).put("next",staged.next)
          .put("closed",last).put("blocked",blocked);
      saved.set("position",staged.position);
      job.put("receipt","STAGED");
      state.withObject("/jobs").putObject("prepare").put("row",start).put("contribution",0);
    };
  }

  private Commit classify(ObjectNode s,MappingPlan plan){
    var saved=s.required("incoming");
    var position=saved.required("position");
    var page=new Page(List.of(),saved.required("next").textValue(),saved.required("closed").booleanValue(),position);
    if(position.path("unreadable").asBoolean())return retryPage("UNREADABLE_PAGE");
    if(saved.required("declared").longValue()!=saved.required("actual").intValue())return retryPage("PAGE_COUNT_MISMATCH");
    if(position.path("incompatible").asBoolean())return retryPage("SOURCE_SCHEMA_CHANGED");
    if(!sameReading(s,page))return s.has("copy") || s.path("periodic").asBoolean()
        ?downloadAgain("SNAPSHOT_CHANGED"):retryPage("SNAPSHOT_CHANGED");
    if(s.path("periodic").booleanValue()){
      var assigned=PeriodicGeneration.saved(s);
      assigned.header(position.required("snapshot"));
      PeriodicGeneration.page(assigned.basePage(),s.required("pages").size());
    }
    if(s.has("priorSnapshot") && str(s,"priorSnapshot").equals(str(position.required("snapshot"),"snapshotId")))
      return retryPage("SNAPSHOT_REUSED");
    if(!s.path("pages").isEmpty() && !s.at("/pages/0/position/snapshot").equals(position.path("snapshot")))
      return retryPage("SOURCE_SCHEMA_CHANGED");
    if(page.closed?page.next!=null:page.next==null || page.next.isBlank() || page.next.equals(s.path("cursor").textValue()))
      return retryPage("UNREADABLE_PAGE");
    var classified=LotRows.classify(s,plan);
    // Confirm a common fault once. Only the end of the snapshot can establish that no row is usable.
    boolean confirmed=classified.content().equals(s.at("/jobs/read/unusable").textValue());
    boolean unusable=page.closed && classified.common()!=null && !LotRows.usable(s,classified.earlier());
    if(unusable && confirmed && !s.path("pages").isEmpty() && s.path("periodic").asBoolean())
      return downloadAgain("ALL_ROWS_UNUSABLE");
    if(classified.common()!=null && (!confirmed || unusable)){
      String reason="ALL_ROWS_"+classified.common();
      // WAITING -> CONFIRMING -> next page when the answer is the same, -> WAITING when it is another wrong one: a source
      // that changes its answer every time is a fault, and keeps the pace of the others.
      boolean confirm=!confirmed && !s.at("/jobs/read").has("confirming");
      return (state,job)->{
        if(confirm){
          LotRows.interrupt(state,reason,false);
          job.put("detail",reason).put("confirming",true);
          LotRetry.confirm(job,now());
        }else{
          retryPage(reason).apply(state,job);
          job.remove("confirming");
        }
        job.put("unusable",classified.content());
      };
    }
    var receipt=shallow(saved);
    receipt.remove("inputs");
    int start=s.path("rows").size();
    receipt.put("end",start+classified.rows().size()).put("blocked",false)
        .put("classification",LotRows.classification(classified.rows(),0,classified.rows().size()));
    return (state,job)->{
      state.remove("incoming");
      classified.earlier().forEach((ordinal,row)->state.withArray("rows").set(ordinal,row));
      for(int number:classified.earlier().values().stream().map(row->row.required("page").intValue()).distinct().toList()){
        var earlier=(ObjectNode)state.required("pages").required(number);
        var prior=LotRowBlocks.page(state,earlier);
        earlier.put("classification",LotRows.classification(prior,0,prior.size()));
      }
      LotRowBlocks.append(state,classified.rows());
      state.withArray("pages").add(receipt);
      for(var row:classified.rows())if("UNCERTAIN_DELETE".equals(row.path("quarantine").textValue()))
        state.put("uncertainDelete",true);
      job.remove(List.of("detail","unusable","confirming"));
      job.put("receipt","STAGED");
      boolean copying=state.has("copy");
      // Periodic withdrawals and presences compete across the full reading. Freeze no RAW or handoff early.
      boolean periodic=state.path("periodic").asBoolean();
      if((copying || periodic) && !page.closed){
        state.put("cursor",page.next);
        var next=state.withObject("/jobs").putObject("read");
        // Crossing the first page again is not recovery from repeated cursor loss: the incident stays open until the
        // reading ends. Its spent attempts belong to the page that failed, and do not slow the next ones.
        if(job.path("periodic").asBoolean() && state.path(copying?"copy":"reading").path("restarts").asInt()>0 && job.has("alert")){
          var recovery=state.path(copying?"copy":"reading");
          next.put("periodic",true).put("alert",LotRetry.EXHAUSTED).put("reason","SERVICE")
              .put("detail",recovery.path("restartReason").asText()).put("since",recovery.path("since").asLong())
              .put("due",now());
        }
        return;
      }
      if(copying)state.withObject("/copy").put("state","COMPLETE").put("pages",state.path("pages").size())
          .put("rows",state.path("rows").size()).put("completedAt",now());
      state.withObject("/jobs").putObject("prepare").put("row",copying || periodic?0:start).put("contribution",0);
    };
  }

  private Commit retryPage(String reason){
    return (state,job)->{
      LotRows.interrupt(state,reason,false);
      job.put("detail",reason);
      LotRetry.pause(job,new LotFailure(LotFailure.Reason.SERVICE,null),now());
    };
  }

  /** Restarting the unused copy does not restart its incident or the retry ladder. */
  private Commit downloadAgain(String reason){
    return (state,job)->{
      var copy=state.withObject(state.has("copy")?"/copy":"/reading");
      job.remove(List.of("unusable","confirming"));
      int times=Math.incrementExact(copy.path("restarts").asInt());
      if(!copy.has("since"))copy.set("since",job.required("start"));
      copy.put("restarts",times).put("restartReason",reason);
      LotRows.interrupt(state,reason,true);
      job.put("detail",reason).put("start",copy.required("since").longValue())
          .put("attempts",Math.max(times,job.path("attempts").asInt()));
      LotRetry.pause(job,LotFailure.Reason.SERVICE,now(),LotRetry.delay(times,null),null);
    };
  }
  private static boolean cursorExpired(RuntimeException failure){
    var cause=failure instanceof Transient?failure.getCause():failure;
    return cause instanceof RuntimePorts.SourceFailure f?f.status==410 && f.code==RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED
            && !"EPOCH_CHANGED".equals(f.reason)
        :cause instanceof RuntimePorts.GatewayFailure g && "ING_EXECUTION_GATEWAY_410".equals(g.safeCode());
  }
  // A different snapshot or a repeated cursor invalidates the unused copy. Check schema separately.
  private static boolean sameReading(JsonNode s,Page page){
    var first=s.at("/pages/0/position/snapshot");
    var next=page.position.path("snapshot");
    if(!first.isMissingNode() && !next.isMissingNode() && !first.equals(next)){
      var a=(ObjectNode)first.deepCopy();
      var b=(ObjectNode)next.deepCopy();
      if(a.remove(List.of("snapshotId","snapshotAt")).equals(b.remove(List.of("snapshotId","snapshotAt"))))return false;
    }
    if(page.next!=null)for(var prior:s.path("pages"))if(page.next.equals(prior.path("next").textValue()))return false;
    return true;
  }

  private record Part(int row,int contribution){}
  private record Prepared(Part part,LotHandoff.Entry entry,JsonNode rawReceipt){}
  private static Part nextPart(JsonNode s){
    var job=s.at("/jobs/prepare");
    return part(s,job.path("row").intValue(),job.path("contribution").intValue());
  }
  private static Part part(JsonNode s,int row,int contribution){
    var rows=s.path("rows");
    for(;row<rows.size();row++,contribution=0)
      if(contribution<rows.get(row).path("contributions").size())return new Part(row,contribution);
    return null;
  }

  // No external RAW write before the authorized input, ordinal and identity have been frozen.
  private Commit prepare(Claim claim,JsonNode lot){
    var s=claim.snapshot;
    var pages=s.required("pages");
    var first=nextPart(s);
    // One page at a time, or all the pages of a copy: every row knows its own.
    var page=first==null?pages.get(pages.size()-1):pageOf(s,first);
    if(first==null)return (state,current)->{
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
    var plan=owner.verify(lot);
    require(plan.bundle.equals(s.path("bundle")));
    if(plan.access.csvV1){
      // Check the staged labels before RAW. Even an all-OPEN handoff needs the restricted CSV run.
      require(s.has("csvGrantHash") && !page.required("position").has("snapshot"));
      plan.access.handoff(plan,page.at("/position/labels"));
    }
    // Keep the journal index relative, including on the working copy passed to the RAW owner.
    Long base=null;
    if(s.path("periodic").booleanValue()){
      base=LotFeed.position(s.required("basePage"));
      require(base==owner.basePage(lot));
    }
    // An object that has just failed is retried alone.
    int size=LotRetry.failing(s.at("/jobs/prepare"))?1:Math.min(block.effects(),claim.room);
    var parts=new ArrayList<Part>();
    for(var part=first;part!=null && parts.size()<size;part=part(s,part.row,part.contribution+1))parts.add(part);
    var writes=owner.raw(lot);
    Long basePage=base;
    var results=block.run(parts.size(),clock::millis,n->{
      var part=parts.get(n);
      var work=shallow(s.path("rows").get(part.row));
      work.set("position",pageOf(s,part).required("position"));
      if(basePage!=null)work.put("basePage",basePage);
      return writes.start(part.row,work,work.path("contributions").required(part.contribution),fence(claim,claim.name));
    },failure->true);
    var keys=new HashSet<String>();
    var ids=new HashSet<String>();
    for(var old:s.path("jobs"))if(old.has("key"))keys.add(str(old,"key"));
    for(var old:s.path("handoffs"))ids.add(str(old.path("item"),"handoffId"));
    var rows=new HashMap<Integer,ObjectNode>();
    var prepared=new ArrayList<Prepared>();
    RuntimeException failure=null;
    for(int n=0;n<results.size() && failure==null;n++){
      failure=results.get(n).failure();
      if(failure!=null)break;
      var part=parts.get(n);
      try{
        var written=results.get(n).value();
        // A copy: a refused contribution leaves no trace in the row of the previous ones.
        var row=working(rows.getOrDefault(part.row,(ObjectNode)s.path("rows").get(part.row)));
        var entry=LotHandoff.build(plan,lot,row,row.path("contributions").required(part.contribution),written);
        require(keys.add(entry.idempotencyKey()) && ids.add(written.handoffId()));
        rows.put(part.row,row);
        prepared.add(new Prepared(part,entry,written.rawReceipt()));
      }catch(RuntimeException refused){failure=refused;}
    }
    if(prepared.isEmpty())throw failure;
    var stopped=failure;
    return (Receipt)(state,current)->{
      var jobs=state.withObject("/jobs");
      var handoffs=state.withArray("handoffs");
      for(var one:prepared){
        var item=jobs.putObject("item-"+handoffs.size()).put("queuedMs",clock.millis()).put("key",one.entry.idempotencyKey())
            .put("occurrenceRef",one.entry.occurrenceRef());
        item.set("rawReceipt",one.rawReceipt);
        if(plan.csv)item.put("fileHash",str(page.at("/position/fileProof"),"fileHash"));
        if(state.has("csvGrantHash"))CsvDelivery.PENDING.save(item);
        rows.get(one.part.row).withArray("items").add(handoffs.size());
        handoffs.add(one.entry.message());
      }
      rows.forEach((ordinal,row)->state.withArray("rows").set(ordinal,row));
      var last=prepared.getLast().part;
      var next=jobs.putObject("prepare").put("row",last.row).put("contribution",last.contribution+1);
      // The object that stopped the block is the first of the next one, alone. A refusal is judged there.
      if(stopped==null)return;
      if(state.path("journalVersion").asInt()==2)next.put("codelistV1",true);
      if(state.path("codelistV2").asBoolean())next.put("codelistV2",true);
      var failureReason=LotFailure.of(stopped);
      if(state.path("periodic").asBoolean()){
        next.put("periodic",true).put("attempts",1).put("start",now());
        failureReason=failureReason.periodic(stopped);
      }
      LotRetry.stopped(next,failureReason,now());
    };
  }
  private static JsonNode pageOf(JsonNode s,Part part){
    return s.required("pages").required(s.required("rows").required(part.row).required("page").intValue());
  }
  /** Copies only what a handoff writes: the lineage of the cells and the list of the items. */
  private static ObjectNode working(ObjectNode row){
    var copy=shallow(row);
    if(row.has("cells")){
      var cells=copy.putArray("cells");
      for(var cell:row.path("cells"))cells.add(shallow(cell));
    }
    copy.putArray("items").addAll((ArrayNode)row.required("items"));
    return copy;
  }
  private static void pageComplete(ObjectNode state){
    for(var page:state.withArray("pages"))((ObjectNode)page).put("prepared",true);
  }
  // A valid pending answer has no server cadence, but every probe spends one of the
  // 128 attempts: a fixed short wait would exhaust a slow lot in minutes. The wait
  // grows while nothing moves and restarts from the first step on any progress.
  private static boolean concluded(JsonNode state){
    for(int i=0;i<state.required("handoffs").size();i++)if(!state.at("/jobs/item-"+i).has("definitive"))return false;
    return true;
  }
  // One lookup per empty page. The rotating index, attempt and deadline survive restart.
  private Commit inspect(ObjectNode s){
    int size=s.required("handoffs").size();
    int from=s.at("/jobs/feed/probe").asInt();
    for(int n=0;n<size;n++){
      int i=(from+n)%size;
      var job=s.at("/jobs/item-"+i);
      if(job.has("definitive") || job.has("discard"))continue;
      var lot=s.required("lot");
      owner.authorize(lot,WRITE);
      var status=owner.conclusions(lot,str(s.required("handoffs").required(i).required("item"),"handoffId"));
      var conclusion=LotFeed.conclusion(s,i,status);
      return (state,feed)->{
        feed.put("probe",(i+1)%size);
        var target=state.withObject("/jobs/item-"+i);
        if(conclusion!=null){
          if(!conclusion.equals(target.path("conclusion")))LotRetry.progress(feed);
          if(!state.path("periodic").asBoolean() && "TERMINAL_DISCARD".equals(str(conclusion,"disposition")))
            target.set("discard",conclusion);
          else target.set("conclusion",conclusion);
        }
        LotRetry.pause(feed,LotFailure.of(null),now());
        // No feed position, no definitive. A discarded HELD lot remains isolated.
      };
    }
    // Every row has its conclusion and the feed has nothing more to deliver.
    return (state,job)->LotRetry.close(job,LotFailure.Reason.DISCARDED,now());
  }
  private Commit reconcile(ObjectNode s,JsonNode page){
    var resolved=LotFeed.decode(s,page);
    var checked=s.at("/jobs/feed/checked");
    for(var entry:resolved.entrySet()){
      int index=entry.getKey();
      String key="item-"+index;
      if(checked.has(key))continue;
      var d=entry.getValue();
      require(!s.at("/jobs/"+key).has("discard"));
      owner.authorize(s.required("lot"),WRITE);
      var status=owner.conclusions(s.required("lot"),str(d,"handoffId"));
      if(!LotFeed.terminal(s,index,d,status)){
        var observed=LotFeed.conclusion(s,index,status);
        return (state,job)->{
          if(!state.path("periodic").asBoolean() && observed!=null && "TERMINAL_DISCARD".equals(str(observed,"disposition"))){
            state.withObject("/jobs/"+key).set("discard",observed);
            LotRetry.close(job,LotFailure.Reason.DISCARDED,now());
          }else LotRetry.pause(job,LotFailure.of(null),now());
        };
      }
      return (state,job)->{
        job.withObject("/checked").set(key,d);
        LotRetry.progress(job);
        job.put("due",now());
      };
    }
    return (state,job)->{
      var jobs=state.withObject("/jobs");
      for(int index:resolved.keySet()){
        String key="item-"+index;
        jobs.withObject("/"+key).set("definitive",checked.required(key));
      }
      job.put("resolved",true).put("progress",!resolved.isEmpty()).put("due",now());
      LotRetry.progress(job);
    };
  }
  static String checkpointProof(JsonNode s){
    require(!s.path("feedMore").asBoolean() && !s.at("/jobs/feed").has("pending")
        && "COMPLETE".equals(str(s.required("outcome"),"status")) && s.path("closed").booleanValue()
        && s.required("prefix").intValue()==s.required("rows").size()
        && h(without(s.required("outcome"),"outcomeHash")).equals(str(s.required("outcome"),"outcomeHash")));
    var history=LotFeed.history(s);
    var entries=arr();
    if(s.has("readCount"))entries.add(LotRows.prove(s));
    var manifest=new TreeMap<String,JsonNode>();
    int index=0;
    for(var page:s.required("pages"))require(page.path("prepared").asBoolean() && !page.path("blocked").asBoolean());
    int ordinal=0;
    for(var row:s.required("rows")){
      // LotRows.prove has bound the original and reason of each packed position to its page.
      if(row.isIntegralNumber() && s.has("readCount")){ordinal++;continue;}
      require(LotFeed.position(row.required("ordinal"))==ordinal++);
      require(!row.has("block") && row.required("items").size()==row.path("contributions").size()
          && (row.has("excluded") || row.has("quarantine") && s.has("readCount") || !row.path("items").isEmpty()));
      if(s.path("periodic").booleanValue() && row.has("excluded"))entries.add(PeriodicGeneration.exclusion(s,row));
      int contribution=0;
      for(var id:row.required("items")){
        require(LotFeed.position(id)==index);
        verifyRaw(s,index);
        var message=s.required("handoffs").required(index);
        var item=s.at("/jobs/item-"+index++);
        var decision=item.required("definitive");
        require(LotHandoff.occurrence(row,row.required("contributions").required(contribution++))
            .equals(message.at("/payload/lotOccurrence")));
        LotFeed.prove(s,history,row,message,item,decision);
        require(manifest.put(str(decision,"handoffId"),message.required("item"))==null);
        if("CONFLICT".equals(str(decision,"outcome")) && !s.path("periodic").booleanValue()){
          var conclusion=decision.required("conclusion");
          require("TERMINAL_DISCARD".equals(str(conclusion,"disposition"))
              && str(conclusion,"occurrenceRef").equals(str(item,"occurrenceRef"))
              && str(conclusion,"itemSha256").equals(str(message.at("/payload/apiObservation"),"itemSha256")));
          str(conclusion,"decisionRef");
        }
        entries.add(arr().add(item.required("rawReceipt")).add(h(message)).add(str(item,"key")).add(str(item,"receipt")).add(decision));
      }
    }
    var outcome=s.required("outcome");
    require(index==s.required("handoffs").size() && outcome.required("lot").equals(s.required("lot"))
        && LotFeed.position(outcome.required("handoffCount"))==index
        && h(JSON.valueToTree(manifest.values())).equals(str(outcome,"handoffsHash")));
    if(s.path("periodic").booleanValue()){
      require(!s.has("revoked") && !s.required("pages").isEmpty()
          && s.at("/checkpoint/page").asInt()==s.required("pages").size()
          && history.size()==index);
      entries.add(s.required("basePage"));
      entries.add(PeriodicAssent.result(s.required("lot"),str(outcome,"outcomeHash")));
    }
    return h(arr().add(s.required("lot")).add(s.required("pages")).add(entries)
        .add(s.required("after")).add(str(s.required("outcome"),"outcomeHash"))
        .add(str(s.at("/jobs/udp"),"receipt")).add(str(s.at("/jobs/onboarding"),"receipt")));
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
    if(CsvSuccession.stop(s))return;
    var jobs=s.withObject("/jobs");
    int prefix=s.path("prefix").asInt();
    boolean vertical=s.path("vertical").asBoolean();
    if(jobs.path("feed").has("pending") || s.path("feedMore").asBoolean())return;
    if(vertical){
      if(!"COMPLETE".equals(s.at("/outcome/status").textValue()))return;
      for(int i=0;i<s.path("handoffs").size();i++)if(!jobs.path("item-"+i).has("receipt"))return;
    }
    while(prefix<s.path("rows").size()){
      var row=s.path("rows").get(prefix);
      int number=row.isIntegralNumber()?row.intValue():row.path("page").intValue();
      if(row.has("block") || !s.path("pages").get(number).path("prepared").asBoolean())break;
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
        && outcomeDelivered(jobs)){
      jobs.remove("feed");
      if(vertical){
        require(s.at("/checkpoint/page").asInt()==s.required("pages").size());
        if(!jobs.has("checkpoint"))jobs.putObject("checkpoint");
        if(!jobs.path("checkpoint").has("receipt"))return;
      }
      s.put("finished",true);
    }
  }
}
