package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import it.comune.trieste.ouf.ingestion.CsvPublication.Stage;
import it.comune.trieste.ouf.ingestion.CsvAdmission.Event;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.scheduling.config.ScheduledTaskRegistrar;
import org.springframework.stereotype.Component;

/** Private integration point. Discovery is never an activation. Missing owner evidence denies admission. */
@Component
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.enabled","ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
final class MappingWorker implements LotBulkRuntime.Owner, SchedulingConfigurer {
  interface Installation {
    /** Check current SERVICE client, mTLS, capability, source, run, fresh authority and revocations. */
    void authorize(JsonNode lot,String capability);
    void verifyHumanGrant(JsonNode lot,String operation,LotRuntime.Renewal renewal);
    /** Exact owner association including approved extraction, readers, generation, policies and UDP compatibility. */
    MappingPlan verify(JsonNode lot);
    /** Vertical sends only fields. Managed files must come from the approved immutable unit. */
    LotRuntime.Page page(JsonNode lot,MappingPlan plan,String cursor,LotRuntime.Dispatch dispatch);
    /** Idempotent per lot/ordinal/projection/index. Must resolve durable RAW and native identity before returning. */
    LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,LotRuntime.Dispatch dispatch);
    LotQuality.Evidence evidence(JsonNode lot);
  }
  private static final Logger LOG=LoggerFactory.getLogger(MappingWorker.class);
  private final MappingInstallation installation;
  private final ExecutionGatewayClient gateway;
  private final LotJournal journal;
  private final LotRuntime runtime;
  private final LotBulkRuntime bulk;
  private final LotRest rest=new LotRest();
  @Value("${ouf.ingestion.vertical.copy.withdrawal-ms:300000}") private long withdrawalMs=300000;
  private LotWatch watch;
  private final LotProofs proofs=new LotProofs(16);
  private int next,command,sourceIndex;
  private CsvAdmissions admissions;
  private final String worker=UUID.randomUUID().toString();
  private final Map<String,VerticalCursorRepository.Lease> leases=new HashMap<>();
  private final VerticalCursorRepository cursors;
  private final Clock clock;
  private final int maxTicks;
  private final long passNanos;
  @Autowired
  MappingWorker(MappingInstallation installation,ExecutionGatewayClient gateway,VerticalCursorRepository cursors,
      @Value("${ouf.ingestion.vertical.enabled:false}") boolean vertical,
      @Value("${ouf.ingestion.mapping-bundle.max-ticks-per-poll:16}") int maxTicks,
      @Value("${ouf.ingestion.mapping-bundle.max-work-ms:5000}") long maxWorkMs){
    this(installation,gateway,cursors,vertical,Clock.systemUTC(),maxTicks,maxWorkMs);
    beside=true;
  }
  // Single-step entry point for callers that inspect each durable transition.
  MappingWorker(MappingInstallation installation,ExecutionGatewayClient gateway,VerticalCursorRepository cursors,
      boolean vertical,Clock clock){
    this(installation,gateway,cursors,vertical,clock,1,5000,LotBlock.SINGLE);
  }
  MappingWorker(MappingInstallation installation,ExecutionGatewayClient gateway,VerticalCursorRepository cursors,
      boolean vertical,Clock clock,int maxTicks,long maxWorkMs){
    this(installation,gateway,cursors,vertical,clock,maxTicks,maxWorkMs,LotBlock.STANDARD);
  }
  MappingWorker(MappingInstallation installation,ExecutionGatewayClient gateway,VerticalCursorRepository cursors,
      boolean vertical,Clock clock,int maxTicks,long maxWorkMs,LotBlock block){
    positive("ouf.ingestion.mapping-bundle.max-ticks-per-poll",maxTicks);
    positive("ouf.ingestion.mapping-bundle.max-work-ms",maxWorkMs);
    this.maxTicks=maxTicks;
    passNanos=Math.multiplyExact(maxWorkMs,1_000_000L);
    this.clock=clock;
    this.cursors=cursors;
    this.installation=installation;this.gateway=gateway;
    journal=installation.journal;
    runtime=new LotRuntime(journal,this,clock,true,vertical,block);
    bulk=new LotBulkRuntime(journal,this,clock,installation.bulk);
    admissions=admissions(1,Runnable::run);
  }
  // At the start, by name: found during a pass, a wrong value would stop every lot without saying why.
  private static void positive(String property,long value){
    if(value<=0)throw new IllegalArgumentException(property+" must be greater than zero, found "+value);
  }
  private CsvAdmissions admissions(int places,Executor executor){
    return new CsvAdmissions(new CsvAdmissions.Owner(){
      @Override public List<JsonNode> page(String after,int size){return installation.waitingCsv(after,size);}
      @Override public Object inbox(){return journal.inboxStamp();}
      @Override public Set<JsonNode> published(Collection<JsonNode> scopes){return installation.authority.withdrawals.decided(scopes);}
      @Override public CsvAdmission.Turn turn(JsonNode scope){return CsvAdmission.turn(journal,scope,clock.instant().getEpochSecond());}
      @Override public boolean admit(JsonNode scope){return csv(scope);}
    },clock,places,executor);
  }
  void activate(JsonNode lot){runtime.activate(lot);}
  void revoke(JsonNode lot){runtime.revoke(lot);}
  void renew(JsonNode lot,String operation,LotRuntime.Renewal renewal){
    call(()->{runtime.renew(lot,operation,renewal,installation::verifyHumanGrant);return null;});
  }

  @Value("${ouf.ingestion.vertical.copy.enabled:false}") private boolean wholeCopy;
  @Value("${ouf.ingestion.vertical.copy.reserve-bytes:67108864}") private long copySpace;
  @Override public boolean wholeCopy(){return wholeCopy;}
  @Override public long copySpace(){return copySpace;}

  @Value("${ouf.ingestion.mapping-bundle.poll-ms:1000}") private long pollMs=1000;
  /** Admissions side by side. Each one asks the owners and may read whole national lists. */
  @Value("${ouf.ingestion.mapping-bundle.csv-admissions:4}") private int places=4;
  /** While admissions run, the pass that begins their lots does not wait for the whole interval. */
  private static final long ADMITTED_MS=200;
  private static final Duration STOP=Duration.ofSeconds(10);
  private boolean more,beside;
  private ExecutorService admitting;
  private ScheduledExecutorService listing;
  @Override public void configureTasks(ScheduledTaskRegistrar registrar){
    positive("ouf.ingestion.mapping-bundle.poll-ms",pollMs);
    positive("ouf.ingestion.vertical.copy.withdrawal-ms",withdrawalMs);
    if(beside)admitBeside();
    // Resubmit through Spring after each bounded pass so other scheduled work can run.
    registrar.addTriggerTask(()->pass(System::nanoTime,!beside),context->{
      var end=context.lastCompletion();
      return end==null?context.getClock().instant():end.plusMillis(more?0:beside && admissions.moving()?Math.min(pollMs,ADMITTED_MS):pollMs);
    });
  }
  // A step of a large lot lasts seconds and an admission waits for its owners: neither waits for the other.
  void admitBeside(int places,ExecutorService threads){
    admitting=threads;
    admissions=admissions(places,threads);
  }
  private void admitBeside(){
    require(places>0 && places<=32);
    admitBeside(places,Executors.newFixedThreadPool(places,Thread.ofPlatform().daemon().name("csv-admission-",0).factory()));
    listing=Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("csv-admissions").factory());
    listing.scheduleWithFixedDelay(()->{
      // A task that throws is never run again.
      try{admit();}
      catch(Error failure){LOG.error("ING_CSV_PUBLICATION_UNAVAILABLE",failure);}
    },0,pollMs,TimeUnit.MILLISECONDS);
  }
  @PreDestroy void stop()throws InterruptedException{
    if(listing==null)return;
    listing.shutdownNow();
    admissions.close();
    // What is running ends by itself. Interrupted, it would keep its claim until the lease expires.
    admitting.shutdown();
    if(!admitting.awaitTermination(STOP.toMillis(),TimeUnit.MILLISECONDS))admitting.shutdownNow();
  }
  private void admit(){
    try{admissions.pass();}
    catch(RuntimeException refused){LOG.warn("ING_CSV_PUBLICATION_UNAVAILABLE");}
  }
  /** Admissions and lots, one after the other on this thread. */
  void poll(){pollWithTimer(System::nanoTime);}
  void pollWithTimer(LongSupplier nanos){pass(nanos,true);}

  private void pass(LongSupplier nanos,boolean admit){
    more=false;
    if(Thread.currentThread().isInterrupted())return;
    if(admit)admit();
    if(Thread.currentThread().isInterrupted())return;
    try{
      var sources=installation.periodicSources();
      if(!sources.isEmpty())periodic(sources.get(Math.floorMod(sourceIndex++,sources.size())));
    }
    catch(RuntimeException denied){LOG.warn("ING_PERIODIC_SLOT_UNAVAILABLE");}
    if(Thread.currentThread().isInterrupted())return;
    // Only the legacy lane consumes commands from a directory scan.
    try{
      var commands=installation.authority.commands();
      if(!commands.isEmpty()){
        var request=installation.authority.command(commands.get(Math.floorMod(command++,commands.size())));
        var lot=request.required("lot");
        boolean legacy=!installation.periodicScope(lot.required("scope")) && !installation.csvScope(lot.required("scope"));
        var state=legacy?journal.read(LotJournal.partition(lot)):obj();
        if(legacy && !lot.equals(state.path("lot")) && !request.has("renewal")){
          command(request,()->activate(lot));
        }
        if(legacy && request.has("renewal")){
          var renewal=JSON.treeToValue(request.required("renewal"),LotRuntime.Renewal.class);
          String operation=str(request,"operation");
          var job=state.path("jobs").path(operation);
          if(lot.equals(state.path("lot")) && job instanceof ObjectNode waiting && LotRetry.spent(waiting)
              && job.path("session").asInt()==renewal.expectedSession())
            command(request,()->renew(lot,operation,renewal));
        }
      }
    }catch(IOException|RuntimeException refused){LOG.warn("ING_LOT_COMMAND_UNAVAILABLE");}
    withdraw();
    issues();
    // Run discovery, periodic work and commands once per pass. Rotate after
    // every claim, including the last one before a time or tick boundary.
    long started=nanos.getAsLong();
    installation.releaseIdle();
    bulk.releaseIdle();
    try{
      var ids=journal.partitions();
      var ready=new ArrayDeque<Integer>();
      for(int i=0;i<ids.size();i++)ready.addLast((next+i)%ids.size());
      int ticks=0;
      boolean opening=true;
      while(!ready.isEmpty() && ticks<maxTicks && !Thread.currentThread().isInterrupted()
          && nanos.getAsLong()-started<passNanos){
        int index=ready.removeFirst();
        next=(index+1)%ids.size();
        var id=ids.get(index);
        var head=journal.head(id);
        if(rest.resting(id,head,clock.instant().getEpochSecond())){
          try{rest.notice(id).ifPresent(this::repeat);}
          catch(RuntimeException blocked){LOG.warn("ING_LOT_PARTITION_UNAVAILABLE");}
          continue;
        }
        // The first partition is always served: a slow one cannot reopen every pass unserved.
        boolean guaranteed=opening;
        opening=false;
        try{
          var state=journal.read(id);
          if(!state.has("lot"))continue; // A first activation that never finished.
          // A late worker must not advance its successor's job in this poll.
          boolean csv=state.has("csvGrantHash");
          if(csv && admissions.busy(state.at("/lot/scope")))continue;
          if(state.path("finished").asBoolean()){
            watch.idle(id,state,clock.millis());
            if(rest.idle(id,head,state,true,clock.instant().getEpochSecond()))release(id,state);
            continue;
          }
          if(csv){
            if(!installation.csvEnabled())continue;
            if(state.has("csvVersion") && !installation.csvVersionEnabled)continue;
            if(!installation.csvLocalKeyEnabled && CsvLocalKey.present(state.at("/bundle/include")))continue;
            if(!installation.linksChoice && state.path("bundle").has("openLinksV1"))continue;
            // A committed UPDATE disappears from the list even if its response was lost.
            if(!state.has("revoked") && !CsvAdmission.completed(journal,state.required("lot"))
                && !admissions.resume(state.at("/lot/scope")))continue;
          }
          if(state.path("periodic").booleanValue() && (!installation.periodicEnabled() || pendingCheckpoint(state))){
            watch.idle(id,state,clock.millis());
            continue;
          }
          if(Thread.currentThread().isInterrupted() || !guaranteed && nanos.getAsLong()-started>=passNanos){
            next=index; // Selected but not served: it opens the next pass.
            more=ticks>0;
            return;
          }
          LotRuntime.Tick result;
          boolean groups=LotBulkRuntime.TRANSPORT.equals(state.path("transport").textValue());
          try{result=groups?bulk.step(id):runtime.step(id);}
          catch(RuntimeException unsaved){
            ticks++; // The claim may have run even if its result could not be saved.
            throw unsaved;
          }
          if(result==LotRuntime.Tick.IDLE)watch.idle(id,state,clock.millis());
          if(result!=LotRuntime.Tick.IDLE)ticks++;
          else if(rest.idle(id,head,state,!state.has("csvGrantHash") || CsvAdmission.completed(journal,state.required("lot")),
              clock.instant().getEpochSecond()))release(id,state);
          // A definitive failure yields. Send its due notice after the partition lock is released.
          if((csv || state.path("periodic").asBoolean()) && (result==LotRuntime.Tick.YIELD ||
              result==LotRuntime.Tick.IDLE && LotRetry.State.CLOSED.name().equals(str(LotNotice.of(state),"state"))))
            repeat(state.at("/lot/scope"));
          if(result==LotRuntime.Tick.CONTINUE)ready.addLast(index);
          if(result==LotRuntime.Tick.YIELD && state.has("csvGrantHash") && state.has("outcome")
              && !state.at("/jobs").has("recheck"))more=true;
        }
        catch(RuntimeException blocked){LOG.warn("ING_LOT_PARTITION_UNAVAILABLE");}
      }
      more|=ticks>0 && !ready.isEmpty();
    }catch(IOException unavailable){LOG.warn("ING_LOT_STORE_UNAVAILABLE");}
  }
  // At most one for each pass, before its time starts: owners that do not answer hold a pass for the time of one question.
  private void withdraw(){
    if(watch==null)watch=new LotWatch(withdrawalMs);
    // An answer to a replaced replica is about its own proof. The current one asks for itself.
    try{watch.next(clock.millis()).filter(one->!one.periodic() || localReplica(one.lot())).ifPresent(one->runtime.withdrawal(one.lot()));}
    catch(RuntimeException unknown){LOG.warn("ING_LOT_WITHDRAWAL_UNAVAILABLE");}
  }
  // One publication for each pass. What cannot be written now stays in its queue.
  private void issues(){
    try{
      var waiting=LotNotice.waitingIssues(journal);
      if(waiting.isEmpty())return;
      var scope=waiting.get(Math.floorMod(issue++,waiting.size()));
      LotNotice.deliverIssue(journal,scope,clock,event->cursors.csvIssue(scope,event));
      LotNotice.issuesDelivered(journal,scope);
    }catch(RuntimeException unavailable){LOG.warn("ING_LOT_NOTICE_UNAVAILABLE");}
  }
  private int issue;
  // Only a new commit can move this lot again: keep nothing of it in memory.
  private void release(String id,JsonNode state){
    journal.forget(id);
    proofs.forget(id);
    installation.release(id);
    bulk.closed(id,state);
  }
  private static boolean pendingCheckpoint(JsonNode state){
    var job=state.at("/jobs/checkpoint");
    return job.has("token") || job.path("reconciling").asBoolean();
  }

  // CHECKED -> REQUESTED -> PROJECTED -> ACTIVE. The request, not the directory scan,
  // owns both UUIDs. A lost POST reply is reconciled with exactly the same H(body).
  // False when the publication has not arrived.
  private boolean csv(JsonNode scope){
    var admission=new CsvAdmission(journal,scope,clock);
    if(!admission.apply(Event.FOUND)){
      repeat(scope);
      return true;
    }
    try(var round=installation.authority.begin(null)){
      return call(()->{
        var csv=installation.admitting(scope);
        return ExchangeScope.run(installation.exchange(csv.proof().body()),()->admit(scope,admission,round,csv));
      });
    }catch(RuntimeException failure){
      admission.failed(failure,()->installation.authority.admissionClosure(scope));
      if(failure instanceof MappingWithdrawals.Unreadable)tell(scope);
      throw failure;
    }
  }

  // This wait asks the owners nothing, so no check carries its notice.
  private void tell(JsonNode scope){
    try{LotNotice.tell(journal,scope,()->installation.authority.announce(scope));}
    catch(RuntimeException unsent){LOG.warn("ING_LOT_NOTICE_UNAVAILABLE");}
  }
  // A closed lot performs no further check. Repeat its state, so that a lost message does not hide the stop.
  private void repeat(JsonNode scope){
    if(LotNotice.repeat(journal,scope,clock.instant().getEpochSecond()))installation.announce(scope);
  }
  @Override public LotFailure.Reason closure(JsonNode lot){return installation.authority.closure(lot,clock.instant());}
  @Override public void report(JsonNode state){
    if(!state.has("csvGrantHash") && !state.path("periodic").asBoolean())return;
    try{
      var notice=LotNotice.of(state);
      long now=clock.instant().getEpochSecond();
      LotNotice.save(journal,state.at("/lot/scope"),state.at("/lot/lotId"),notice,now);
      if(state.has("csvGrantHash"))
        LotNotice.csvIncident(journal,state.at("/lot/scope"),notice,LotNotice.exhausted(state),now);
    }catch(RuntimeException unsaved){LOG.warn("ING_LOT_NOTICE_UNAVAILABLE");}
  }

  private boolean admit(JsonNode scope,CsvAdmission fence,MappingDecisions.Round round,CsvPublication csv){
    fence.apply(Event.READ,arr().add(csv.proof().hash()).add(csv.partition()).add(csv.binding()));
    var authority=installation.authority;
    var publication=authority.withdrawals.publication(csv);
    if(publication.isEmpty()){
      fence.apply(Event.ABSENT);
      return false;
    }
    var reader=installation.csvReader();
    reader.run();
    var intent=obj().put("publicationId",publication.get().toString()).put("preflightHash",csv.proof().hash());
    fence.apply(Event.PUBLISHED,intent);
    var commandKey=CsvPublication.commandKey(scope);
    var saved=journal.control(commandKey,ObjectNode::deepCopy);
    JsonNode request;
    if(saved.has("request")){
      require(intent.equals(saved.required("intent")));
      request=saved.required("request");
      require(h(request).equals(str(saved,"requestHash")));
      var assigned=request.required("lot");
      require(request.equals(csv.request(publication.get(),request.required("base"),
          PeriodicAssent.id(assigned,"lotId"),PeriodicAssent.id(assigned,"ingestionRunId"))));
    }else{
      var head=installation.csvHead(csv);
      request=csv.request(publication.get(),head,UUID.randomUUID(),UUID.randomUUID());
      releaseStuck(csv,request.required("lot"));
      CsvSuccession.check(journal,csv,request,journal.read(LotJournal.partition(request.required("lot"))));
      fence.commit(check->journal.control(commandKey,s->{
        require(saved.equals(s));
        check.run();
        reader.run();
        CsvPublication.transition(s,Stage.REQUESTED);
        s.put("requestHash",h(request)).set("intent",intent);
        s.set("request",request);
        return null;
      }));
      fence.apply(Event.REQUESTED);
    }
    var lot=request.required("lot");
    var prior=journal.read(LotJournal.partition(lot));
    if(lot.equals(prior.path("lot"))){
      require(!prior.has("revoked") && prior.has("csvGrantHash"));
      verifyJournal(prior,null);
      if(csv.versioned())journal.csvOrigin(lot);
      completeCsv(csv,request,fence);
      return true;
    }
    if(releaseStuck(csv,lot))prior=journal.read(LotJournal.partition(lot));
    CsvSuccession.check(journal,csv,request,prior);
    if(csv.versioned() && saved.has("request"))CsvSuccession.sameHead(request,installation.csvHead(csv));
    require(csv.equals(installation.admitting(scope)) && request.required("publicationId").equals(intent.required("publicationId")));
    var live=installation.live(csv);
    var pair=installation.csvPair(request,submit->fence.commit(check->{
      require(publication.equals(authority.withdrawals.publication(csv)));
      authority.preventive(live,()->{
        check.run();
        submit.run();
      });
    }));
    var projected=authority.projectCsv(csv,live,request,pair,action->fence.commit(check->{
      require(csv.equals(installation.admitting(scope)));
      check.run();
      reader.run();
      action.run();
      advanceCsv(request,Stage.PROJECTED,check);
    }));
    var plan=installation.verify(lot);
    require(plan.csv && installation.checked(csv,plan));
    // The same grant, with the validity that the owners give it now.
    var grant=authority.run(lot,LotRuntime.READ);
    require(projected.equals(grant));
    authority.installed(lot,grant);
    boolean groups=bulk.chosen(plan);
    if(csv.versioned())CsvSuccession.sameHead(request,installation.csvHead(csv));
    fence.commit(check->{
      require(csv.equals(installation.admitting(scope)));
      authority.commit(grant,()->runtime.activateCsv(csv,grant,groups,()->{check.run();reader.run();}));
    });
    round.consumed();
    completeCsv(csv,request,fence);
    return true;
  }

  /**
   * An attempt stopped for ever keeps the place of the next one until the service that promotes says that it never will.
   * UDP alone closes a comparison, by itself after its time. Every other answer leaves the place taken.
   */
  private boolean releaseStuck(CsvPublication csv,JsonNode next){
    if(!csv.versioned())return false;
    String id=LotJournal.partition(next);
    var prior=journal.read(id);
    if(next.equals(prior.path("lot")) || !CsvSuccession.stuck(prior,clock.instant().getEpochSecond()))return false;
    JsonNode terminal;
    try{
      installation.csvLists(CsvSuccession.question(prior.required("csvVersion")));
      return false;
    }catch(CsvVersion.Refused refused){terminal=refused.terminal;}
    if(terminal==null)return false;
    return journal.always(id,s->{
      if(!s.equals(prior))return false;
      CsvSuccession.release(s,terminal);
      return true;
    }).value();
  }

  private void advanceCsv(JsonNode request,Stage stage,Runnable check){
    journal.control(CsvPublication.commandKey(request.at("/lot/scope")),s->{
      require(request.equals(s.required("request")));
      check.run();
      CsvPublication.transition(s,stage);
      return null;
    });
  }

  private void completeCsv(CsvPublication csv,JsonNode request,CsvAdmission fence){
    var reader=installation.csvReader();
    fence.commit(check->advanceCsv(request,Stage.ACTIVE,()->{check.run();reader.run();}));
    fence.apply(Event.ACTIVE,request);
    // Same conditional update on replay. COALESCE preserves the original activation.
    var lot=request.required("lot");
    var grant=installation.authority.run(lot,LotRuntime.READ);
    installation.authority.installed(lot,grant);
    // Revalidate the claim after the GETs. SQL may block or lose its reply:
    // never hold the admission or withdrawal locks across the update.
    fence.commit(check->installation.authority.commit(grant,check));
    installation.activated(csv);
    fence.apply(Event.CONFIRMED);
    fence.apply(Event.COMPLETE);
  }

  // Persist the lookup before the first effect. A restarted worker must find the same
  // operation and its budget even when PostgreSQL cannot answer a discovery query.
  private void periodic(PeriodicProfile.Source source){
    var index=arr().add("periodic-current").add(source.tenant()).add(source.id()).add(source.typeCode());
    var before=journal.control(index,ObjectNode::deepCopy);
    var scope=before.has("request")?before.at("/request/lot/scope"):before.path("lastScope");
    if(installation.periodicEnabled() && scope.isObject() && source.matches(scope)){
      try{LotNotice.deliverIssue(journal,scope,clock,event->cursors.periodicIssue(scope,event));}
      catch(RuntimeException unavailable){LOG.warn("ING_LOT_NOTICE_UNAVAILABLE");}
    }
    JsonNode request;
    if(!before.has("request")){
      var selected=installation.next(source);
      if(selected.isEmpty())return;
      var candidate=selected.get();
      require(source.matches(candidate.at("/lot/scope")));
      request=journal.control(index,s->{
        require(before.equals(s));
        s.set("request",candidate);
        return s.required("request");
      });
    }else request=before.required("request");
    var lot=request.required("lot");
    require(source.matches(lot.required("scope")));
    var state=journal.read(LotJournal.partition(lot));
    boolean activated=lot.equals(state.path("lot"));
    if(activated && !state.path("finished").booleanValue()){
      if(!pendingCheckpoint(state))return;
      runtime.reconcileCheckpoint(lot,(snapshot,proof)->{
        var slot=readSlot(request);
        if(!slot.complete()){
          require("RUNNING".equals(slot.state()));
          return Optional.empty();
        }
        require(slot.outcome().equals(str(snapshot.required("outcome"),"outcomeHash")));
        var grant=call(()->installation.closingGrant(slot,proof,snapshot));
        return Optional.of(commit->installation.authority.commit(grant,commit));
      });
      return;
    }
    if(!activated && !installation.periodicEnabled())return;
    var key=arr().add(activated?"periodic-close":"periodic-start").add(h(request));
    if(installation.periodicEnabled()){
      try{repeat(lot.required("scope"));}
      catch(RuntimeException unavailable){LOG.warn("ING_LOT_NOTICE_UNAVAILABLE");}
    }
    attempt(key,request,!activated,activated && state.path("journalVersion").asInt()==2,(fence,opening)->{
      if(!activated){
        var slot=opening;
        require(!slot.complete());
        JsonNode grant;
        try(var round=installation.authority.begin(null)){
          grant=installation.install(slot,write->fence.commit(check->write.run()));
        }
        CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lot",lot);
        fence.commit(check->installation.start(slot,grant,check));
        require(grant.equals(installation.authority.run(lot,LotRuntime.READ)));
        // SQL may have returned after expiry. Fence publication separately, including the journal write.
        fence.commit(check->installation.authority.commit(grant,
            ()->installation.current(()->runtime.activatePeriodic(grant,check))));
        return;
      }
      require(state.path("periodic").booleanValue() && !state.has("revoked"));
      String proof=LotRuntime.checkpointProof(state);
      require(proof.equals(str(state.at("/jobs/checkpoint"),"receipt")));
      String outcome=str(state.required("outcome"),"outcomeHash");
      if(installation.reconciled(request,proof,outcome))return;
      var slot=readSlot(request);
      require(slot.complete() && slot.outcome().equals(outcome));
      var grant=installation.closingGrant(slot,proof,state);
      var receipt=installation.receipt(slot,grant);
      require(grant.equals(installation.authority.run(lot,LotRuntime.READ)));
      fence.commit(check->journal.update(LotJournal.partition(lot),current->{
        require(!current.has("revoked") && current.equals(state));
        check.run();
        installation.reconcile(grant,proof,slot.outcome(),receipt);
        return null;
      }));
    });
    if(activated && journal.control(key,s->h(request).equals(s.path("done").asText())))
      journal.control(index,s->{
        if(request.equals(s.path("request"))){
          s.set("lastScope",lot.required("scope"));
          s.put("lastClosed",h(request)).remove("request");
        }
        return null;
      });
  }

  private PeriodicRunRepository.Slot readSlot(JsonNode request){
    var slot=slot(request.required("lot"));
    require(request.equals(slot.request()));
    return slot;
  }

  // The slot needs a reservation still valid, and past the day of the grant its owners renew it only if someone asks.
  // So the question comes first, within the attempt that is reading the slot: its waits also space the questions.
  private PeriodicRunRepository.Slot slot(JsonNode lot){
    installation.authority.overdue(lot).ifPresent(grant->ExchangeScope.run(installation.exchange(grant),()->call(()->{
      installation.authority.confirm(grant);
      return null;
    })));
    return installation.slot(PeriodicAssent.id(lot,"ingestionRunId"));
  }

  // Admission has no lot file yet. Fence and charge its own attempt before either owner call.
  private void command(JsonNode request,Runnable action){
    var lot=request.required("lot");
    var key=arr().add("admission").add(lot.required("scope")).add(lot.required("sequenceNo"));
    if(request.has("renewal"))key.add(request.required("operation")).add(request.at("/renewal/expectedSession"));
    attempt(key,request,false,false,(fence,unused)->{
      try(var round=installation.authority.begin(null)){
        installation.authority.confirmCommand(request);
        action.run();
      }
    });
  }

  @FunctionalInterface private interface Fence {
    void commit(Consumer<Runnable> action);
  }
  private void attempt(JsonNode key,JsonNode request,boolean opening,boolean controlled,
      java.util.function.BiConsumer<Fence,PeriodicRunRepository.Slot> work){
    boolean enabled=installation.exchangesEnabled();
    String token=UUID.randomUUID().toString();
    long now=clock.instant().getEpochSecond();
    boolean acquired=journal.control(key,s->{
      LotRetry.reopen(s,now);
      // The previous version kept the token of a paused command.
      if(s.has("stop") || s.has("done") || s.path("due").asLong()>now)return false;
      if(enabled && request.has("dueAt")){
        if(LotRetry.state(s,now)!=LotRetry.State.READY)return false;
        // An older command may already be spent before its first profile-aware claim.
        if(controlled || opening && !s.has("codelistV1") && (s.path("attempts").asInt()>=RetryPolicy.ATTEMPTS
            || now-s.path("start").asLong(now)>=RetryPolicy.SECONDS))s.put("codelistV1",true);
      }
      if(request.has("dueAt")){
        if(!localReplica(request.required("lot")) || LotRetry.state(s,now)!=LotRetry.State.READY)return false;
        s.put("periodic",true);
      }
      LotRetry.claim(s,token,now,90,enabled);
      return true;
    });
    if(!acquired)return;
    try(var generation=request.has("dueAt")?new PeriodicAttempt():null){
      // Grant requests have no extensions field. Select the policy from the
      // frozen slot, never from the (possibly missing) response.
      var slot=opening?readSlot(request):null;
      boolean exchange=enabled && (opening?installation.exchange(slot.preflight().body()):controlled);
      if(enabled && opening)journal.control(key,s->{
        require(token.equals(s.path("token").asText()));
        checkDeadline(s);
        s.put("codelistV1",exchange);
        if(exchange && CodelistV2Exchange.selected(slot.preflight().body()))s.put("codelistV2",true);
        return null;
      });
      ExchangeScope.run(exchange,()->call(()->{
        work.accept(commit->journal.control(key,s->{
          require(token.equals(s.path("token").asText()) && !s.has("stop") && !s.has("done"));
          checkDeadline(s);
          commit.accept(()->checkDeadline(s));
          return null;
        }),slot);
        return null;
      }));
      journal.control(key,s->{
        if(token.equals(s.path("token").asText())){
          if(request.has("dueAt"))checkDeadline(s);
          boolean resumed=s.has("reason");
          LotRetry.progress(s);
          if(resumed && request.has("dueAt"))reportCommand(request,s);
          s.put("done",h(request)).remove("reconciling");
        }
        return null;
      });
    }catch(RuntimeException failure){
      journal.control(key,s->{
        if(!token.equals(s.path("token").asText()))return null;
        long at=clock.instant().getEpochSecond();
        boolean ambiguous=request.has("dueAt") && DatabaseFailure.classify(failure)!=DatabaseFailure.Kind.OTHER;
        var verdict=request.has("dueAt")?LotFailure.of(failure,()->closure(request.required("lot"))).periodic(failure)
            :LotFailure.of(failure);
        if(verdict.definitive())LotRetry.close(s,verdict.reason(),at);
        else{
          if(ambiguous || request.has("dueAt") && at>=s.path("due").asLong())
            s.put("reconciling",true);
          LotRetry.pause(s,verdict,at);
        }
        if(request.has("dueAt"))reportCommand(request,s);
        return null;
      });
      throw failure;
    }
  }
  private void reportCommand(JsonNode request,JsonNode job){
    var state=obj().put("periodic",true);
    state.set("lot",request.required("lot"));
    state.putObject("jobs").set("command",job);
    report(state);
  }
  private void checkDeadline(JsonNode attempt){
    if(clock.instant().getEpochSecond()>=LotFeed.position(attempt.required("due")))
      throw new LotRuntime.Transient(null);
  }
  private static <T> T call(Supplier<T> request){
    try{return request.get();}
    catch(RuntimePorts.GatewayFailure f){
      if(f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE)throw new LotRuntime.Transient(f.retryAfter().orElse(null),f);
      throw f;
    }
  }
  @Override public boolean exchangesEnabled(){return installation.exchangesEnabled();}
  @Override public MappingDecisions.Round begin(String head){return installation.authority.begin(head);}
  // A replica still using the retired leaf must not consume every due attempt.
  // Expiry or a missing database still goes through the normal, charged renewal path.
  @Override public boolean localReplica(JsonNode lot){
    try{return installation.local(installation.reservations().read(lot.required("scope"),false));}
    catch(LotRuntime.Transient | org.springframework.dao.DataAccessException unavailable){return true;}
  }
  @Override public LotJournal.Change<LotRuntime.Tick> periodicCommit(Supplier<LotJournal.Change<LotRuntime.Tick>> write){
    var saved=new java.util.concurrent.atomic.AtomicReference<LotJournal.Change<LotRuntime.Tick>>();
    installation.current(()->saved.set(write.get()));
    return saved.get();
  }
  @Override public void committed(String id,String before,String after){proofs.committed(id,before,after);}
  @Override public void verifyJournal(JsonNode state,PeriodicGeneration assigned){verifyJournal(state,assigned,null);}
  // Reservation, approval, permission and withdrawal are checked at every job, whatever is proven of the journal.
  @Override public void verifyJournal(JsonNode state,PeriodicGeneration assigned,String head){
    var lot=state.required("lot");
    require(installation.periodicScope(lot.required("scope"))==(assigned!=null));
    if(assigned==null){
      var scope=lot.required("scope");
      require(installation.csvScope(scope)==state.has("csvGrantHash"));
      if(state.has("csvGrantHash")){
        var csv=installation.csv(scope);
        var grant=csvGrant(csv,state);
        // A lot in groups has no rows here to prove: its own runtime compares them with the declared hashes.
        if(state.has("transport"))return;
        boolean local=csv.binding().has("localKeyLabels");
        if((local || csv.versioned()) && !state.has("bundle")){
          // Only the initial verify job may run without the frozen bundle.
          CsvLocalKey.matches(state.path("jobs").size()==1 && state.at("/jobs/verify").isObject()
              && !state.at("/jobs/verify").has("receipt") && state.path("rows").isEmpty()
              && state.path("pages").isEmpty() && !state.has("outcome"));
        }
        if(state.has("bundle")){
          require(local==CsvLocalKey.present(state.at("/bundle/include")));
          if(local || csv.versioned()){
            var bundle=state.required("bundle");
            proofs.prove(LotJournal.partition(lot),head,installation.authority.assetStamp(grant),state,csv.binding(),grant,()->new CsvLocalKey.Replay(bundle,csv.binding(),
                grant,installation.authority.checkedLocalCsv(grant,bundle),installation.codelists,csv.versioned()?asset(grant):null));
          }
        }
        if(state.has("outcome"))verifyCsvHead(csv,grant,state);
      }
      return;
    }
    require(installation.periodicEnabled());
    var slot=slot(lot);
    slot.checkJournal(state,assigned);
    require("RUNNING".equals(slot.state()) || slot.complete() && state.at("/jobs/checkpoint").isObject());
    var pinned=installation.authority.pinned(slot.request()).orElseThrow(LotJson::invalid).required("grant");
    // After its day the same grant works only with the validity that the owners give it now.
    var grant=installation.authority.expired(Instant.parse(str(pinned,"expiresAt")))
        ?call(()->installation.authority.run(lot,LotRuntime.READ)):pinned;
    require(pinned.equals(grant));
    assigned.bind(state,grant);
    PeriodicAssent.bind(slot.issuer(grant),slot.request(),grant,Clock.systemUTC().instant());
    installation.authority.installed(lot,grant);
  }

  private JsonNode csvGrant(CsvPublication csv,JsonNode state){
    installation.csvReader().run();
    var lot=state.required("lot");
    var request=journal.control(CsvPublication.commandKey(lot.required("scope")),s->s.required("request"));
    require(lot.equals(request.required("lot")) && !state.path("vertical").booleanValue());
    var pair=installation.authority.pinned(request).orElseThrow(LotJson::invalid);
    var grant=installation.authority.resume(csv,request,pair,clock.instant());
    require(h(grant).equals(str(state,"csvGrantHash")));
    require(csv.versioned()==state.has("csvVersion"));
    if(csv.versioned()){
      require(grant.required("base").equals(state.required("csvBase")));
      for(String k:List.of("csvVersion","csvHeader","csvAssetHash"))require(csv.binding().required(k).equals(state.required(k)));
    }
    installation.authority.installed(lot,grant);
    return grant;
  }
  @Override public JsonNode grant(JsonNode state){
    var scope=state.at("/lot/scope");
    require(state.has("csvGrantHash") && installation.csvScope(scope) && !installation.periodicScope(scope));
    return csvGrant(installation.csv(scope),state);
  }
  @Override public JsonNode asset(JsonNode grant){return installation.authority.deliveryAsset(str(grant,"candidateHash"));}
  @Override public Object stamp(JsonNode grant){return installation.authority.assetStamp(grant);}
  @Override public byte[] file(JsonNode state,MappingPlan plan,LotRuntime.Dispatch dispatch){
    return call(()->installation.file(state,plan,dispatch));
  }
  @Override public Supplier<JsonNode> send(JsonNode lot,LotBulkContract.Request request,LotRuntime.Dispatch dispatch){
    var grant=call(()->installation.authority.run(lot,request.route().scope));
    installation.authority.installed(lot,grant);
    var credentials=installation.executionCredentials(grant,dispatch);
    var reply=call(()->gateway.startBulk(request,credentials,java.time.Duration.ofSeconds(installation.bulk.requestSeconds())));
    return ()->call(reply);
  }
  @Override public boolean promoted(JsonNode state){
    var grant=grant(state);
    var head=call(()->installation.csvHead(installation.csv(state.at("/lot/scope"))));
    if(grant.required("base").equals(head))return false;
    PeriodicAssent.promoted(grant,state.required("outcome"),head);
    return true;
  }
  @Override public int availableGroups(){return gateway==null?Integer.MAX_VALUE:gateway.availableGroups();}

  // Check UDP on replay and before closure, even if both decision producers still see the base.
  private void verifyCsvHead(CsvPublication csv,JsonNode grant,JsonNode state){
    boolean replay=state.required("jobs").valueStream().anyMatch(job->job.has("token")
        && (job.path("attempts").asInt()>1 || job.has("session")));
    if(!replay && !LotRuntime.closingCsv(state))return;
    var head=call(()->installation.csvHead(csv));
    if(csv.versioned() && LotRuntime.closingCsv(state) && grant.required("base").equals(head))
      throw new LotRuntime.Transient(null);
    if(!grant.required("base").equals(head))PeriodicAssent.promoted(grant,state.required("outcome"),head);
  }
  @Override public void authorize(JsonNode lot,String capability){
    call(()->{installation.authorize(lot,capability);return null;});
  }
  @Override public MappingPlan verify(JsonNode lot){
    var plan=call(()->installation.verify(lot));
    if(!plan.csv){
      var grant=call(()->installation.authority.run(lot,LotRuntime.READ));
      claim(lot,grant,plan.execution);
    }
    return plan;
  }
  private VerticalCursorRepository.Lease claim(JsonNode lot,JsonNode grant,ExecutionBundle bundle){
    String key=LotJournal.partition(lot);
    var prior=leases.get(key);
    if(prior!=null && !cursors.liveLot(prior))leases.remove(key);
    var lease=cursors.claimLot(lot,grant,bundle,worker,leases.get(key));
    leases.put(key,lease);
    return lease;
  }
  @Override public void lease(JsonNode lot){
    var plan=call(()->installation.verify(lot));
    require(!plan.csv);
    claim(lot,call(()->installation.authority.run(lot,LotRuntime.READ)),plan.execution);
  }
  @Override public long basePage(JsonNode lot){
    var lease=leases.get(LotJournal.partition(lot));
    if(lease==null || !cursors.liveLot(lease))throw new LotRuntime.Transient(null);
    return cursors.state(lease).confirmed();
  }
  @Override public LotRuntime.Page read(JsonNode lot,MappingPlan plan,String after,LotRuntime.Dispatch dispatch){
    var before=leases.get(LotJournal.partition(lot));
    var page=call(()->installation.page(lot,plan,after,dispatch));
    if(!plan.csv && installation.periodicScope(lot.required("scope"))){
      if(before==null || !cursors.liveLot(before))throw new LotRuntime.Transient(null);
      if(after==null)cursors.requireNewSnapshot(before,str(page.position().required("snapshot"),"snapshotId"));
    }
    return page;
  }
  @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,LotRuntime.Dispatch dispatch){
    return call(()->installation.metadata(lot,ordinal,row,contribution,dispatch));
  }
  @Override public LotRuntime.Raw raw(JsonNode lot){
    var writes=call(()->installation.raw(lot));
    return (ordinal,row,contribution,dispatch)->{
      var write=call(()->writes.start(ordinal,row,contribution,dispatch));
      return ()->call(write);
    };
  }
  @Override public LotRuntime.Handoffs handoffs(JsonNode lot){
    var grant=call(()->installation.authority.run(lot,LotRuntime.WRITE));
    installation.authority.installed(lot,grant);
    return (document,key,fileHash,dispatch)->{
      require(lot.equals(document.required("lot")));
      if(dispatch!=LotRuntime.Dispatch.DIRECT && !grant.has("dueAt"))require(str(grant.required("fileProof"),"fileHash").equals(fileHash));
      var credentials=installation.executionCredentials(grant,dispatch);
      var reply=call(()->gateway.startLot(LotRuntime.HANDOFF,document,key,credentials,fileHash));
      return ()->call(reply);
    };
  }
  @Override public int available(boolean raw){return gateway==null?Integer.MAX_VALUE:gateway.available(raw);}
  @Override public int maxOutcomeBytes(){return installation.bulk.maxOutcomeBytes();}
  @Override public void forecast(JsonNode state,MappingPlan plan,LotRuntime.Dispatch dispatch){
    var forecast=new LotForecast(plan,journal.limit(),maxOutcomeBytes());
    if(!forecast.needed())return;
    var lot=state.required("lot");
    byte[] csv=file(state,plan,dispatch);
    var changes=MappingInput.listChanges(grant(state));
    forecast.check(lot,csv,changes,evidence(lot),clock);
  }
  @Override public LotQuality.Evidence evidence(JsonNode lot){return installation.evidence(lot);}
  @Override public JsonNode send(String route,JsonNode document,String key,String fileHash,LotRuntime.Dispatch dispatch){
    if(dispatch!=LotRuntime.Dispatch.DIRECT){
      var lot=document.required("lot");
      String scope=switch(route){
        case LotRuntime.HANDOFF -> LotRuntime.WRITE;
        case LotRuntime.UDP -> LotRuntime.UDP_WRITE;
        case LotRuntime.ONBOARDING -> LotRuntime.ONBOARDING_WRITE;
        default -> throw invalid();
      };
      var grant=call(()->installation.authority.run(lot,scope));
      installation.authority.installed(lot,grant);
      if(LotRuntime.HANDOFF.equals(route) && !grant.has("dueAt"))require(str(grant.required("fileProof"),"fileHash").equals(fileHash));
      var credentials=installation.executionCredentials(grant,dispatch);
      return call(()->gateway.postLot(route,document,key,credentials,fileHash));
    }
    return call(()->gateway.postLot(route,document,key,installation.credentials,fileHash));
  }
  @Override public JsonNode outcomes(JsonNode lot,String after){
    return call(()->gateway.lotOutcomes(lot,after,installation.credentials));
  }
  @Override public void checkpoint(JsonNode state,String proof){
    var lot=state.required("lot");
    var grant=call(()->installation.authority.run(lot,LotRuntime.WRITE));
    installation.authority.installed(lot,grant);
    var plan=call(()->installation.verify(lot));
    require(!plan.csv && plan.bundle.equals(state.required("bundle")));
    if(grant.has("dueAt"))PeriodicGeneration.verifyExclusions(state,plan);
    require(grant.equals(call(()->installation.authority.run(lot,LotRuntime.WRITE))));
    var key=LotJournal.partition(lot);
    boolean replay=cursors.recordedLot(lot);
    var lease=replay?null:claim(lot,grant,plan.execution);
    if(grant.has("dueAt")){
      PeriodicGeneration.journal(state).bind(state,grant);
      if(!replay)require(basePage(lot)==PeriodicGeneration.saved(state).basePage());
      var head=call(()->installation.head(lot));
      PeriodicAssent.promoted(grant,state.required("outcome"),head);
      require(grant.equals(call(()->installation.authority.run(lot,LotRuntime.WRITE))));
      // Do not turn a lease lost during the head/decision calls into a fresh acquisition.
      if(!replay)require(lease.equals(cursors.claimLot(lot,grant,plan.execution,worker,lease)));
    }
    var currentLease=lease;
    // No HTTP under a journal lock. Recheck the operation token and local veto at the SQL boundary.
    journal.update(key,current->{
      var job=current.at("/jobs/checkpoint");
      require(!current.has("revoked") && str(job,"token").equals(str(state.at("/jobs/checkpoint"),"token"))
          && proof.equals(LotRuntime.checkpointProof(current)));
      checkDeadline(job);
      installation.authority.commit(grant,()->cursors.commitLot(current,grant,plan.execution,proof,currentLease));
      return null;
    });
    leases.remove(key);
  }
  @Override public JsonNode conclusions(JsonNode lot,String id){
    if(!id.startsWith("api:")){
      var grant=call(()->installation.authority.run(lot,LotRuntime.WRITE));
      installation.authority.installed(lot,grant);
      var credentials=installation.executionCredentials(grant,submit->submit.run());
      return call(()->gateway.lotConclusions(id,credentials));
    }
    return call(()->gateway.lotConclusions(id,installation.credentials));
  }
}
