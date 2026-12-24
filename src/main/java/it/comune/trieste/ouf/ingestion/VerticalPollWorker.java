package it.comune.trieste.ouf.ingestion;

import java.time.*;
import java.util.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name="ouf.ingestion.vertical.enabled",havingValue="true")
public class VerticalPollWorker {
  private final VerticalCursorRepository cursors;
  private final RunExecutionRepository runs;
  private final RunStateRepository states;
  private final CanonicalRecordPipeline pipeline;
  private final RuntimePorts.UdpOutcomePort outcomes;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-v1-enabled:false}")
  private boolean codelists;
  private final UUID workerInstance;
  @Autowired
  public VerticalPollWorker(VerticalCursorRepository cursors,RunExecutionRepository runs,RunStateRepository states,
      CanonicalRecordPipeline pipeline,RuntimePorts.UdpOutcomePort outcomes){
    this(cursors,runs,states,pipeline,outcomes,UUID.randomUUID());
  }
  VerticalPollWorker(VerticalCursorRepository cursors,RunExecutionRepository runs,RunStateRepository states,
      CanonicalRecordPipeline pipeline,RuntimePorts.UdpOutcomePort outcomes,UUID workerInstance){
    this.cursors=cursors;this.runs=runs;this.states=states;this.pipeline=pipeline;this.outcomes=outcomes;
    this.workerInstance=workerInstance;
  }
  static VerticalPollWorker requireEnabled(ObjectProvider<VerticalPollWorker> vertical){
    var worker=vertical==null?null:vertical.getIfAvailable();
    if(worker==null)throw new IllegalStateException("ING_API_OUTCOMES_REQUIRED");
    return worker;
  }
  void poll(VerticalSourceAdapter adapter,ExecutionBundle b,RunExecutionRepository.Claim claim,String correlation){
    var profile=VerticalSourceAdapter.profile(b);
    var lease=cursors.acquire(claim,b,profile);
    if(lease.isEmpty()){runs.release(claim);return;}
    var l=lease.get();
    try{
      Slice result;
      try{result=ExchangeScope.run(codelists && CodelistIndexCache.vertical(b),()->slice(adapter,b,profile,l,correlation));}
      catch(CodelistExchange.Refusal refused){result=block(l,refused.getMessage().replaceFirst("^ING_",""));}
      catch(SecurityException policy){
        if(!codelists || !CodelistIndexCache.vertical(b) || !LotFailure.policyUnavailable(policy))throw policy;
        cursors.transientFailure(l,"ING_CODELIST_POLICY",null);
        result=Slice.MORE;
      }
      catch(LotRuntime.Transient unavailable){
        cursors.transientFailure(l,CodelistMemory.tooLarge(unavailable)?CodelistMemory.TOO_LARGE:"ING_CODELIST_DEPENDENCY",unavailable.after);
        result=Slice.MORE;
      }
      if("WATERMARK".equals(profile.mode()))cursors.finishWatermarkSlice(l);
      switch(result){
        case PAUSED -> { /* The delivery owner was fenced and paused in the reconciliation transaction. */ }
        case MORE -> runs.release(claim);
        case WAIT -> runs.awaitVerticalOutcome(claim);
        case FIRST_COMPLETE -> { /* Checkpoint attestation and run drain were committed together. */ }
        case END -> {runs.inputExhausted(claim);runs.completeDrained();}
        case BLOCKED -> {
          var state=cursors.state(l);
          if("SCHEMA_CHANGED".equals(state.block())){
            // Let previously staged pages drain. The scope remains frozen across every subsequent slot.
            if(cursors.timeZero(l))runs.awaitVerticalOutcome(claim);
            else{runs.inputExhausted(claim);runs.completeDrained();}
          }else if(!Set.of("RETRY_EXHAUSTED","SCHEMA_INCOMPATIBLE").contains(state.block()))runs.pause(claim,"ING_"+state.block());
        }
        // A durable block found by an earlier run already paused that run with its HUMAN decision. Later slots
        // neither consume nor add one paused run per poll: they end at once and the open incident stays the evidence.
        case BLOCKED_BEFORE -> {runs.inputExhausted(claim);runs.completeDrained();}
      }
    }finally{cursors.release(l);}
  }
  private enum Slice { MORE, WAIT, FIRST_COMPLETE, END, BLOCKED, BLOCKED_BEFORE, PAUSED }
  private Slice slice(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,String correlation){
    long deadline=System.nanoTime()+Duration.ofSeconds(45).toNanos();
    // Schema observation includes the already admitted handoffs. A terminal scope awaits a governed decision.
    var state=cursors.state(l);
    boolean drainingGap=gapBlock(state.block()) && cursors.snapshot(l).isEmpty() && cursors.hasOpenOccurrences(l);
    boolean resolving=outcomeBlock(state.block())||drainingGap;
    if(state.block()!=null && !"SCHEMA_CHANGED".equals(state.block()) && !resolving){
      return Slice.BLOCKED_BEFORE;
    }
    if(!state.binding().equals(b.bindingRef()))return block(l,"SOURCE_BINDING_CHANGED");
    if(!drainingGap && !state.epoch().equals(p.epoch()))return epochChanged(l,p.epoch());
    String publication=CanonicalRecordPipeline.bundleRef(b);
    var claim=l.claim();
    if(!p.snapshotBootstrap() && "FULL_SNAPSHOT".equals(states.run(claim.runId()).get("phase")))
      states.advancePhase(claim.runId(),"CATCH_UP");
    boolean controlled=CodelistIndexCache.vertical(b);
    if(!(controlled?cursors.beginRead(l,true):cursors.beginRead(l)))
      return "RETRY_EXHAUSTED".equals(cursors.state(l).block())?Slice.BLOCKED:controlled?Slice.MORE:Slice.END;
    if(controlled)pipeline.validateConfiguration(b);
    if("WATERMARK".equals(p.mode()))cursors.beginWatermarkSlice(l,workerInstance);
    var read=readOutcomes(b,l,deadline);
    if(read!=null)return read;
    if(drainingGap)
      return !cursors.completeOutcomeRead(l)?Slice.BLOCKED:cursors.hasOpenOccurrences(l)?Slice.WAIT:Slice.BLOCKED_BEFORE;
    if(outcomeBlock(cursors.state(l).block()))return cursors.completeOutcomeRead(l)?Slice.WAIT:Slice.BLOCKED;
    if(cursors.draining(l))return cursors.completeRead(l)?Slice.END:Slice.BLOCKED;
    var snapshot=cursors.snapshot(l);
    boolean restartSnapshot=cursors.schemaSuspension(l).filter(s->"SNAPSHOT".equals(s.mode())).isPresent();
    if(cursors.state(l).block()==null && (snapshot.isPresent() || (restartSnapshot || cursors.snapshotDue(l,p))
        && cursors.inFlight(l)==0 && !cursors.hasOpenOccurrences(l)
        && !snapshotCompletedThisRun(l))){
      if(snapshot.isEmpty()){
        cursors.startSnapshot(l,p,publication);
        snapshot=cursors.snapshot(l);
      }
      return snapshot(adapter,b,p,l,snapshot.orElseThrow(),correlation,publication,deadline);
    }
    if(p.snapshotBootstrap() && cursors.state(l).block()==null && "FULL_SNAPSHOT".equals(states.run(claim.runId()).get("phase")))
      states.advancePhase(claim.runId(),"CATCH_UP");
    if("SNAPSHOT".equals(p.mode()) && snapshotCompletedThisRun(l))
      return cursors.completeRead(l)?finish(l):Slice.BLOCKED;
    return consume(adapter,b,p,l,correlation,publication,deadline);
  }
  /** Reconcile a bounded batch. Only the owner can supply definitive application outcomes. */
  private Slice readOutcomes(ExecutionBundle b,VerticalCursorRepository.Lease l,long deadline){
    long inspected=0;
    for(var pending:cursors.pending(l)){
      RuntimePorts.UdpOutcomePort.Status status;
      try{
        status=outcomes.status(l.tenant(),b.sourceId(),pending.run(),pending.wire());
        if(pending.receipt()==null){
          if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
          cursors.reconcileReceipt(l,pending.wire());
        }
        var conflict=pending.conflict();
        if(conflict!=null){
          if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
          outcomes.reportConflict(b.sourceId(),pending.run(),pending.wire(),conflict);
          cursors.conflictReported(l,pending.wire(),conflict);
        }
      }
      catch(RuntimePorts.UdpOutcomePort.UnknownHandoff unknown){
        // §14: redelivery of the immutable first admission requires the current publication.
        if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
        if(pending.supersededPublication())return switch(cursors.supersededMissing(l,pending)){
          case DEFERRED -> cursors.retryMissing(l,pending)?Slice.MORE:Slice.BLOCKED;
          case READER_PAUSED -> Slice.PAUSED;
          case OWNER_PAUSED -> Slice.BLOCKED_BEFORE;
        };
        cursors.redeliver(l,pending.wire());
        status=null;
      }
      catch(RuntimePorts.GatewayFailure f){return sourceFailure(l,f);}
      catch(IllegalArgumentException malformed){return block(l,"API_OUTCOME_INVALID");}
      if(status!=null){
        if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
        cursors.status(l,pending.wire(),status);
      }
      inspected=pending.sequence();
      if(System.nanoTime()>=deadline)break;
    }
    if(inspected!=0)cursors.inspectedThrough(l,inspected);
    return null;
  }
  private Slice consume(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,String correlation,String publication,long deadline){
    var claim=l.claim();
    var state=cursors.state(l);
    var tail=cursors.tail(l,state.last());
    if(state.block()==null && !state.resumeOverride() && tail.isPresent() && Set.of("CURSOR","WATERMARK").contains(tail.get().mode())){
      var last=tail.get();
      if(last.index()<last.size()){
        // A crash or a new slot resumes the stored page after its last durable admission (§10).
        // Under another publication the stored rendering must still be the approved one.
        if(!publication.equals(last.publication()) && !(p.version().equals(last.version()) && p.fields().equals(last.fields())))
          return block(l,"API_PARTIAL_PAGE_RECONCILIATION");
        if(!cursors.completeRead(l))return Slice.BLOCKED;
        return processPage(adapter,b,p,l,last,correlation,deadline);
      }
      if(!last.more() && last.run().equals(claim.runId()))return cursors.completeRead(l)?finish(l):Slice.BLOCKED;
    }
    boolean observing="SCHEMA_CHANGED".equals(state.block());
    var suspension=cursors.schemaSuspension(l).orElse(null);
    if(!observing && suspension!=null && "SNAPSHOT".equals(suspension.mode()))return Slice.WAIT;
    if(!observing && cursors.inFlight(l)>=p.maxPages())
      return !cursors.completeRead(l)?Slice.BLOCKED:cursors.governedInitialization(l)?Slice.WAIT:Slice.END;
    String mode=suspension==null?p.mode():suspension.mode();
    String from=observing?("SNAPSHOT".equals(mode)?null:state.cursor()):state.tail();
    int limit=suspension==null?p.pageSize():suspension.limit();
    var since="WATERMARK".equals(mode)?suspension!=null && suspension.changedSince()!=null?suspension.changedSince()
        :cursors.changedSince(l,p.lookback()):null;
    VerticalSourceAdapter.Page page;
    try{
      page=adapter.fetch(b,p,mode,from,since,correlation,limit,cursors.schemaChangeEnabled() || suspension!=null);
      if(observing && suspension!=null && !"SNAPSHOT".equals(mode) && page.approved(p)
          && state.epoch().equals(page.epoch()) && !Objects.equals(from,suspension.cursor())){
        page=adapter.fetch(b,p,mode,suspension.cursor(),since,correlation,limit,true);
      }
    }catch(RuntimePorts.SourceFailure f){
      if(f.status==410 && f.code==RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED){
        if("EPOCH_CHANGED".equals(f.reason) || f.epoch!=null && !state.epoch().equals(f.epoch)){
          return epochChanged(l,f.epoch);
        }
        return block(l,"POSITION_LOST");
      }
      return sourceFailure(l,f);
    }catch(RuntimePorts.GatewayFailure f){
      if("ING_EXECUTION_GATEWAY_410".equals(f.safeCode()))return block(l,"POSITION_LOST");
      return sourceFailure(l,f);
    }
    catch(IllegalArgumentException invalid){return block(l,"API_RESPONSE_INVALID");}
    if(!state.epoch().equals(page.epoch()))return epochChanged(l,page.epoch());
    if(!page.approved(p)){
      return observe(adapter,b,p,l,page,new VerticalCursorRepository.SchemaSuspension(mode,from,limit,since),correlation,null);
    }
    if(observing)return cursors.schemaReturned(l,b,publication,p)?Slice.MORE:Slice.BLOCKED;
    try{
      if(from==null && "CURSOR".equals(p.mode())){
        String failure=adapter.bootstrapBlock(b,p,correlation);
        if(failure!=null)return block(l,state.resumeOverride() && "API_BOOTSTRAP_UNPROVEN".equals(failure)?"POSITION_LOST":failure);
      }
      if(!cursors.savePage(l,from,page,publication,limit,mode))return Slice.BLOCKED;
    }
    catch(RuntimePorts.GatewayFailure failure){return sourceFailure(l,failure);}
    catch(IllegalArgumentException invalid){return block(l,"API_RESPONSE_INVALID");}
    var saved=cursors.tail(l,state.last()+1).orElseThrow();
    return processPage(adapter,b,p,l,saved,correlation,deadline);
  }
  private boolean snapshotCompletedThisRun(VerticalCursorRepository.Lease l){
    return cursors.snapshotCompletedThisRun(l);
  }
  private static boolean gapBlock(String block){
    return "POSITION_LOST".equals(block)||"SOURCE_EPOCH_CHANGED".equals(block);
  }
  private Slice epochChanged(VerticalCursorRepository.Lease l,String epoch){
    cursors.blockEpoch(l,epoch);
    return cursors.snapshot(l).isEmpty() && cursors.hasOpenOccurrences(l)?Slice.WAIT:Slice.BLOCKED;
  }
  private static boolean outcomeBlock(String block){
    return "EVENT_CONFLICT".equals(block)||"UDP_APPLICATION_REVIEW".equals(block);
  }
  private Slice snapshot(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,VerticalCursorRepository.Snapshot s,String correlation,String publication,long deadline){
    if(!s.publication().equals(publication)){
      if("READING".equals(s.state())){cursors.cancelSnapshot(l);return cursors.completeRead(l)?Slice.MORE:Slice.BLOCKED;}
      return block(l,"API_PARTIAL_PAGE_RECONCILIATION");
    }
    if("VALIDATED".equals(s.state())){
      if(!cursors.completeRead(l))return Slice.BLOCKED;
      var page=cursors.tail(l,s.applied()+1).orElseThrow();
      if(page.index()==page.size()){
        cursors.advanceSnapshot(l);
        return cursors.snapshot(l).isEmpty()?Slice.MORE:Slice.WAIT;
      }
      return processPage(adapter,b,p,l,page,correlation,deadline,s);
    }
    try{
      var page=adapter.fetch(b,p,"SNAPSHOT",s.cursor(),null,correlation,p.pageSize(),
        cursors.schemaChangeEnabled() || cursors.schemaSuspension(l).isPresent());
      if(!s.epoch().equals(page.epoch())){cursors.blockEpoch(l,page.epoch());return Slice.BLOCKED;}
      if(!page.approved(p)){
        return observe(adapter,b,p,l,page,new VerticalCursorRepository.SchemaSuspension("SNAPSHOT",s.cursor(),p.pageSize(),null),correlation,s);
      }
      var items=page.body().path("items");
      if(!items.isArray() || items.size()>p.pageSize())throw VerticalSourceAdapter.badPage();
      var seen=new ArrayList<String>();
      for(var item:items){
        var event=adapter.observation(item,page.schema(),p,l.tenant(),b,0,s.generation(),
          VerticalSourceAdapter.required(page.body(),"snapshotAt"));
        seen.add(event.id());
      }
      if(!cursors.stageSnapshot(l,s,page,p,seen))return Slice.BLOCKED;
      return cursors.state(l).block()==null?Slice.MORE:Slice.BLOCKED;
    }catch(RuntimePorts.SourceFailure f){
      if(f.status==410 && f.code==RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED){
        if("EPOCH_CHANGED".equals(f.reason)){cursors.blockEpoch(l,f.epoch);return Slice.BLOCKED;}
        return block(l,"POSITION_LOST");
      }
      return sourceFailure(l,f);
    }catch(RuntimePorts.GatewayFailure f){return sourceFailure(l,f);}
    catch(IllegalArgumentException|DateTimeException|ArithmeticException invalid){return block(l,"API_RESPONSE_INVALID");}
  }
  private Slice observe(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,VerticalSourceAdapter.Page page,VerticalCursorRepository.SchemaSuspension suspension,String correlation,
      VerticalCursorRepository.Snapshot snapshot){
    var notice=cursors.state(l).notice();
    boolean v4=notice==null?cursors.schemaChangeEnabled():cursors.schemaSuspension(l).isPresent();
    var schema=page.schema();
    if(schema==null && page.fields()!=null && cursors.needsSchemaEvidence(notice,page)){
      try{schema=adapter.readSchema(b,p,page,correlation,v4);}
      catch(RuntimePorts.GatewayFailure|IllegalArgumentException unavailable){/* Persist the block with the evidence available. */}
    }
    if(v4)cursors.observe(l,b,page,schema,suspension,snapshot);
    else{
      if(snapshot!=null)cursors.cancelSnapshot(l);
      cursors.observe(l,b,page,schema==null?null:schema.fields());
    }
    if(v4 && page.verificationFailure()!=null && "SCHEMA_CHANGED".equals(cursors.state(l).block()))
      return sourceFailure(l,page.verificationFailure());
    return Slice.BLOCKED;
  }
  private Slice sourceFailure(VerticalCursorRepository.Lease l,RuntimePorts.GatewayFailure f){
    if(ExchangeScope.active()?!LotFailure.of(f).definitive():f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE)
      return cursors.transientFailure(l,f.safeCode(),f.retryAfter().orElse(null))?Slice.MORE:Slice.BLOCKED;
    return block(l,f.safeCode().replaceFirst("^ING_",""));
  }
  private Slice processPage(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,VerticalCursorRepository.Page page,String correlation,long deadline){
    return processPage(adapter,b,p,l,page,correlation,deadline,null);
  }
  private Slice processPage(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,VerticalCursorRepository.Page page,String correlation,long deadline,
      VerticalCursorRepository.Snapshot snapshot){
    var items=adapter.parse(page.body()).get("items");
    var claim=l.claim();
    for(int i=page.index();i<page.size();i++){
      if(System.nanoTime()>deadline)return Slice.MORE;
      long ordinal=Math.addExact(Math.multiplyExact(page.number(),1024),i);
      var item=items.get(i);
      VerticalSourceAdapter.Event event;
      try{
        event=snapshot==null?adapter.event(item,page.schema(),p,l.tenant(),b,ordinal):
          "ABSENCE".equals(page.mode())?adapter.absence(item,p,l.tenant(),b,ordinal):
          adapter.observation(item,page.schema(),p,l.tenant(),b,ordinal,snapshot.generation(),snapshot.at());
      }
      catch(IllegalArgumentException|DateTimeException|ArithmeticException invalid){
        cursors.reject(l,page,i,null,"SCHEMA_INCOMPATIBLE",null);return Slice.BLOCKED;
      }
      var admission=new VerticalCursorRepository.Admission(cursors,l,page,i,event,item,p.retention());
      if(cursors.previouslySeen(admission)){
        if(cursors.state(l).block()!=null)return outcomeBlock(cursors.state(l).block())?Slice.WAIT:Slice.BLOCKED;
        continue;
      }
      if(!cursors.claimItem(admission))return cursors.state(l).block()==null?Slice.END:Slice.BLOCKED;
      var command=new CanonicalRecordPipeline.Command(claim.runId(),claim.partitionKey(),ordinal,
        runs.nextAttemptNumber(claim,event.id()),adapter.adapterId(),b,event.record(),correlation,
        Map.of("apiPage",page.number(),"nextIndex",i+1),Map.of(),claim);
      var result=pipeline.process(command,admission);
      if(!result.succeeded())return Slice.BLOCKED;
    }
    if(snapshot!=null){
      cursors.advanceSnapshot(l);
      return cursors.snapshot(l).isEmpty()?Slice.MORE:Slice.WAIT;
    }
    return page.more()?Slice.MORE:finish(l);
  }
  private Slice finish(VerticalCursorRepository.Lease l){
    if(cursors.timeZero(l))return cursors.finishTimeZero(l)?Slice.FIRST_COMPLETE:Slice.WAIT;
    if(cursors.governedInitialization(l)){
      var state=cursors.state(l);
      if(state.confirmed()!=state.last())return Slice.WAIT;
    }
    if("CATCH_UP".equals(states.run(l.claim().runId()).get("phase")))states.advancePhase(l.claim().runId(),"DELTA");
    return Slice.END;
  }
  private Slice block(VerticalCursorRepository.Lease l,String code){cursors.block(l,code);return Slice.BLOCKED;}
}
