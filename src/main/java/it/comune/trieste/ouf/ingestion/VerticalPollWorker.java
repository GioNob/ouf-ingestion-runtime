package it.comune.trieste.ouf.ingestion;

import java.time.*;
import java.util.*;
import org.springframework.beans.factory.ObjectProvider;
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
  public VerticalPollWorker(VerticalCursorRepository cursors,RunExecutionRepository runs,RunStateRepository states,
      CanonicalRecordPipeline pipeline,RuntimePorts.UdpOutcomePort outcomes){
    this.cursors=cursors;this.runs=runs;this.states=states;this.pipeline=pipeline;this.outcomes=outcomes;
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
      switch(slice(adapter,b,profile,l,correlation)){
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
    if(state.block()!=null && !"SCHEMA_CHANGED".equals(state.block())){
      return Slice.BLOCKED_BEFORE;
    }
    if(!state.binding().equals(b.bindingRef()))return block(l,"SOURCE_BINDING_CHANGED");
    if(!state.epoch().equals(p.epoch()))return block(l,"SOURCE_EPOCH_CHANGED");
    String publication=CanonicalRecordPipeline.bundleRef(b);
    var claim=l.claim();
    if("FULL_SNAPSHOT".equals(states.run(claim.runId()).get("phase")))states.advancePhase(claim.runId(),"CATCH_UP");
    if(!cursors.beginRead(l))return "RETRY_EXHAUSTED".equals(cursors.state(l).block())?Slice.BLOCKED:Slice.END;
    var read=readOutcomes(b,l,deadline);
    if(read!=null)return read;
    if(cursors.draining(l))return cursors.completeRead(l)?Slice.END:Slice.BLOCKED;
    return consume(adapter,b,p,l,correlation,publication,deadline);
  }
  /** Reconcile a bounded batch. Only the owner can supply definitive application outcomes. */
  private Slice readOutcomes(ExecutionBundle b,VerticalCursorRepository.Lease l,long deadline){
    long inspected=0;
    for(var pending:cursors.pending(l)){
      Optional<RuntimePorts.UdpOutcomePort.Outcome> outcome;
      try{
        outcome=outcomes.read(l.tenant(),b.sourceId(),pending.run(),pending.wire());
        if(pending.receipt()==null){
          if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
          cursors.reconcileReceipt(l,pending.wire());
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
        outcome=Optional.empty();
      }
      catch(RuntimePorts.GatewayFailure f){return sourceFailure(l,f);}
      catch(IllegalArgumentException malformed){return block(l,"API_OUTCOME_INVALID");}
      if(outcome.isPresent()){
        if(!cursors.withinReadBudget(l))return Slice.BLOCKED;
        cursors.outcome(l,pending.wire(),outcome.get());
        if(outcome.get()==RuntimePorts.UdpOutcomePort.Outcome.CONFLICT)return Slice.BLOCKED;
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
    if(state.block()==null && tail.isPresent()){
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
    if(!observing && state.last()-state.confirmed()>=p.maxPages())
      return !cursors.completeRead(l)?Slice.BLOCKED:cursors.governedInitialization(l)?Slice.WAIT:Slice.END;
    String from=observing?state.cursor():state.tail();
    VerticalSourceAdapter.Page page;
    try{
      page=adapter.fetch(b,p,from,correlation);
    }catch(RuntimePorts.SourceFailure f){
      if(f.status==410 && f.code==RuntimePorts.SourceCode.SOURCE_CURSOR_EXPIRED){
        return block(l,"EPOCH_CHANGED".equals(f.reason) || f.epoch!=null && !state.epoch().equals(f.epoch)
          ?"SOURCE_EPOCH_CHANGED":"POSITION_LOST");
      }
      return sourceFailure(l,f);
    }catch(RuntimePorts.GatewayFailure f){
      if("ING_EXECUTION_GATEWAY_410".equals(f.safeCode()))return block(l,"POSITION_LOST");
      return sourceFailure(l,f);
    }
    catch(IllegalArgumentException invalid){return block(l,"API_RESPONSE_INVALID");}
    if(!state.epoch().equals(page.epoch()))return block(l,"SOURCE_EPOCH_CHANGED");
    if(!page.approved(p)){
      // Freeze the scope even if the metadata read races another schema change or fails.
      com.fasterxml.jackson.databind.JsonNode fields=null;
      if(page.fields()!=null && cursors.needsSchemaEvidence(state.notice(),page)){
        try{fields=adapter.noticeFields(b,p,page,correlation);}
        catch(RuntimePorts.GatewayFailure|IllegalArgumentException unavailable){/* The page itself proves drift. */}
      }
      cursors.observe(l,b,page,fields);return Slice.BLOCKED;
    }
    if(observing)return cursors.schemaReturned(l,publication)?Slice.MORE:Slice.BLOCKED;
    try{
      if(from==null){
        String failure=adapter.bootstrapBlock(b,p,correlation);
        if(failure!=null)return block(l,failure);
      }
      if(!cursors.savePage(l,from,page,publication,p.pageSize()))return Slice.BLOCKED;
    }
    catch(RuntimePorts.GatewayFailure failure){return sourceFailure(l,failure);}
    catch(IllegalArgumentException invalid){return block(l,"API_RESPONSE_INVALID");}
    var saved=cursors.tail(l,state.last()+1).orElseThrow();
    return processPage(adapter,b,p,l,saved,correlation,deadline);
  }
  private Slice sourceFailure(VerticalCursorRepository.Lease l,RuntimePorts.GatewayFailure f){
    if(f.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE)return block(l,f.safeCode().replaceFirst("^ING_",""));
    // The scope owns this incident across runs. claim() wakes this partition at the durable retry_at.
    return cursors.transientFailure(l,f.safeCode(),f.retryAfter().orElse(null))?Slice.MORE:Slice.BLOCKED;
  }
  private Slice processPage(VerticalSourceAdapter adapter,ExecutionBundle b,VerticalSourceAdapter.Profile p,
      VerticalCursorRepository.Lease l,VerticalCursorRepository.Page page,String correlation,long deadline){
    var items=adapter.parse(page.body()).get("items");
    var claim=l.claim();
    for(int i=page.index();i<page.size();i++){
      if(System.nanoTime()>deadline)return Slice.MORE;
      long ordinal=Math.addExact(Math.multiplyExact(page.number(),1024),i);
      var item=items.get(i);
      VerticalSourceAdapter.Event event;
      try{event=adapter.event(item,page.schema(),p,l.tenant(),b,ordinal);}
      catch(IllegalArgumentException|DateTimeException|ArithmeticException invalid){
        cursors.reject(l,page,i,null,"SCHEMA_INCOMPATIBLE",null);return Slice.BLOCKED;
      }
      var admission=new VerticalCursorRepository.Admission(cursors,l,page,i,event,item,p.retention());
      if(cursors.previouslySeen(admission)){
        if(cursors.state(l).block()!=null)return Slice.BLOCKED;
        continue;
      }
      if(!cursors.claimItem(admission))return cursors.state(l).block()==null?Slice.END:Slice.BLOCKED;
      var command=new CanonicalRecordPipeline.Command(claim.runId(),claim.partitionKey(),ordinal,
        runs.nextAttemptNumber(claim,event.id()),adapter.adapterId(),b,event.record(),correlation,
        Map.of("apiPage",page.number(),"nextIndex",i+1),Map.of(),claim);
      var result=pipeline.process(command,admission);
      if(!result.succeeded())return Slice.BLOCKED;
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
