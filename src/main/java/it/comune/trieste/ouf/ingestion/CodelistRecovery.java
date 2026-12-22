package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.Optional;
import java.util.function.Supplier;

/** A single durable retry window for a recovery or the current first-lot page.
 * All time samples are PostgreSQL time. Only RUNNING consumes an attempt. */
record CodelistRecovery(State state,long attempts,Instant started,Instant due) {
  enum State { READY, RUNNING, WAITING, EXHAUSTED, PROBING, DONE }
  enum Dependency { UDP, SOURCE, SEMANTIC, STAGING }
  enum Operation {
    STATUS(Dependency.UDP), READ(Dependency.UDP), RECONCILE(Dependency.UDP), APPLY(Dependency.UDP),
    MANDATE(Dependency.SOURCE), SNAPSHOT(Dependency.SOURCE),
    MANIFEST(Dependency.SEMANTIC), PAGE(Dependency.SEMANTIC),
    RECEIPT(Dependency.STAGING), INDEX(Dependency.STAGING), LOCAL_MAP(Dependency.STAGING),
    PAGE_LOOKUP(Dependency.STAGING), PAGE_STORE(Dependency.STAGING);
    final Dependency dependency;
    Operation(Dependency dependency){this.dependency=dependency;}
  }
  record Target(Operation operation,JsonNode pin){
    static Target of(Operation operation){return new Target(operation,obj());}
    @Override public String toString(){return operation.name();}
  }

  private boolean exhausted(Instant now){
    return attempts>=RetryPolicy.ATTEMPTS || started!=null && !now.isBefore(started.plusSeconds(RetryPolicy.SECONDS));
  }
  private CodelistRecovery suspend(Instant now,Instant floor){
    Instant next=now.plus(Duration.ofHours(1));
    return new CodelistRecovery(State.EXHAUSTED,attempts,started,next.isBefore(floor)?floor:next);
  }
  // Also called after a lost lease. Commit the next probe time before sending anything.
  CodelistRecovery reserve(Instant now){
    if(state==State.DONE)return this;
    if(state==State.EXHAUSTED || state==State.PROBING){
      if(now.isBefore(due))return this;
      return new CodelistRecovery(State.PROBING,attempts,started,now.plus(Duration.ofHours(1)));
    }
    if(exhausted(now))return suspend(now,due);
    if(now.isBefore(due))return this;
    return new CodelistRecovery(State.RUNNING,attempts+1,started==null?now:started,now);
  }
  CodelistRecovery failed(Instant now,Instant retryAfter){
    require(state==State.PROBING || state==State.RUNNING);
    if(state==State.PROBING || exhausted(now))return suspend(now,retryAfter);
    Instant next=now.plusSeconds(LotRetry.delay((int)attempts,null));
    return new CodelistRecovery(State.WAITING,attempts,started,next.isBefore(retryAfter)?retryAfter:next);
  }

  static CodelistRecovery ready(Instant now){
    return new CodelistRecovery(State.READY,0,null,now);
  }
  CodelistRecovery renewed(Instant now,Target expected,Target evidence){
    require(state==State.PROBING && expected.equals(evidence));
    return ready(now);
  }

  static void probe(CodelistRecoveryRepository db,CodelistRecoveryRepository.Claim claim,
                    Supplier<Optional<Target>> check){
    require(claim.probing());
    if(!db.dispatch(claim)){
      if(claim.target().operation().dependency==Dependency.SOURCE && db.expired(claim.request()))
        db.finish(claim,obj().put("status","REVOKED"));
      return;
    }
    Optional<Target> evidence;
    try{evidence=check.get();}
    catch(CodelistGateway.Closed closed){
      if(claim.target().operation().dependency==Dependency.SOURCE){
        db.finish(claim,obj().put("status",closed.status));
      }else if(claim.prepared()==null || closed.absent){
        db.finish(claim,CodelistRecoveryWorker.completion(claim.request(),closed.status,null));
      }else if(closed.receipt!=null){
        db.finish(claim,CodelistRecoveryWorker.confirmed(claim.prepared(),closed.receipt));
      }else db.pause(claim,new LotRuntime.Transient(null)); // Ambiguous effect still needs reconciliation.
      return;
    }
    if(claim.target().operation().dependency==Dependency.SOURCE && db.expired(claim.request())){
      db.finish(claim,obj().put("status","REVOKED"));
      return;
    }
    if(evidence.isPresent() && evidence.get().equals(claim.target()))db.resume(claim,evidence.get());
    else db.pause(claim,new LotRuntime.Transient(null));
  }
}
