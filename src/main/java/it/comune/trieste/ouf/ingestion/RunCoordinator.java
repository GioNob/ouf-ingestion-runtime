package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.stereotype.Service;

@Service
@org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name="ouf.ingestion.activation.enabled",havingValue="true")
public class RunCoordinator {
  private static final Logger LOG=LoggerFactory.getLogger(RunCoordinator.class);
  private final RunStateRepository state;private final RuntimePorts.ActiveBundlePort bundles;private final RuntimePorts.SemanticPort semantic;
  public RunCoordinator(RunStateRepository state,RuntimePorts.ActiveBundlePort bundles,RuntimePorts.SemanticPort semantic){this.state=state;this.bundles=bundles;this.semantic=semantic;}
  public Optional<UUID> dispatchOne(String worker){
    var claim=state.claimDue(worker,Duration.ofMinutes(2));if(claim.isEmpty())return Optional.empty();var c=claim.orElseThrow();UUID run=null;
    try{
      if(state.legacyReserved(c.tenantId(),c.sourceId(),c.publicationChecksum())){
        state.releaseSchedule(c,false);
        return Optional.empty();
      }
      if(c.publicationId()!=null && c.intervalSeconds()==0){
        run=state.prepareManaged(c);if(run==null)return Optional.empty();
      }
      ExecutionBundle b=bundles.loadAndVerify(c);
      if(state.legacyReserved(c.tenantId(),c.sourceId(),b.checksum())){
        state.releaseSchedule(c,false);
        return Optional.empty();
      }
      if(run==null)run=state.createPreflightRun(c,b,UUID.randomUUID().toString());
      else if(!c.publicationChecksum().equals(b.checksum()) || !c.sourceId().equals(b.sourceId()))throw new IllegalArgumentException("ING_ACTIVE_PUBLICATION_CHANGED");
      semantic.preflight(b);state.completePreflight(c,run);}
    catch(RuntimeException failure){
      Failure classified=classify(failure);
      try{if(c.publicationId()!=null)state.activationFailed(c,run,classified);else{if(run!=null)state.failPreflight(c,run,classified);state.recordFailure(c.sourceId(),classified.code(),classified.errorClass(),classified.retryAfter());state.releaseSchedule(c,false);}}catch(IllegalStateException lost){LOG.warn("ING_SCHEDULE_RECOVERY_REQUIRED");}
      LOG.atWarn().addKeyValue("event","INGESTION_PREFLIGHT_FAILED").addKeyValue("runId",run).addKeyValue("sourceId",c.sourceId()).addKeyValue("errorCode",classified.code()).log("Ingestion run preflight failed");return Optional.empty();
    }
    state.recordSuccess(c.sourceId());LOG.atInfo().addKeyValue("event","INGESTION_RUN_STARTED").addKeyValue("runId",run).addKeyValue("sourceId",c.sourceId()).log("Ingestion run passed preflight");return Optional.of(run);
  }
  static Failure classify(RuntimeException failure){
    if(failure instanceof ValuePins.BindingFailure pin)return new Failure(pin.getMessage(),AdapterSpi.ErrorClass.CONFIGURATION,null,pin);
    String code=failure.getMessage()!=null && failure.getMessage().matches("ING_[A-Z0-9_]{1,76}")?failure.getMessage():"ING_PREFLIGHT_FAILED";
    var verdict=LotFailure.of(failure);
    var type=verdict.definitive()?AdapterSpi.ErrorClass.CONFIGURATION:AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
    Duration after=verdict.after();
    if(failure instanceof AdapterSpi.AdapterException a){
      code=a.code();
      after=a.retryAfter().orElse(null);
      if(verdict.definitive())type=a.errorClass();
    }else if(failure instanceof RuntimePorts.GatewayFailure g){
      code=g.safeCode();
      if(verdict.definitive() && g.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE)type=g.errorClass();
      // ExecutionGatewayClient marks a missing ROW route as transient. Keep negative
      // publication reads and definitive content refusals even with a Retry-After.
      boolean missingRoute="ING_EXECUTION_GATEWAY_404".equals(code)
          && g.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      if(!missingRoute && code.matches("ING_(EXECUTION_|ACTIVATION_)?GATEWAY_(400|404|409|410|413|422)")
          || "ING_LAKE_RECONCILE_REQUIRED".equals(code) && g.errorClass()!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE)
        type=AdapterSpi.ErrorClass.CONFIGURATION;
    }else if(failure instanceof LotRuntime.Transient)code="ING_DEPENDENCY_UNAVAILABLE";
    else if(failure instanceof org.springframework.dao.DataIntegrityViolationException)
      type=AdapterSpi.ErrorClass.CONFIGURATION;
    else if(DatabaseFailure.classify(failure)!=DatabaseFailure.Kind.OTHER)code="ING_DATABASE_UNAVAILABLE";
    else if(Set.of("ING_LAKE_RECONCILE_REQUIRED","ING_LAKE_EVIDENCE_CONFLICT","ING_ACTIVE_PUBLICATION_CHANGED",
        "ING_RECOVERY_BUDGET_EXHAUSTED","ING_RECOVERY_CLAIM_REQUIRED","ING_BUNDLE_SNAPSHOT_INVALID").contains(code))
      type=AdapterSpi.ErrorClass.CONFIGURATION;
    return new Failure(code,type,after);
  }
  record Failure(String code,AdapterSpi.ErrorClass errorClass,Duration retryAfter,ValuePins.BindingFailure reference){
    Failure(String code,AdapterSpi.ErrorClass type,Duration retryAfter){this(code,type,retryAfter,null);}
    Failure { if(code==null || !code.matches("ING_[A-Z0-9_]{1,76}"))code="ING_RUNTIME_FAILURE"; }
  }
}
