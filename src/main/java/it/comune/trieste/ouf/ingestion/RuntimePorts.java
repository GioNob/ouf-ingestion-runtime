package it.comune.trieste.ouf.ingestion;
import java.time.Duration;
import java.util.*;
public final class RuntimePorts {private RuntimePorts(){}
  public interface ActiveBundlePort {ExecutionBundle loadAndVerify(String sourceId);default ExecutionBundle loadAndVerify(RunStateRepository.ScheduleClaim claim){return loadAndVerify(claim.sourceId());}}
  public interface HistoricalBundlePort {ExecutionBundle loadHistoricalAndVerify(String sourceId,String bundleRef);}
  public interface AdapterResolver {AdapterSpi resolve(ExecutionBundle bundle);}
  /** A repeat with the same idempotencyKey reconciles the existing review and returns its receipt. */
  public interface OnboardingReviewPort {Receipt request(UUID issueId,String sourceId,String evidenceRef,String correlationId,String idempotencyKey);record Receipt(String reviewRef,boolean durable){} }
  public interface GatewaySourcePort {
    byte[] fetch(String governedBindingRef,Map<String,Object> request,String correlationId);
    default SourcePage fetchPage(String binding,Map<String,Object> request,String correlation,Duration timeout) {
      return new SourcePage(fetch(binding,request,correlation),null,null);
    }
  }
  public record SourcePage(byte[] body,String schemaVersion,String epoch) {}
  public enum SourceCode { SOURCE_CURSOR_EXPIRED, SOURCE_RATE_LIMITED, SOURCE_UNAVAILABLE,
    SOURCE_CREDENTIAL_REJECTED, SOURCE_RESPONSE_TOO_LARGE, SOURCE_BINDING_NOT_ALLOWED,
    SOURCE_RESPONSE_INVALID, SOURCE_REQUEST_REJECTED, SOURCE_ADMISSION_DENIED, SOURCE_REQUEST_INVALID }
  public static final class SourceFailure extends GatewayFailure {
    // VERTICAL_SOURCE_V1: only a matching owner code and status prove a refusal.
    static boolean refused(int status,SourceCode code){
      return switch(code){
        case SOURCE_ADMISSION_DENIED,SOURCE_BINDING_NOT_ALLOWED -> status==403;
        case SOURCE_CREDENTIAL_REJECTED -> status==401 || status==502;
        case SOURCE_RESPONSE_TOO_LARGE -> status==502;
        default -> false;
      };
    }
    public final int status;
    public final SourceCode code;
    public final String reason,schemaVersion,epoch;
    public final byte[] body;
    SourceFailure(int status, SourceCode code, String reason, String schemaVersion, String epoch,
        byte[] body, AdapterSpi.ErrorClass type, Duration wait) {
      super("ING_"+code.name(),type,wait);
      this.status=status; this.code=code; this.reason=reason; this.schemaVersion=schemaVersion;
      this.epoch=epoch; this.body=body;
    }
  }
  /** ouf.delta-position.v1 §14: empty while UDP has no definitive outcome; {@link UnknownHandoff} on 404. */
  public interface UdpOutcomePort {
    enum Outcome { APPLIED,DUPLICATE,DUPLICATE_REPUBLISHED,SUPERSEDED,RETIRED,REACTIVATED,SEEN,CONFLICT,REVISION_ADVANCED }
    Optional<Outcome> read(String tenant,String sourceId,UUID originalRun,String handoffId);
    record Conclusion(String decisionRef,String disposition,String occurrenceRef,String itemSha256) {
      boolean terminalDiscard(){return "TERMINAL_DISCARD".equals(disposition);}
    }
    record Status(Optional<Outcome> outcome,String state,String failureCode,List<Conclusion> conclusions) {}
    record ConflictEvidence(String occurrenceRef,String itemSha256) {}
    default void reportConflict(String sourceId,UUID originalRun,String handoffId,ConflictEvidence evidence){
      throw new GatewayFailure("ING_UDP_CONFLICT_REPORT_UNAVAILABLE",AdapterSpi.ErrorClass.CONFIGURATION);
    }
    default Status status(String tenant,String sourceId,UUID originalRun,String handoffId){
      return new Status(read(tenant,sourceId,originalRun,handoffId),null,null,List.of());
    }
    /** UDP does not know the handoff: the caller redelivers the immutable first envelope. */
    final class UnknownHandoff extends RuntimeException {
      public UnknownHandoff(){super("ING_API_HANDOFF_UNKNOWN");}
    }
  }
  public static class GatewayFailure extends RuntimeException {
    static GatewayFailure http(String prefix,int status,Duration wait,Duration csvReadDelay){
      String code=prefix+status;
      var type=RetryPolicy.waitForService(status) || wait!=null?AdapterSpi.ErrorClass.TRANSIENT_SOURCE:AdapterSpi.ErrorClass.CONFIGURATION;
      return new GatewayFailure(code,type,wait,status,csvReadDelay);
    }
    private final int httpStatus;
    // Semantic reads use the common workload token. Only the caller knows the CSV scope.
    private final Duration csvReadDelay;
    GatewayFailure forCsvOwner(){
      return csvReadDelay==null?this:new GatewayFailure(safeCode,AdapterSpi.ErrorClass.TRANSIENT_SOURCE,csvReadDelay,httpStatus,null);
    }
    private final String safeCode;private final AdapterSpi.ErrorClass errorClass;private final Duration retryAfter;
    public GatewayFailure(String safeCode,AdapterSpi.ErrorClass errorClass){this(safeCode,errorClass,null);}
    public GatewayFailure(String safeCode,AdapterSpi.ErrorClass errorClass,Duration retryAfter){this(safeCode,errorClass,retryAfter,0,null);}
    private GatewayFailure(String safeCode,AdapterSpi.ErrorClass errorClass,Duration retryAfter,int httpStatus,Duration csvReadDelay){
      super(safeCode);this.httpStatus=httpStatus;this.safeCode=safeCode;this.errorClass=errorClass;this.retryAfter=retryAfter;this.csvReadDelay=csvReadDelay;
      if(retryAfter!=null&&(retryAfter.isNegative()||retryAfter.isZero()))throw new IllegalArgumentException("ING_RETRY_AFTER_INVALID");
    }
    int httpStatus(){return httpStatus;}
    public String safeCode(){return safeCode;}public AdapterSpi.ErrorClass errorClass(){return errorClass;}public Optional<Duration> retryAfter(){return Optional.ofNullable(retryAfter);}
  }
  public interface ManagedObjectPort {byte[] read(String objectRef,long expectedSize,String expectedHash);}
  public interface DataLakePort {
    Receipt persist(Zone zone,UUID runId,String sourceObjectId,byte[] content,String contentHash,String idempotencyKey);
    enum Zone { RAW, NORMALIZED, CURATED }
    record Receipt(String objectRef,boolean durable){public Receipt{if(objectRef==null||objectRef.isBlank())throw new IllegalArgumentException("ING_DATALAKE_REF_REQUIRED");}}
  }
  public interface SemanticPort {
    void preflight(Collection<String> pinnedReferences);
    default void prepare(ExecutionBundle bundle) { preflight(bundle); }
    default void preflight(ExecutionBundle bundle) {
      Object raw=bundle.configuration().get("pinnedReferences");
      if(!(raw instanceof Collection<?> refs)||refs.isEmpty())throw new IllegalArgumentException("ING_PREFLIGHT_REFS_REQUIRED");
      preflight(refs.stream().map(String::valueOf).toList());
    }
  }
  public interface DurableHandoffPort {Receipt deliver(UUID handoffId,Map<String,Object> payload,String idempotencyKey);record Receipt(String reference,boolean durable){}}
  /** replayId is the durable idempotency key. A repeat must reconcile the previous result before any effect. */
  public interface ReplayExecutionPort {Receipt execute(UUID replayId,UUID quarantineId,String targetBundleRef,String correlationId);default Receipt execute(ReplayPlan plan){return execute(plan.replayId(),plan.quarantineId(),plan.targetBundleRef(),plan.correlationId());}record ReplayPlan(UUID replayId,UUID quarantineId,String mode,UUID originalRunId,String originalBundleRef,String targetBundleRef,String rawObjectRef,UUID parentAttemptId,String correlationId){}record Receipt(UUID processingAttemptId,String downstreamReceiptRef,boolean durable){}}
}
