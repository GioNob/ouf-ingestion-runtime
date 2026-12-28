package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The only classification of a failure in lots, admissions and commands.
 * A failure closes the work only when it proves a refusal or invalid data. Anything else waits.
 */
record LotFailure(Reason reason,Duration after,boolean soon) {
  LotFailure(Reason reason,Duration after){this(reason,after,false);}
  /**
   * The source answered, and may be ready in a few seconds. Not 429, which asks for fewer requests, nor a silence:
   * the timeout of a request, or the one a Gateway reports with 504, holds the worker for seconds at every attempt.
   */
  static boolean soon(int status){return status==425 || status>=500 && status!=504;}
  enum Reason {
    TOKEN(false), ACCESS(false), TLS(false), NETWORK(false), SERVICE(false), PENDING(false),
    DATABASE(false), CONFIGURATION(false), INTERNAL(false), CSV_APPROVAL_MISMATCH(true),
    REVOKED(true), EXPIRED(true), DISCARDED(true), INVALID(true), CSV_BASE_CHANGED(true), LOT_INSTALL_HELD(true);
    boolean administrative(){return this==TOKEN || this==ACCESS || this==CONFIGURATION || this==TLS;}
    final boolean definitive;
    Reason(boolean definitive){this.definitive=definitive;}
  }
  /** The source answered outside its contract: it is asked again. */
  static final String ILLEGIBLE="ING_API_RESPONSE_INVALID";
  // The owner of the effect has compared the content, or the content itself cannot be sent.
  private static final Set<String> INVALID_CONTENT=Set.of("ING_LAKE_CONTENT_DIVERGED","ING_LAKE_CONTENT_INVALID",
      "ING_EXECUTION_REQUEST_TOO_LARGE","ING_SOURCE_REQUEST_INVALID","ING_SOURCE_REQUEST_REJECTED",
      "ING_SOURCE_CURSOR_EXPIRED","ING_SOURCE_RESPONSE_TOO_LARGE");
  // The registry changed while it was being read: the next reading decides.
  private static final String CHANGING="ING_REFERENCE_BATCH_INCONSISTENT";
  // UDP moved the RAW while it was proving it. The same request reads the new position.
  static final String RAW_CHANGING="ING_LAKE_REFERENCE_CHANGING";

  boolean definitive(){return reason.definitive;}

  /** A service rejection, invalid response or configuration fault says nothing about the mandate. */
  LotFailure periodic(RuntimeException failure){
    // A changed source head alone does not authorize removal of a periodic snapshot.
    if(failure instanceof IllegalArgumentException && MappingWithdrawals.HEAD_CHANGED.equals(failure.getMessage()))
      return new LotFailure(Reason.INVALID,null);
    if(reason!=Reason.INVALID)return this;
    var cause=failure instanceof LotRuntime.Transient?failure.getCause():failure;
    if(cause instanceof RuntimePorts.GatewayFailure f){
      if(f instanceof RuntimePorts.SourceFailure source && RuntimePorts.SourceFailure.refused(source.status,source.code))return this;
      if(f.httpStatus()==409 || "ING_LAKE_CONTENT_DIVERGED".equals(f.safeCode()))return this;
      return new LotFailure(f.httpStatus()==403?Reason.ACCESS:Reason.SERVICE,after);
    }
    if(cause instanceof CodelistExchange.Refusal f && f.status!=409)
      return new LotFailure(f.status==403?Reason.ACCESS:Reason.SERVICE,f.after);
    if(cause instanceof FrozenContractValidator.ContractViolation || cause instanceof java.time.DateTimeException
        || cause instanceof IllegalArgumentException && !"ING_MAPPING_BUNDLE_INVALID".equals(cause.getMessage()))
      return new LotFailure(Reason.CONFIGURATION,after);
    return this;
  }

  // Only authenticated CSV calls use this fallback, after route-specific proofs and reconciliation.
  static RuntimeException csvHttp(String phase,String service,int status,byte[] body,Duration after){
    String code=null;
    if(body!=null && (status==400 || status==409))try{
      code=PeriodicPreflight.parseObject(body).path("code").textValue();
    }catch(RuntimeException malformed){ /* No evidence of different content. */ }
    boolean content=code!=null && switch(status){
      case 400 -> Set.of("ROW_ARGUMENTS","CSV_HASH","UDP_LOT_HEADER_INVALID").contains(code);
      case 409 -> switch(phase){
        case "original" -> Set.of("UDP_RAW_PIN_DRIFT","UDP_LAKE_OBJECT_QUARANTINED").contains(code);
        case "handoff" -> Set.of("UDP_HANDOFF_IDEMPOTENCY_CONFLICT","UDP_HANDOFF_EVIDENCE_CONFLICT",
            "UDP_LOT_CONFLICT","UDP_LOT_STALE_BASE","UDP_LOT_RUN_REUSED").contains(code);
        case "outcome" -> "UDP".equals(service) && "UDP_LOT_CONFLICT".equals(code)
            || "Onboarding".equals(service) && LotBulkContract.ONB_CONFLICT.equals(code);
        default -> "Onboarding".equals(service) && Set.of("CSV_DRIFT","CSV_GROUP_CONFLICT").contains(code);
      };
      default -> false;
    };
    boolean changing=status==409 && ("UDP_RAW_REFERENCE_CHANGED".equals(code) || "UDP_LOT_PREDECESSOR_PENDING".equals(code));
    trace(phase,service,status,content || changing?code:null);
    if(content || status==413 && !"head".equals(phase) || status==422)
      return RuntimePorts.GatewayFailure.http("ING_EXECUTION_GATEWAY_",status,null,null);
    return new LotRuntime.Transient(after,null,status);
  }

  static void trace(String phase,String service,int status,String knownCode){
    org.slf4j.LoggerFactory.getLogger(LotFailure.class).atWarn().addKeyValue("phase",phase)
        .addKeyValue("service",service).addKeyValue("status",status)
        .addKeyValue("code",knownCode==null?"HTTP_"+status:knownCode).log("CSV request refused");
  }

  static boolean policyUnavailable(Exception failure){
    return failure instanceof SecurityException && ("STALE_POLICY_BUNDLE".equals(failure.getMessage())
        || "NO_POLICY_BUNDLE".equals(failure.getMessage()));
  }

  // Only an authenticated caller rejection or a proved content error may escape as a 4xx.
  static int response(Exception failure,int invalid){
    if(policyUnavailable(failure))return 503;
    if(failure instanceof SecurityException)return 403;
    if(failure instanceof CodelistExchange.Refusal refusal)return refusal.status;
    if(CodelistMemory.tooLarge(failure))return 422;
    if(failure instanceof FrozenContractValidator.ContractViolation)return 422;
    return failure instanceof RuntimeException runtime && of(runtime).definitive()?invalid:503;
  }

  long verificationDelay(int attempt,int spentDelay){
    if(definitive())return 0;
    long backoff=attempt>=RetryPolicy.ATTEMPTS?spentDelay:LotRetry.delay(attempt,null);
    return Math.max(backoff,after==null?0:RetryPolicy.seconds(after));
  }

  /** A saved reason that closes the work. A name of a later version is not ours to reopen. */
  static boolean verdict(JsonNode saved){
    if(saved==null)return false;
    for(var reason:Reason.values())if(reason.name().equals(saved.textValue()))return reason.definitive;
    return true;
  }

  /** A null failure is an operation that outlived its lease. */
  static LotFailure of(RuntimeException failure){
    return switch(failure){
      case CsvKeys.Difference mismatch -> new LotFailure(Reason.CSV_APPROVAL_MISMATCH,null);
      case CsvVersion.BaseChanged changed -> new LotFailure(Reason.CSV_BASE_CHANGED,null);
      case CsvVersion.Refused refused when "LOT_INSTALL_HELD".equals(refused.code) -> new LotFailure(Reason.LOT_INSTALL_HELD,null);
      case CsvVersion.Refused refused when "CSV_WITHDRAWN".equals(refused.code) -> new LotFailure(Reason.REVOKED,null);
      case IllegalArgumentException changed when MappingWithdrawals.HEAD_CHANGED.equals(changed.getMessage()) ->
          new LotFailure(Reason.REVOKED,null);
      case null -> new LotFailure(Reason.PENDING,null);
      case CodelistExchange.Refusal refused -> new LotFailure(Reason.INVALID,null);
      case LotBulkContract.Refused refused -> 
          new LotFailure(refused.reason(),refused.after,refused.soon());
      case FrozenContractValidator.ContractViolation invalid -> new LotFailure(Reason.INVALID,null);
      case java.time.DateTimeException invalid -> new LotFailure(Reason.INVALID,null);
      // The modules of this installation do not write decisions in the same way. The next readable one ends the wait.
      case MappingWithdrawals.Unreadable decision -> new LotFailure(Reason.CONFIGURATION,null);
      case MappingDecisions.CsvDenial denied -> new LotFailure(Reason.REVOKED,null);
      case MappingDecisions.ConsentExpired expired -> new LotFailure(Reason.EXPIRED,null);
      case LotRuntime.Transient wait when wait.getCause() instanceof RuntimePorts.GatewayFailure cause ->
          new LotFailure(gateway(cause),wait.after,soon(cause.httpStatus()));
      // Approved work resumes by itself when the installation gives more memory. A new CHECK is refused with the reason.
      case LotRuntime.Transient wait when CodelistMemory.tooLarge(wait) -> new LotFailure(Reason.CONFIGURATION,wait.after);
      case LotRuntime.Transient wait when wait.status==401 -> new LotFailure(Reason.TOKEN,wait.after);
      case LotRuntime.Transient wait when wait.status==403 -> new LotFailure(Reason.ACCESS,wait.after);
      case LotRuntime.Transient wait when wait.status>=400 && wait.status<500 && !RetryPolicy.waitForService(wait.status) ->
          new LotFailure(Reason.CONFIGURATION,wait.after);
      case LotRuntime.Transient wait when RetryPolicy.waitForService(wait.status) ->
          new LotFailure(Reason.SERVICE,wait.after,soon(wait.status));
      case LotLog.Full full -> new LotFailure(Reason.CONFIGURATION,null);
      case LotRuntime.Transient wait -> new LotFailure(Reason.PENDING,wait.after,soon(wait.status));
      case RuntimePorts.GatewayFailure f -> new LotFailure(gateway(f),f.retryAfter().orElse(null),soon(f.httpStatus()));
      case RuntimeException f when DatabaseFailure.classify(f)!=DatabaseFailure.Kind.OTHER ->
          new LotFailure(Reason.DATABASE,null);
      case AdapterSpi.AdapterException f -> new LotFailure(switch(f.errorClass()){
        case DATA -> Reason.INVALID;
        case AUTH_ROUTE -> Reason.ACCESS;
        case TRANSIENT_SOURCE -> Reason.SERVICE;
        case CONFIGURATION -> Reason.CONFIGURATION;
        case PROGRAMMING -> Reason.INTERNAL;
      },null);
      case ValuePins.BindingFailure f when ValuePins.BindingFailure.UNRESOLVABLE.equals(f.itemCode) ->
          new LotFailure(Reason.SERVICE,null);
      case IllegalArgumentException f -> new LotFailure(CHANGING.equals(f.getMessage())?Reason.SERVICE:Reason.INVALID,null);
      default -> new LotFailure(Reason.INTERNAL,null);
    };
  }

  /** A failed check proves nothing about the mandate by itself: the recorded facts of the owners come first. */
  static LotFailure of(RuntimeException failure,Supplier<Reason> closure){
    var verdict=of(failure);
    if(verdict.reason==Reason.REVOKED)return verdict;
    try{
      var closed=closure.get();
      return closed==null?verdict:new LotFailure(closed,null);
    }catch(RuntimeException unreadable){return verdict;}
  }

  private static Reason gateway(RuntimePorts.GatewayFailure f){
    String code=f.safeCode();
    if(f instanceof RuntimePorts.SourceFailure source){
      if(RuntimePorts.SourceFailure.refused(source.status,source.code))return Reason.INVALID;
      if(RetryPolicy.waitForService(source.status))return Reason.SERVICE;
    }
    if(f.errorClass()==AdapterSpi.ErrorClass.DATA || INVALID_CONTENT.contains(code))return Reason.INVALID;
    if(RAW_CHANGING.equals(code) || ILLEGIBLE.equals(code))return Reason.SERVICE;
    // Reads with their own conflict contract (CSV lists and head) have already classified their replies.
    if(f.httpStatus()==409 || Set.of(400,413,422).contains(f.httpStatus()) && code.startsWith("ING_EXECUTION_"))
      return Reason.INVALID;
    if(f.httpStatus()==401 || code.contains("TOKEN"))return Reason.TOKEN;
    if(f.httpStatus()==403)return Reason.ACCESS;
    if(code.contains("TLS") || code.contains("CERTIFICATE"))return Reason.TLS;
    if(f.errorClass()==AdapterSpi.ErrorClass.AUTH_ROUTE)return Reason.ACCESS;
    if(f.httpStatus()>0)return Reason.SERVICE;
    return f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE?Reason.NETWORK:Reason.CONFIGURATION;
  }
}
