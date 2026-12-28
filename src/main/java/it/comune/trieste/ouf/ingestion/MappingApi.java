package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.enabled","ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
@RequestMapping("/api/internal/v1/ingestion")
final class MappingApi {
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(MappingApi.class);
  private final MappingInstallation installation;
  private final MappingServiceIdentity identity;
  MappingApi(MappingInstallation installation,MappingServiceIdentity identity){
    this.installation=installation;this.identity=identity;
  }
  private static JsonNode body(HttpServletRequest request)throws IOException{return body(request,LotBulkSettings.SINGLE_BYTES);}
  private static JsonNode body(HttpServletRequest request,int limit)throws IOException{
    var bytes=request.getInputStream().readNBytes(limit+1);
    require(bytes.length<=limit && request.getQueryString()==null);
    return parse(bytes);
  }
  private JsonNode authorize(HttpServletRequest request,JsonNode scope,String capability,Map<String,String> attributes){
    var profile=identity.verify(request,scope,capability,attributes,false);
    if(capability.equals(MappingAuthority.CHECK)){
      if(profile==MappingServiceIdentity.Profile.CSV)require(installation.csvScope(scope));
      else require(!installation.reservations().csvSource(identity.tenant,str(scope,"sourceId")));
    }
    var grant=capability.equals(MappingAuthority.CHECK)?installation.preventive(scope):installation.authority.valid(scope);
    if(profile==MappingServiceIdentity.Profile.CSV)identity.csvProof(scope,grant);
    else MappingAuthority.service(scope,grant,identity.tenant,identity.onboarding,Set.of(capability),identity.certificate,capability);
    return grant;
  }
  @PostMapping(value="/lot-preflights",consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> preflight(HttpServletRequest request)throws IOException{
    if(!installation.periodicEnabled() && !installation.csvEnabled())return preflightError(404);
    if(request.getQueryString()!=null)return preflightError(400);
    boolean v2Enabled=installation.v2Enabled();
    int limit=v2Enabled || installation.v3Enabled()?CodelistV2Exchange.MAX_BYTES:PeriodicPreflight.MAX_BYTES;
    var bytes=request.getInputStream().readNBytes(limit+1);
    if(bytes.length>limit)return preflightError(413);
    PeriodicPreflight proof;
    try{
      var body=PeriodicPreflight.parseObject(bytes);
      if(CodelistV2Exchange.selected(body))CodelistV2Exchange.supported(CodelistV2Exchange.third(body)?installation.v3Enabled():v2Enabled);
      else if(bytes.length>PeriodicPreflight.MAX_BYTES)return preflightError(413);
      proof=PeriodicPreflight.of(body,installation.exchange(body));
    }
    catch(IllegalArgumentException | java.time.DateTimeException invalid){return preflightError(400);}
    boolean exchange=installation.exchange(proof.body());
    if(exchange){
      request.setAttribute("codelistExchange",true);
      CodelistV2Exchange.preflight(proof.body());
    }
    var profile=identity.verifyPreflight(request,proof);
    if(profile==MappingServiceIdentity.Profile.API && !installation.periodicEnabled()
        && installation.periodicSource(proof.scope()))return preflightError(404);
    boolean accepted=ExchangeScope.run(exchange,
        ()->profile==MappingServiceIdentity.Profile.CSV
            ?installation.receiveCsv(proof,()->MappingServiceIdentity.current(request)):installation.receive(proof));
    if(!accepted)return preflightError(409);
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(obj().put("preflightHash",proof.hash()));
  }
  private static ResponseEntity<JsonNode> preflightError(int status){
    return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).build();
  }
  @PostMapping(value="/mapping-compatibility",consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> compatibility(HttpServletRequest request)throws IOException{
    require(!request.getHeaders("Idempotency-Key").hasMoreElements());
    // Versioned CHECK binds the lists by hash. They are read over the private UDP route.
    var candidate=body(request,installation.bulk.checkBytes());
    boolean versioned=candidate.path("asset").has("version");
    if(versioned && !installation.csvVersionEnabled)
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(obj().put("code","CSV_VERSION_DISABLED"));
    boolean v2=CodelistV2Exchange.check(candidate,installation.v2Enabled(),installation.v3Enabled());
    if(versioned)request.setAttribute("csvVersion",true);
    if(versioned && (v2 || installation.exchange(candidate.path("evidence")))){
      request.setAttribute("codelistExchange",true);
      if(!v2)require(canonical(candidate).length<=CodelistExchange.ROUTES.at("/CHECK_I/requestBytes").intValue());
      CsvVersion.exchange(candidate,v2);
    }else if(v2){
      request.setAttribute("codelistExchange",true);
      CodelistV2Exchange.request("CHECK_I",candidate,List.of(),installation.bulk.checkBytes());
    }else if(installation.exchange(candidate.path("evidence"))){
      request.setAttribute("codelistExchange",true);
      CodelistExchange.request("CHECK_I",candidate,Collections.list(request.getHeaders("Idempotency-Key")));
    }
    var mapping=candidate.required("mapping");
    var grant=authorize(request,mapping.required("scope"),MappingAuthority.CHECK,
        Map.of("onboardingVersionId",str(mapping,"onboardingVersionId"),"bundleHash",str(mapping,"bundleHash")));
    if(v2 || CodelistV2Exchange.selected(grant))
      CodelistV2Exchange.supported(v2 && grant.path("extensions").equals(candidate.at("/evidence/extensions")));
    if(installation.exchange(grant) && request.getAttribute("codelistExchange")==null){
      request.setAttribute("codelistExchange",true);
      if(versioned)CsvVersion.exchange(candidate,false);
      else CodelistExchange.validate("check",candidate);
    }
    var result=ExchangeScope.run(installation.exchange(grant),
        ()->MappingServiceIdentity.csvRequest(request)
            ?installation.compatibility(candidate,grant,()->MappingServiceIdentity.current(request))
            :installation.compatibility(candidate,grant));
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
  }
  @PostMapping(value="/lot-distinct/resolve",consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> distinct(HttpServletRequest request)throws IOException{
    var command=body(request);
    var lot=command.required("lot");
    var scope=lot.required("scope");
    var attrs=Map.of("field",str(command,"field"),"ingestionRunId",str(lot,"ingestionRunId"),
        "bundleHash",str(lot,"bundleHash"),"period",str(command,"period"),"criterion",str(command,"criterion"));
    var grant=authorize(request,scope,MappingAuthority.DISTINCT,attrs);
    if(!has(grant.required("reviewLots"),TextNode.valueOf(h(lot))))throw new SecurityException();
    var fields=new HashSet<String>();
    for(var f:grant.required("reviewFields"))if(f.isTextual())fields.add(f.textValue());
    var evidence=installation.journal.evidence(lot);
    for(var leaf:evidence.at("/bundle/include")){
      if(str(command,"field").equals(str(leaf,"field")) && "PAIR".equals(str(command,"criterion"))){
        var dependent=new HashMap<>(attrs);
        dependent.put("field",str(leaf.required("codelist"),"descriptionField"));
        require(grant.equals(authorize(request,scope,MappingAuthority.DISTINCT,dependent)));
      }
    }
    var result=LotDistinct.resolve(command,evidence,fields);
    require(grant.equals(authorize(request,scope,MappingAuthority.DISTINCT,attrs)));
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
  }
  static ResponseEntity.BodyBuilder failureResponse(Exception failure,int fallback,boolean csv){
    var database=DatabaseFailure.classify(failure);
    int status=switch(database){
      case TRANSIENT -> 503;
      case INTERVENTION -> 500;
      case OTHER -> switch(failure){
        case RuntimePorts.GatewayFailure f when f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE -> 503;
        case LotRuntime.Transient busy -> 503;
        default -> fallback;
      };
    };
    if(LotFailure.policyUnavailable(failure))status=503;
    var response=ResponseEntity.status(status).cacheControl(CacheControl.noStore());
    if(!csv)return response;
    if(database==DatabaseFailure.Kind.TRANSIENT || LotFailure.policyUnavailable(failure))response.header("Retry-After","5");
    else if(status==503 && failure instanceof LotRuntime.Transient busy)
      response.header("Retry-After",Long.toString(busy.after==null?5:RetryPolicy.seconds(busy.after)));
    else if(status==503 && failure instanceof RuntimePorts.GatewayFailure f)
      response.header("Retry-After",Long.toString(f.retryAfter().map(RetryPolicy::seconds).orElse(5L)));
    return response;
  }
  // The caller receives only a status. The reason stays here: a code or a type and its position, never a value.
  static String trace(Throwable failure){
    var out=new StringBuilder();
    for(int depth=0;failure!=null && depth<4;depth++,failure=failure.getCause()){
      if(depth>0)out.append(" < ");
      out.append(failure.getClass().getSimpleName());
      String code=failure.getMessage();
      if(code!=null && code.matches("[A-Z][A-Z0-9_]{1,63}"))out.append(':').append(code);
      Arrays.stream(failure.getStackTrace()).filter(f->f.getClassName().startsWith("it.comune.trieste.ouf.")).limit(3)
          .forEach(f->out.append(" at ").append(f.getFileName()).append(':').append(f.getLineNumber()));
    }
    return out.toString();
  }
  /** Contract ouf.csv-version.v1: a wait and a refusal have different shapes, and the caller reads which one it is. */
  static ResponseEntity<Map<String,String>> versioned(Exception failure){
    if(failure instanceof CsvVersion.Refused refused)
      return refusal(Set.of("CSV_KEY_CHANGE","CSV_RENAME").contains(refused.code)?"ROW_ARGUMENTS":refused.code);
    if(failure instanceof CsvLocalKey.Refusal || failure instanceof CsvPropertyConflict){
      String code=failure.getMessage();
      return refusal(CSV_CODES.contains(code)?code:"ROW_ARGUMENTS");
    }
    int status=LotFailure.response(failure,422);
    if(status>=500){
      java.time.Duration after=null;
      int answered=0;
      if(failure instanceof RuntimeException wait){
        after=LotFailure.of(wait).after();
        answered=wait instanceof LotRuntime.Transient t?t.status:wait instanceof RuntimePorts.GatewayFailure f?f.httpStatus():0;
      }
      boolean limited=answered==429;
      return ResponseEntity.status(limited || answered==401 || answered==403?answered:503).cacheControl(CacheControl.noStore())
          .header("Retry-After",Long.toString(after==null?5:RetryPolicy.seconds(after)))
          .body(Map.of("status","WAITING","code",limited?"RATE_LIMITED":"CSV_SERVICE_WAIT"));
    }
    if(status==403)return refusal("CSV_AUTHORITY");
    return refusal(failure instanceof RuntimeException closed?switch(LotFailure.of(closed).reason()){
      case REVOKED -> "CSV_WITHDRAWN";
      case EXPIRED -> "CSV_EXPIRED";
      default -> "ROW_ARGUMENTS";
    }:"ROW_ARGUMENTS");
  }
  private static final Set<String> CSV_CODES=Set.of("CSV_LOCAL_KEY_USAGE","CSV_LOCAL_KEY_INVALID","CSV_LOCAL_KEY_MATERIALIZED",
      "CSV_ROW_NUMBER_MIXED","CSV_ROW_NUMBER_USAGE","CSV_RECORD_PROPERTY_REQUIRED","ROW_EXECUTION_PINS");
  private static ResponseEntity<Map<String,String>> refusal(String code){
    return ResponseEntity.status(CsvVersion.status(code)).cacheControl(CacheControl.noStore())
        .body(Map.of("status","REJECTED","code",code));
  }
  @ExceptionHandler({RuntimeException.class,IOException.class})
  ResponseEntity<Map<String,String>> refused(Exception failure,HttpServletRequest request){
    LOG.warn("ING_MAPPING_REFUSED path={} cause={}",request.getRequestURI(),trace(failure));
    if(failure instanceof CodelistExchange.Refusal && CodelistV2.UNSUPPORTED.equals(failure.getMessage()))
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(Map.of("code",CodelistV2.UNSUPPORTED));
    if(CodelistMemory.tooLarge(failure))
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(Map.of("code",CodelistMemory.TOO_LARGE));
    if(FileReadSettings.tooLarge(failure))
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(Map.of("code",FileReadSettings.TOO_LARGE));
    if(failure instanceof MappingAccess.InvalidChoice)
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(Map.of("code",failure.getMessage()));
    if(Boolean.TRUE.equals(request.getAttribute("csvVersion"))){
      return versioned(failure);
    }
    if(Boolean.TRUE.equals(request.getAttribute("codelistExchange"))){
      var response=ResponseEntity.status(LotFailure.response(failure,422)).cacheControl(CacheControl.noStore());
      if(failure instanceof LotRuntime.Transient busy)
        response.header("Retry-After",Long.toString(busy.after==null?5:RetryPolicy.seconds(busy.after)));
      return response.build();
    }
    if(failure instanceof CsvPropertyConflict conflict)
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore())
          .body(Map.of("code",conflict.getMessage(),"reason",conflict.reason));
    if(failure instanceof CsvLocalKey.Refusal refusal)
      return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).body(Map.of("code",refusal.getMessage()));
    return failureResponse(failure,403,MappingServiceIdentity.csvRequest(request)).body(Map.of("code","VALUE_EVIDENCE_MISSING"));
  }
}
