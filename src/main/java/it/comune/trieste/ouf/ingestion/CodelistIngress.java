package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.security.cert.X509Certificate;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.*;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

final class CodelistIngress {
  private CodelistIngress(){}

  private static JsonNode body(HttpServletRequest http,String name)throws java.io.IOException{
    int limit=CodelistExchange.ROUTES.required(name).required("requestBytes").intValue();
    var bytes=http.getInputStream().readNBytes(limit+1);
    if(bytes.length>limit)throw new CodelistExchange.Refusal(413);
    require(http.getQueryString()==null && http.getHeader("Content-Encoding")==null
        && Collections.list(http.getHeaders("Content-Type")).equals(List.of("application/json")));
    var value=PeriodicPreflight.parseObject(bytes);
    CodelistExchange.request(name,value,Collections.list(http.getHeaders("Idempotency-Key")));
    return value;
  }
  static ResponseEntity<JsonNode> waitFor(int status){
    return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).header("Retry-After","15").build();
  }
  static ResponseEntity<JsonNode> result(Optional<JsonNode> result){
    return result.map(value->ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(value))
        .orElseGet(()->waitFor(202));
  }
  abstract static class Endpoint {
    @ExceptionHandler(Exception.class)
    ResponseEntity<JsonNode> error(Exception failure){
      if(failure instanceof LotRuntime.Transient busy)
        return ResponseEntity.status(503).cacheControl(CacheControl.noStore()).header("Retry-After",
            Long.toString(busy.after==null?5:RetryPolicy.seconds(busy.after))).build();
      int code=switch(failure){
        case ResponseStatusException denied -> denied.getStatusCode().value();
        case CodelistExchange.Refusal refused -> refused.status;
        case IllegalArgumentException bad -> 400;
        case FrozenContractValidator.ContractViolation invalid -> 422;
        default -> 503;
      };
      return ResponseEntity.status(code).cacheControl(CacheControl.noStore()).build();
    }
  }

  @Component
  @ConditionalOnExpression("${ouf.ingestion.iam.enabled:false} && ${ouf.ingestion.codelist-v1-enabled:false} && (${ouf.ingestion.codelist-first-lot-enabled:false} || ${ouf.ingestion.codelist-recovery-enabled:false})")
  static final class Identity {
    @Value("${ouf.ingestion.activation.tenant-id:}") private String tenant;
    @Value("${ouf.ingestion.mapping-bundle.gateway-certificate-sha256:}") private String certificate;
    @Value("${ouf.ingestion.codelist-first-lot-client:}") private String onboarding;
    @Value("${ouf.ingestion.codelist-recovery-client:}") private String udp;

    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.security.oauth2.jwt.JwtDecoder decoder;
    @Value("${ouf.ingestion.codelist-first-lot-probe-certificate-sha256:}") private String probeCert;
    @Value("${ouf.ingestion.codelist-first-lot-sources:}") private List<String> sources;
    String readySource(HttpServletRequest http,String scope){
      try{
        var chain=(X509Certificate[])http.getAttribute("jakarta.servlet.request.X509Certificate");
        require(http.isSecure() && chain!=null && chain.length>0 && !tenant.isBlank()
            && probeCert.equals(digest(chain[0].getEncoded())));
        chain[0].checkValidity();
        for(String source:sources){
          if(!source.isBlank() && readyScope(tenant,source).equals(scope))return source;
        }
      }catch(RuntimeException | java.security.cert.CertificateException invalid){
        throw new CodelistExchange.Refusal(403);
      }
      throw new CodelistExchange.Refusal(403);
    }
    void verify(HttpServletRequest http,JsonNode request,boolean recovery){
      verify(http,request,recovery,false);
    }
    void verify(HttpServletRequest http,JsonNode request,boolean recovery,boolean probe){
      try{
        String client=recovery?udp:onboarding;
        String capability=recovery?"ouf.ingestion.codelist.recheck":"ouf.ingestion.codelist.first-lot";
        if(probe)capability+=".probe";
        var owner=OwnerAuthorization.bind(http);
        var principal=owner.principal();
        var chain=(X509Certificate[])http.getAttribute("jakarta.servlet.request.X509Certificate");
        require(http.isSecure() && chain!=null && chain.length>0 && http.getQueryString()==null
            && principal.actorType()==PrincipalContext.ActorType.SERVICE
            && !client.isBlank() && !udp.equals(onboarding) && client.equals(principal.servicePrincipalId())
            && tenant.equals(principal.tenantId()) && tenant.equals(str(request,"tenant"))
            && Set.of(capability).equals(principal.scopes()));
        chain[0].checkValidity();
        require(certificate.equals(digest(chain[0].getEncoded())));
        String source=str(request,"sourceId");
        if(!recovery){
          String token=header(http,"Authorization");
          require(token.startsWith("Bearer "));
          var jwt=decoder.decode(token.substring(7));
          require(source.equals(jwt.getClaim("source_id")) && principal.subjectId().equals(jwt.getSubject())
              && tenant.equals(jwt.getClaim("tenant_id")) && capability.equals(jwt.getClaim("scope")));
        }
        String generation=str(recovery?request.required("target"):request,"generation");
        owner.require(capability,new ResourceContext("source",source,tenant,null,
            Map.of("module","INGESTION_RUNTIME","sourceRef",source,"generation",generation,
                "operationId",str(request,"operationId"))));
      }catch(RuntimeException | java.security.cert.CertificateException denied){
        throw new ResponseStatusException(HttpStatus.FORBIDDEN);
      }
    }
  }

  static String readyScope(String tenant,String source){
    return h(arr().add(tenant).add("ouf.ingestion.codelist.first-lot:"+h(JSON.valueToTree(source))));
  }
  private static String header(HttpServletRequest request,String name){
    var values=Collections.list(request.getHeaders(name));
    require(values.size()==1);
    return values.getFirst();
  }

  @RestController
  @ConditionalOnProperty(name={"ouf.ingestion.iam.enabled","ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-first-lot-enabled"},havingValue="true")
  static final class First extends Endpoint {
    private final Identity identity;
    private final CodelistPrepublicationReader reader;
    First(Identity identity,CodelistPrepublicationReader reader){this.identity=identity;this.reader=reader;}

    @PostMapping(value="/api/internal/v1/ingestion/codelist/first-lot",consumes="application/json")
    ResponseEntity<JsonNode> post(HttpServletRequest http)throws java.io.IOException{
      return submit(http,body(http,"FIRST_LOT"));
    }
    ResponseEntity<JsonNode> submit(HttpServletRequest http,JsonNode mandate){
      identity.verify(http,mandate,false);
      if(!reader.accept(mandate))return waitFor(429);
      return result(reader.result(mandate));
    }
    @RequestMapping(value="/api/internal/v1/ingestion/codelist/first-lot",method=RequestMethod.HEAD)
    ResponseEntity<Void> ready(HttpServletRequest http)throws java.io.IOException{
      require(http.getQueryString()==null && http.getInputStream().read()==-1 && http.getHeader("Idempotency-Key")==null
          && http.getHeader("Authorization")==null && "no-cache".equals(header(http,"Cache-Control")));
      String scope=header(http,"OUF-Ready-Scope"),cause=header(http,"OUF-Ready-Cause");
      require(Set.of("SOURCE_UNAVAILABLE","SOURCE_RATE_LIMITED","SOURCE_OUTCOME_UNKNOWN").contains(cause));
      var source=identity.readySource(http,scope);
      if(!reader.capacity(identity.tenant,source))
        return ResponseEntity.status(429).cacheControl(CacheControl.noStore()).header("Retry-After","15").build();
      return ResponseEntity.noContent().cacheControl(CacheControl.noStore()).header("OUF-Ready-Scope",scope)
          .header("OUF-Ready-Cause",cause).header("OUF-Ready-Profile",CodelistResolver.PROFILE)
          .header("OUF-Ready-Epoch",Long.toString(reader.epoch())).build();
    }
  }

  @RestController
  @ConditionalOnProperty(name={"ouf.ingestion.iam.enabled","ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-recovery-enabled"},havingValue="true")
  static final class Recovery extends Endpoint {
    private final Identity identity;
    private final CodelistRecoveryWorker worker;
    private final CodelistRecoveryRepository db;
    Recovery(Identity identity,CodelistRecoveryWorker worker,CodelistRecoveryRepository db){
      this.identity=identity;this.worker=worker;this.db=db;
    }

    @PostMapping(value="/api/internal/v1/ingestion/codelist/recheck",consumes="application/json")
    ResponseEntity<JsonNode> post(HttpServletRequest http)throws java.io.IOException{
      return submit(http,body(http,"RECHECK"));
    }
    ResponseEntity<JsonNode> submit(HttpServletRequest http,JsonNode request){
      identity.verify(http,request,true);
      if(!worker.accept(request))return waitFor(429);
      return result(db.result(request).map(value->CodelistExchange.completion(request,value)));
    }
    @PostMapping(value="/api/internal/v1/ingestion/codelist/probe",consumes="application/json")
    ResponseEntity<JsonNode> probe(HttpServletRequest http)throws java.io.IOException{
      var probe=body(http,"PROBE_RECHECK");
      var request=probe.required("request");
      identity.verify(http,request,true,true);
      CodelistExchange.recheck(request);
      worker.target(request);
      if(!db.capacity(str(request,"tenant"),str(request,"sourceId"),"RECOVERY"))return waitFor(429);
      var reply=without(without(probe,"action"),"request").put("authorized",true).put("status","CURRENT")
          .put("generation",str(request.required("target"),"generation")).put("healthy",true).put("requestHash",h(request));
      return ResponseEntity.ok().cacheControl(CacheControl.noStore())
          .body(CodelistExchange.response("PROBE_RECHECK",200,reply));
    }
  }
}
