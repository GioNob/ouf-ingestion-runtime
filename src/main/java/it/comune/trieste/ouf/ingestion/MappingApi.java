package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.security.cert.X509Certificate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.enabled","ouf.ingestion.iam.enabled"},havingValue="true")
@RequestMapping("/api/internal/v1/ingestion")
final class MappingApi {
  private final MappingInstallation installation;
  private final String producer,certificate,tenant;
  MappingApi(MappingInstallation installation,
      @Value("${ouf.ingestion.mapping-bundle.withdrawal-client}") String producer,
      @Value("${ouf.ingestion.mapping-bundle.gateway-certificate-sha256}") String certificate,
      @Value("${ouf.ingestion.activation.tenant-id}") String tenant){
    this.installation=installation;this.producer=producer;this.certificate=certificate;this.tenant=tenant;
  }

  @PostMapping(value="/mapping-withdrawals",consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> withdraw(HttpServletRequest request)throws IOException{
    var event=body(request);
    var owner=OwnerAuthorization.bind(request);
    var principal=owner.principal();
    var chain=(X509Certificate[])request.getAttribute("jakarta.servlet.request.X509Certificate");
    require(request.isSecure() && chain!=null && chain.length>0 && principal.actorType()==PrincipalContext.ActorType.SERVICE
        && tenant.equals(principal.tenantId()) && tenant.equals(str(event,"tenant"))
        && !producer.isBlank() && producer.equals(principal.servicePrincipalId())
        && Set.of(MappingWithdrawals.WRITE).equals(principal.scopes()));
    try{
      chain[0].checkValidity();
      require(certificate.equals(digest(chain[0].getEncoded())));
    }catch(java.security.cert.CertificateException invalid){throw new SecurityException();}
    var keys=Collections.list(request.getHeaders("Idempotency-Key"));
    require(keys.size()==1);
    owner.require(MappingWithdrawals.WRITE,new ResourceContext("source",str(event,"sourceId"),tenant,null,
        Map.of("bundleRef",str(event,"bundleRef"),"recipient","INGESTION_RUNTIME")));
    var ack=installation.authority.withdrawals.receive(event,keys.getFirst());
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(ack);
  }

  private static JsonNode body(HttpServletRequest request)throws IOException{
    var bytes=request.getInputStream().readNBytes(2097153);
    require(bytes.length<=2097152 && request.getQueryString()==null);
    return parse(bytes);
  }
  private JsonNode authorize(HttpServletRequest request,JsonNode scope,String capability,Map<String,String> attributes){
    var owner=OwnerAuthorization.bind(request);
    var principal=owner.principal();
    if(principal.actorType()!=PrincipalContext.ActorType.SERVICE)throw new SecurityException();
    var chain=(X509Certificate[])request.getAttribute("jakarta.servlet.request.X509Certificate");
    if(!request.isSecure() || chain==null || chain.length==0)throw new SecurityException();
    var grant=installation.authority.valid(scope);
    try{
      chain[0].checkValidity();
      MappingAuthority.service(scope,grant,principal.tenantId(),principal.servicePrincipalId(),principal.scopes(),
          digest(chain[0].getEncoded()),capability);
    }catch(java.security.cert.CertificateException invalid){throw new SecurityException();}
    owner.require(capability,new ResourceContext("source",str(scope,"sourceId"),principal.tenantId(),null,attributes));
    return grant;
  }
  @PostMapping(value="/mapping-compatibility",consumes="application/json",produces="application/json")
  ResponseEntity<JsonNode> compatibility(HttpServletRequest request)throws IOException{
    var candidate=body(request);
    var mapping=candidate.required("mapping");
    var grant=authorize(request,mapping.required("scope"),MappingAuthority.CHECK,
        Map.of("onboardingVersionId",str(mapping,"onboardingVersionId"),"bundleHash",str(mapping,"bundleHash")));
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(installation.compatibility(candidate,grant));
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
  @ExceptionHandler({RuntimeException.class,IOException.class})
  ResponseEntity<Map<String,String>> refused(Exception failure){
    boolean transientFailure=failure instanceof RuntimePorts.GatewayFailure f && f.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
    return ResponseEntity.status(transientFailure?503:403).cacheControl(CacheControl.noStore())
        .body(Map.of("code","VALUE_EVIDENCE_MISSING"));
  }
}
