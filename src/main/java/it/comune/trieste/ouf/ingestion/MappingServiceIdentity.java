package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.security.cert.X509Certificate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
final class MappingServiceIdentity {
  final String tenant,onboarding,certificate;
  private final String authorization;
  private final JwtDecoder decoder;
  MappingServiceIdentity(JwtDecoder decoder,
      @Value("${ouf.ingestion.mapping-bundle.onboarding-client}") String onboarding,
      @Value("${ouf.ingestion.mapping-bundle.authorization-client}") String authorization,
      @Value("${ouf.ingestion.mapping-bundle.gateway-certificate-sha256}") String certificate,
      @Value("${ouf.ingestion.activation.tenant-id}") String tenant){
    require(!onboarding.isBlank() && !authorization.isBlank() && !authorization.equals(onboarding) && !tenant.isBlank());
    this.tenant=tenant;this.onboarding=onboarding;this.authorization=authorization;
    this.decoder=decoder;this.certificate=certificate;
  }
  enum Profile { API, CSV }
  static boolean csvRequest(HttpServletRequest request){
    return request.getAttribute(Profile.class.getName())==Profile.CSV;
  }
  Profile verifyPreflight(HttpServletRequest request,PeriodicPreflight preflight){
    var keys=Collections.list(request.getHeaders("Idempotency-Key"));
    require(keys.equals(List.of(preflight.hash())));
    var profile=verify(request,preflight.scope(),MappingAuthority.PREFLIGHT,
        Map.of("bundleHash",str(preflight.body(),"bundleHash"),
            "bundleRef",str(preflight.scope(),"bundleRef"),"candidateHash",str(preflight.body(),"candidateHash")),false);
    MappingAuthority.service(preflight.scope(),preflight.body(),tenant,onboarding,
        Set.of(MappingAuthority.PREFLIGHT),certificate,MappingAuthority.PREFLIGHT);
    return profile;
  }
  // Match Onboarding's CsvExecutionRule on the same pinned SDK snapshot.
  // An unrelated generic ALLOW cannot stand in for the THS template member.
  private void requireExecutionRule(HttpServletRequest request,String client,boolean iam,String capability){
    String id="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        +":"+(iam?"authorization":"onboarding")+":"+capability;
    var rule=ServletAuthorization.resolve(request).snapshot().bundle().grants().stream()
        .filter(g->id.equals(g.grantId())).findFirst().orElseThrow(SecurityException::new);
    var now=java.time.Instant.now();
    require(tenant.equals(rule.tenantId()) && client.equals(rule.servicePrincipalId())
        && capability.equals(rule.capabilityId()) && rule.subjectId()==null && rule.organizationId()==null
        && !now.isBefore(rule.validFrom()) && now.isBefore(rule.validUntil())
        && new AuthorizationPolicy.GrantConstraints("ALLOW",null,"source",null,
            Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null).equals(rule.constraints()));
  }

  Profile verify(HttpServletRequest request,JsonNode scope,String capability,Map<String,String> attrs,boolean iam){
    String producer=iam?authorization:onboarding;
    var owner=OwnerAuthorization.bind(request);
    var principal=owner.principal();
    var chain=(X509Certificate[])request.getAttribute("jakarta.servlet.request.X509Certificate");
    require(request.isSecure() && chain!=null && chain.length>0 && principal.actorType()==PrincipalContext.ActorType.SERVICE
        && tenant.equals(principal.tenantId()) && tenant.equals(str(scope,"tenant"))
        && !producer.isBlank() && producer.equals(principal.servicePrincipalId())
        && Set.of(capability).equals(principal.scopes()));
    try{
      chain[0].checkValidity();
      require(certificate.equals(digest(chain[0].getEncoded())));
    }catch(java.security.cert.CertificateException invalid){throw new SecurityException();}
    // The SDK principal does not expose source_id. Validate the same single bearer with the IAM decoder.
    var headers=Collections.list(request.getHeaders("Authorization"));
    require(headers.size()==1 && headers.getFirst().startsWith("Bearer ")
        && Collections.list(request.getHeaders("Content-Type")).size()==1);
    var jwt=decoder.decode(headers.getFirst().substring(7));
    String source=str(scope,"sourceId");
    var binding=Collections.list(request.getHeaders("X-OUF-Source-Binding"));
    Profile profile;
    if(jwt.getClaims().containsKey("source_id")){
      require(binding.isEmpty() && source.equals(jwt.getClaim("source_id")));
      profile=Profile.API;
    }else{
      require(binding.equals(List.of("OWNER")) && !MappingAuthority.DISTINCT.equals(capability));
      // A decoder may omit a JSON null. Require absence on the signed wire too.
      String[] compact=jwt.getTokenValue().split("[.]",-1);
      require(compact.length==3);
      try{
        var payload=JSON.readTree(Base64.getUrlDecoder().decode(compact[1]));
        require(payload.isObject() && !payload.has("source_id"));
      }catch(java.io.IOException malformed){throw invalid();}
      profile=Profile.CSV;
    }
    require(principal.subjectId().equals(jwt.getSubject())
        && tenant.equals(jwt.getClaim("tenant_id")) && capability.equals(jwt.getClaim("scope"))
        && java.time.Instant.now().isBefore(jwt.getExpiresAt()));
    if(profile==Profile.CSV){
      var csv=new HashMap<>(attrs);
      csv.put("sourceMode","CSV");
      csv.put("sourceState","APPROVED");
      csv.put("sourceRef",source);
      csv.put("module","INGESTION_RUNTIME");
      attrs=csv;
      requireExecutionRule(request,producer,iam,capability);
    }
    owner.require(capability,new ResourceContext("source",source,tenant,null,attrs));
    request.setAttribute(Profile.class.getName(),profile);
    return profile;
  }
}
