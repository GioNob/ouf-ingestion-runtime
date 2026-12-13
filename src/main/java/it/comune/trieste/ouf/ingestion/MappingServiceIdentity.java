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
  void verifyPreflight(HttpServletRequest request,PeriodicPreflight preflight){
    var keys=Collections.list(request.getHeaders("Idempotency-Key"));
    require(keys.equals(List.of(preflight.hash())));
    verify(request,preflight.scope(),MappingAuthority.PREFLIGHT,
        Map.of("bundleHash",str(preflight.body(),"bundleHash"),
            "bundleRef",str(preflight.scope(),"bundleRef"),"candidateHash",str(preflight.body(),"candidateHash")),false);
    MappingAuthority.service(preflight.scope(),preflight.body(),tenant,onboarding,
        Set.of(MappingAuthority.PREFLIGHT),certificate,MappingAuthority.PREFLIGHT);
  }
  void verify(HttpServletRequest request,JsonNode scope,String capability,Map<String,String> attrs,boolean iam){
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
    require(source.equals(jwt.getClaim("source_id")) && principal.subjectId().equals(jwt.getSubject())
        && tenant.equals(jwt.getClaim("tenant_id")) && capability.equals(jwt.getClaim("scope"))
        && java.time.Instant.now().isBefore(jwt.getExpiresAt()));
    owner.require(capability,new ResourceContext("source",source,tenant,null,attrs));
  }
}
