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
    if(profile==Profile.CSV)csvProof(preflight.scope(),preflight.body());
    // The connection always uses the installed leaf. Only an exact archived P may
    // have a different leaf in its body; the repository must prove that replay.
    else if(!onboarding.equals(str(preflight.body(),"onboardingClient")))throw new SecurityException();
    return profile;
  }
  // The issuer of a historic proof is audit data. The authenticated request has its own authority.
  void csvProof(JsonNode scope,JsonNode proof){
    str(proof,"onboardingClient");
    if(!scope.equals(proof.path("scope")) || !tenant.equals(str(scope,"tenant"))
        || !certificate.equals(str(proof,"gatewayCertificateSha256")))throw new SecurityException();
  }

  private static final String CHECK=MappingServiceIdentity.class.getName()+".check";
  static void current(HttpServletRequest request){
    if(!(request.getAttribute(CHECK) instanceof Runnable check))throw new SecurityException();
    check.run();
  }

  Profile verify(HttpServletRequest request,JsonNode scope,String capability,Map<String,String> attrs,boolean iam){
    String producer=iam?authorization:onboarding;
    var owner=OwnerAuthorization.bind(request);
    var principal=owner.principal();
    var chain=(X509Certificate[])request.getAttribute("jakarta.servlet.request.X509Certificate");
    require(request.isSecure() && chain!=null && chain.length>0 && principal.actorType()==PrincipalContext.ActorType.SERVICE
        && tenant.equals(principal.tenantId()) && tenant.equals(str(scope,"tenant"))
        && principal.servicePrincipalId()!=null && !principal.servicePrincipalId().isBlank()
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
      require(producer.equals(principal.servicePrincipalId()) && binding.isEmpty() && source.equals(jwt.getClaim("source_id")));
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
      var resource=new ResourceContext("source",source,tenant,null,csv);
      Runnable check=()->{
        if(!java.time.Instant.now().isBefore(jwt.getExpiresAt()))throw new SecurityException();
        CsvServicePolicy.producer(CsvServicePolicy.engine(request.getServletContext()),principal,iam,capability,resource);
      };
      check.run();
      request.setAttribute(CHECK,check);
    }else owner.require(capability,new ResourceContext("source",source,tenant,null,attrs));
    request.setAttribute(Profile.class.getName(),profile);
    return profile;
  }
}
