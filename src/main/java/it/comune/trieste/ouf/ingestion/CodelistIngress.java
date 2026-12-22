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

  @Component
  @ConditionalOnExpression("${ouf.ingestion.iam.enabled:false} && (${ouf.ingestion.codelist-first-lot-enabled:false} || ${ouf.ingestion.codelist-recovery-enabled:false})")
  static final class Identity {
    @Value("${ouf.ingestion.activation.tenant-id:}") private String tenant;
    @Value("${ouf.ingestion.mapping-bundle.gateway-certificate-sha256:}") private String certificate;
    @Value("${ouf.ingestion.codelist-first-lot-client:}") private String onboarding;
    @Value("${ouf.ingestion.codelist-recovery-client:}") private String udp;

    void verify(HttpServletRequest http,JsonNode request,boolean recovery){
      try{
        String client=recovery?udp:onboarding;
        String capability=recovery?"ouf.ingestion.codelist.recheck":"ouf.ingestion.codelist.first-lot";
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
        String generation=str(recovery?request.required("target"):request,"generation");
        owner.require(capability,new ResourceContext("source",source,tenant,null,
            Map.of("module","INGESTION_RUNTIME","sourceRef",source,"generation",generation,
                "operationId",str(request,"operationId"))));
      }catch(RuntimeException | java.security.cert.CertificateException denied){
        throw new ResponseStatusException(HttpStatus.FORBIDDEN);
      }
    }
  }

  @RestController
  @ConditionalOnProperty(name={"ouf.ingestion.iam.enabled","ouf.ingestion.codelist-first-lot-enabled"},havingValue="true")
  static final class First {
    private final Identity identity;
    private final CodelistPrepublicationReader reader;
    First(Identity identity,CodelistPrepublicationReader reader){this.identity=identity;this.reader=reader;}

    @PostMapping(value="/api/internal/v1/ingestion/codelist/first-lot",consumes="application/json")
    ResponseEntity<Void> submit(HttpServletRequest http,@RequestBody JsonNode mandate){
      identity.verify(http,mandate,false);
      return ResponseEntity.status(reader.accept(mandate)?HttpStatus.ACCEPTED:HttpStatus.TOO_MANY_REQUESTS).build();
    }
  }

  @RestController
  @ConditionalOnProperty(name={"ouf.ingestion.iam.enabled","ouf.ingestion.codelist-recovery-enabled"},havingValue="true")
  static final class Recovery {
    private final Identity identity;
    private final CodelistRecoveryWorker worker;
    private final CodelistRecoveryRepository db;
    Recovery(Identity identity,CodelistRecoveryWorker worker,CodelistRecoveryRepository db){
      this.identity=identity;this.worker=worker;this.db=db;
    }

    @PostMapping(value="/api/internal/v1/ingestion/codelist/recheck",consumes="application/json")
    ResponseEntity<JsonNode> submit(HttpServletRequest http,@RequestBody JsonNode request){
      identity.verify(http,request,true);
      if(!worker.accept(request))return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).build();
      var result=db.result(request);
      if(result.isEmpty())return ResponseEntity.accepted().build();
      var receipt=result.get().receipt();
      if(receipt==null)return ResponseEntity.status(422).cacheControl(CacheControl.noStore()).build();
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(receipt);
    }
  }
}
