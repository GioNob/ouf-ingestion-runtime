package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled",
    "ouf.ingestion.codelist-semantic-enabled","ouf.ingestion.iam.enabled","ouf.ingestion.mapping-bundle.enabled",
    "ouf.ingestion.mapping-bundle.controls-enabled"},havingValue="true")
@org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
    "${ouf.ingestion.codelist-v2-enabled:false} or ${ouf.ingestion.codelist-v3-enabled:false}")
final class CodelistV2ReadWorker {
  private final CodelistSemanticClient semantic;
  private final MappingInstallation installation;
  CodelistV2ReadWorker(CodelistSemanticClient semantic,MappingInstallation installation){
    this.semantic=semantic;
    this.installation=installation;
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){
    RetryPolicy.scheduled("ING_CODELIST_V2_READ_DEFERRED",()->ExchangeScope.run(true,()->{
      semantic.resumeV2(installation.v2Enabled(),installation.v3Enabled(),this::authorize);
      return null;
    }));
  }
  void authorize(JsonNode pin){
    var scope=pin.required("scope");
    if(installation.authority.revoked(scope))throw new CodelistExchange.Refusal(410,"REVOKED");
    JsonNode grant;
    try{
      grant=installation.preventive(scope);
    }catch(RuntimeException failure){
      var closure=installation.authority.preflightClosure(scope,java.time.Instant.now());
      if(closure!=null)throw new CodelistExchange.Refusal(410,closure.name());
      throw failure;
    }
    require(scope.equals(grant.required("scope")));
    if(!CodelistV2Exchange.selected(grant) || !pin.at("/request/extensions").equals(grant.path("extensions"))
        || !pin.required("generation").equals(grant.required("generation"))
        || !pin.required("bundleHash").equals(grant.required("bundleHash")))
      throw new CodelistExchange.Refusal(409,"PIN_DRIFT");
  }
}
