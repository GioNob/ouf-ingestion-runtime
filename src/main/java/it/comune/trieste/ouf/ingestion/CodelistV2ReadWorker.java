package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-v2-enabled",
    "ouf.ingestion.codelist-semantic-enabled","ouf.ingestion.iam.enabled","ouf.ingestion.mapping-bundle.enabled",
    "ouf.ingestion.mapping-bundle.controls-enabled"},havingValue="true")
final class CodelistV2ReadWorker {
  private final CodelistSemanticClient semantic;
  private final MappingInstallation installation;
  CodelistV2ReadWorker(CodelistSemanticClient semantic,MappingInstallation installation){
    this.semantic=semantic;
    this.installation=installation;
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){
    semantic.resumeV2(pin->{
      var grant=installation.preventive(pin.required("scope"));
      require(CodelistV2Exchange.selected(grant));
      CodelistV2.same(grant,pin,"scope","generation","bundleHash");
    });
  }
}
