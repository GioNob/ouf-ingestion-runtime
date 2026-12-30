package it.comune.trieste.ouf.ingestion;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Nobody has to free the space of the indexes: withdrawn bundles and abandoned waits are found here. */
@Component
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled",
    "ouf.ingestion.codelist-semantic-enabled","ouf.ingestion.iam.enabled","ouf.ingestion.mapping-bundle.enabled",
    "ouf.ingestion.mapping-bundle.controls-enabled"},havingValue="true")
final class CodelistStorageWorker {
  private final CodelistSemanticClient semantic;
  private final MappingInstallation installation;
  CodelistStorageWorker(CodelistSemanticClient semantic,MappingInstallation installation){
    this.semantic=semantic;
    this.installation=installation;
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-storage-poll-ms:60000}")
  void tick(){
    RetryPolicy.scheduled("ING_CODELIST_STORAGE_DEFERRED",
        ()->semantic.storage.sweep(installation.authority.withdrawals.withdrawalSnapshot()));
  }
}
