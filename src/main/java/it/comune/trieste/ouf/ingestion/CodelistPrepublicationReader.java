package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** No execution gateway, delivery, activation or operational cursor capability. */
@Component
@ConditionalOnProperty(name="ouf.ingestion.codelist-first-lot-enabled",havingValue="true")
final class CodelistPrepublicationReader {
  interface Source {
    // False means explicit withdrawal. Indeterminate authorization throws.
    boolean authorized(JsonNode mandate);
    Optional<String> verifiedChange(JsonNode mandate);
    JsonNode authorizedSnapshot(JsonNode mandate,String cursor,long fence);
  }
  private final Source source;
  private final CodelistRecoveryRepository db;
  @org.springframework.beans.factory.annotation.Autowired
  CodelistPrepublicationReader(CodelistRecoveryRepository db,Optional<Source> source){
    this(db,source.orElse(null));
  }
  CodelistPrepublicationReader(CodelistRecoveryRepository db,Source source){
    this.db=db;
    this.source=source;
  }
  boolean accept(JsonNode mandate){
    require("FIRST_API_LOT".equals(str(mandate,"basis")) && valid(mandate));
    for(String k:List.of("epoch","schemaVersion","fieldsSha256","collection","evidenceRef","generation","lotRef"))str(mandate,k);
    String key=h(arr().add(str(mandate,"lotRef")).add(str(mandate,"generation")));
    return db.enqueue("FIRST_LOT",key,str(mandate,"epoch"),mandate);
  }
  private boolean valid(JsonNode mandate){
    if(source==null)throw new LotRuntime.Transient(null);
    return Instant.now().isBefore(Instant.parse(str(mandate,"expiresAt"))) && source.authorized(mandate);
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){db.claim("FIRST_LOT").ifPresent(this::read);}
  void read(CodelistRecoveryRepository.Claim claim){
    try{
      var mandate=claim.request();
      require("FIRST_API_LOT".equals(str(mandate,"basis")) && claim.tenant().equals(str(mandate,"tenant"))
          && claim.source().equals(str(mandate,"sourceId")));
      if(!valid(mandate)){db.finish(claim,obj().put("status","REVOKED"));return;}
      if(claim.spent()){
        var change=source.verifiedChange(mandate);
        if(change.isPresent() && db.resume(claim,change.get()))return;
      }
      var prior=claim.checkpoint();
      String cursor=prior==null?null:str(prior,"next");
      var page=source.authorizedSnapshot(mandate,cursor,claim.fence());
      if(!valid(mandate)){db.finish(claim,obj().put("status","REVOKED"));return;}
      require("SNAPSHOT".equals(str(page,"mode")) && page.path("items").isArray());
      for(String k:List.of("epoch","schemaVersion","fieldsSha256","collection"))require(str(mandate,k).equals(str(page,k)));
      String next=MappingInput.nextSnapshot(page);
      require(next==null || !next.equals(cursor));
      var checkpoint=obj().put("pages",prior==null?1:prior.required("pages").longValue()+1).put("next",next);
      for(String k:List.of("snapshotId","snapshotAt")){
        if(prior!=null)require(str(prior,k).equals(str(page,k)));
        checkpoint.put(k,str(page,k));
      }
      checkpoint.put("chain",h(arr().add(prior==null?null:prior.get("chain")).add(h(page))));
      db.page(claim,page,checkpoint,next==null);
    }catch(RuntimeException failure){db.pause(claim,failure);}
  }
}
