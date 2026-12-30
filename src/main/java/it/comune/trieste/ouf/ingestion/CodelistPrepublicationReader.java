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
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-first-lot-enabled"},havingValue="true")
final class CodelistPrepublicationReader {
  interface Source {
    // Only probeMandate can prove withdrawal. Ordinary permission can return later.
    boolean authorized(JsonNode mandate);
    JsonNode probeMandate(JsonNode mandate,long fence);
    String probe(String operation,JsonNode mandate,String cursor,long fence);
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
  boolean capacity(String tenant,String sourceId){return source!=null && db.capacity(tenant,sourceId,"FIRST_LOT");}
  long epoch(){return db.epoch();}
  boolean accept(JsonNode mandate){
    CodelistExchange.validate("firstLot",mandate);
    CodelistExchange.context(mandate);
    fresh(mandate);
    return db.enqueue("FIRST_LOT",str(mandate,"operationId"),str(mandate,"epoch"),mandate);
  }
  private static void fresh(JsonNode mandate){
    if(!Instant.now().isBefore(Instant.parse(str(mandate,"expiresAt"))))
      throw new CodelistExchange.Refusal(410,"ING_CODELIST_MANDATE_EXPIRED");
  }
  private void authorize(JsonNode mandate){
    fresh(mandate);
    if(source==null)throw new LotRuntime.Transient(null);
    if(!source.authorized(mandate))throw new LotRuntime.Transient(null,null,403);
    fresh(mandate);
  }
  Optional<JsonNode> result(JsonNode mandate){
    var result=db.result(mandate);
    if(result.isPresent()){
      verify(mandate,result.get());
      var release=db.release(mandate,result.get());
      if(release.isEmpty())return Optional.empty();
      var claim=release.get();
      try{
        authorize(mandate);
        db.released(claim);
      }catch(RuntimeException failure){
        db.pause(claim,failure);
        throw failure;
      }
    }
    return result;
  }
  static void verify(JsonNode mandate,JsonNode result){
    CodelistExchange.response("FIRST_LOT",200,result);
    require(h(mandate).equals(str(result,"requestHash")));
    var evidence=without(result.required("evidence"),"observations");
    evidence.remove("inputHash");
    require(CodelistExchange.context(mandate).equals(evidence));
  }
  static ObjectNode checkpoint(JsonNode mandate,JsonNode page,JsonNode prior){
    CodelistExchange.same(mandate,page,"epoch","schemaVersion","fieldsSha256","collection");
    Instant.parse(str(page,"snapshotAt"));
    var pin=obj();
    for(String k:List.of("epoch","schemaVersion","fieldsSha256","collection","snapshotId","snapshotAt","inputHash"))
      pin.set(k,page.required(k));
    String next=CodelistExchange.nextSnapshot(page);
    if(prior!=null)require(prior.required("pin").equals(pin) && prior.path("next").isTextual()
        && !prior.path("next").textValue().isEmpty() && !prior.path("next").textValue().equals(next));
    var checkpoint=obj().put("pages",prior==null?1:prior.required("pages").longValue()+1).put("next",next);
    checkpoint.set("pin",pin);
    var result=checkpoint.putObject("result").put("requestHash",h(mandate));
    result.set("extensions",mandate.required("extensions"));
    var evidence=CodelistExchange.context(mandate).put("inputHash",str(pin,"inputHash"));
    var observations=evidence.putArray("observations");
    if(prior!=null)prior.at("/result/evidence/observations").forEach(observations::add);
    require(page.required("items").isArray() && page.path("items").size()<=512);
    page.required("items").forEach(observations::add);
    result.set("evidence",evidence);
    require(canonical(result).length<=2097152);
    if(next==null)verify(mandate,result);
    return checkpoint;
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){
    RetryPolicy.scheduled("ING_CODELIST_FIRST_LOT_DEFERRED",db::checkDeadlines);
    RetryPolicy.scheduled("ING_CODELIST_FIRST_LOT_DEFERRED",()->db.claimMandate().ifPresent(c->read(c,true)));
    RetryPolicy.scheduled("ING_CODELIST_FIRST_LOT_DEFERRED",()->db.claim("FIRST_LOT").ifPresent(this::read));
  }
  private String mandateProof(JsonNode mandate,long fence){
    fresh(mandate);
    if(source==null)throw new LotRuntime.Transient(null);
    var probe=source.probeMandate(mandate,fence);
    return switch(probe.path("status").asText("")){
      case "REVOKED" -> throw new CodelistExchange.Refusal(403,"ING_CODELIST_MANDATE_REVOKED");
      case "EXPIRED" -> throw new CodelistExchange.Refusal(410,"ING_CODELIST_MANDATE_EXPIRED");
      case "CURRENT" -> {
        if(!probe.path("healthy").booleanValue())throw new LotRuntime.Transient(null);
        fresh(mandate);
        yield h(probe);
      }
      default -> throw new LotRuntime.Transient(null);
    };
  }
  void read(CodelistRecoveryRepository.Claim claim){read(claim,false);}
  private void read(CodelistRecoveryRepository.Claim claim,boolean mandateOnly){
    try{
      var saved=claim.request();
      boolean legacy=!str(saved,"operationId").startsWith("sha256:");
      var mandate=legacy?CodelistExchange.upgrade(saved):saved;
      CodelistExchange.validate("firstLot",mandate);
      CodelistExchange.context(mandate);
      require(claim.key().equals(legacy?CodelistExchange.legacyKey(saved):str(mandate,"operationId")) && claim.tenant().equals(str(mandate,"tenant"))
          && claim.source().equals(str(mandate,"sourceId")));
      fresh(mandate);
      if(mandateOnly){
        mandateProof(mandate,claim.fence());
        db.checkedMandate(claim,null);
        return;
      }
      var prior=legacy?db.restorePages(claim,mandate):claim.checkpoint();
      String cursor=prior==null?null:prior.required("next").textValue();
      if(claim.spent() || claim.attempts()>1){
        String operation=db.operation(claim);
        String proof=mandateProof(mandate,claim.fence());
        if("SNAPSHOT".equals(operation)){
          // A healthy mandate never replenishes an exhausted source budget.
          db.reading(claim,"SNAPSHOT");
          proof=source.probe(operation,mandate,cursor,claim.fence());
          fresh(mandate);
        }else if(!"MANDATE".equals(operation))throw new LotRuntime.Transient(null);
        if(proof==null || proof.isBlank())throw new LotRuntime.Transient(null);
        if(claim.spent()){db.resume(claim,proof);return;}
      }
      db.reading(claim,"MANDATE");
      authorize(mandate);
      if(prior!=null && prior.required("next").isNull()){
        verify(mandate,prior.required("result"));
        db.released(claim);
        return;
      }
      db.reading(claim,"SNAPSHOT");
      var page=source.authorizedSnapshot(mandate,cursor,claim.fence());
      db.reading(claim,"MANDATE");
      authorize(mandate);
      var checkpoint=checkpoint(mandate,page,prior);
      fresh(mandate);
      db.page(claim,page,checkpoint,checkpoint.path("next").isNull());
    }catch(RuntimeException failure){
      if(mandateOnly && !(failure instanceof CodelistExchange.Refusal))
        db.checkedMandate(claim,LotFailure.of(failure).after());
      else db.pause(claim,failure);
    }
  }
}
