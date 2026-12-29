package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.codelist-v1-enabled","ouf.ingestion.codelist-recovery-enabled"},havingValue="true")
final class CodelistRecoveryWorker {
  static final String SCHEMA=CodelistResolver.BASE+"codelist.recovery.v1.schema.json";
  private final CodelistRecoveryRepository db;
  private final CodelistIndexCache indexes;
  private final Owner owner;

  interface Owner {
    JsonNode read(JsonNode request,long fence);
    JsonNode probeRead(JsonNode request,long fence);
  }
  @org.springframework.beans.factory.annotation.Autowired
  CodelistRecoveryWorker(CodelistRecoveryRepository db,CodelistIndexCache indexes,Optional<Owner> owner){
    this(db,indexes,owner.orElse(null));
  }
  CodelistRecoveryWorker(CodelistRecoveryRepository db,CodelistIndexCache indexes,Owner owner){
    this.db=db;
    this.indexes=indexes;
    this.owner=owner;
  }
  static String key(JsonNode request){
    return h(arr().add(str(request,"occurrenceId")).add(str(request,"expectedSourceRevision"))
        .add(str(request.required("target"),"ruleHash")));
  }
  void target(JsonNode request){indexes.target(request);}
  boolean accept(JsonNode request){
    if(owner==null)throw new LotRuntime.Transient(null);
    CodelistExchange.recheck(request);
    indexes.target(request);
    return db.enqueue("RECOVERY",key(request),str(request.required("target"),"indexHash"),request);
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){
    RetryPolicy.scheduled("ING_CODELIST_RECOVERY_DEFERRED",()->db.claim("RECOVERY").ifPresent(this::run));
  }
  void run(CodelistRecoveryRepository.Claim claim){
    try{
      var request=claim.request();
      if(owner==null)throw new LotRuntime.Transient(null);
      CodelistExchange.recheck(request);
      require(key(request).equals(claim.key()) && claim.tenant().equals(str(request,"tenant"))
          && claim.source().equals(str(request,"sourceId")));
      var approved=indexes.target(request);
      if(claim.spent() || claim.attempts()>1){
        var probe=owner.probeRead(request,claim.fence());
        var state=probe.path("status").asText("");
        if(CodelistExchange.TERMINAL_STATES.contains(state)){
          db.finish(claim,completion(request,state,null));
          return;
        }
        if(!"CURRENT".equals(state) || !probe.path("healthy").booleanValue())throw new LotRuntime.Transient(null);
        if(claim.spent()){db.resume(claim,h(probe));return;}
      }
      var reply=owner.read(request,claim.fence());
      var status=str(reply,"status");
      if(!"CURRENT".equals(status)){
        db.finish(claim,completion(request,status,null));
        return;
      }
      var published=reply.required("published");
      require(published.equals(approved));
      CodelistExchange.target(request,published);
      indexes.verifyRecoveryGeneration(claim.tenant(),claim.source(),published,request.required("target"));
      var resolver=indexes.compile(claim.tenant(),claim.source(),published,reply.required("descriptor"));
      var rule=published.required("rule");
      var context=reply.required("context");
      var proof=resolver.resolve(reply.required("original"),str(reply,"observedAt"),field->
          field.equals(rule.at("/match/descriptionField").textValue())?context.path("description"):context.path("date"));
      if("OBSERVED_AT".equals(rule.at("/validity/clock").textValue()) && request.hasNonNull("referenceDate"))
        require(request.required("referenceDate").equals(proof.required("referenceDate")));
      db.finish(claim,completion(request,proof.has("iri")?"RESOLVED":"STILL_UNRESOLVED",proof));
    }catch(RuntimeException failure){db.pause(claim,failure);}
  }
  static JsonNode completion(JsonNode request,String status,JsonNode proof){
    var out=obj().put("eventType","RECHECK_COMPLETED").put("eventId",UUID.randomUUID().toString())
        .put("targetBundleRef",str(request.required("target"),"bundleRef")).put("completedAt",Instant.now().toString())
        .put("result",status);
    for(String k:List.of("contract","operationId","idempotencyKey","tenant","sourceId","occurrenceId",
        "expectedOccurrenceVersion","expectedSourceRevision"))out.set(k,request.required(k));
    if(proof!=null)out.set("value",proof);
    return CodelistExchange.completion(request,out);
  }
}
