package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.ingestion.codelist-recovery-enabled",havingValue="true")
final class CodelistRecoveryWorker {
  static final String SCHEMA=CodelistResolver.BASE+"codelist.recovery.v1.schema.json";
  private final CodelistRecoveryRepository db;
  private final CodelistIndexCache indexes;
  private final Owner owner;

  /** Authenticated owner boundary. Empty lookup means proven absence, never timeout.
   * UDP must fence and compare the version, revision, target and authority atomically on apply. */
  interface Owner {
    String status(JsonNode request,long fence);
    Optional<Target> probe(CodelistRecoveryRepository.Claim claim);
    Optional<JsonNode> reconcile(JsonNode request,long fence);
    Input authorizedRead(JsonNode request,long fence);
    JsonNode apply(JsonNode request,JsonNode completion,long fence);
  }
  record Input(JsonNode published,JsonNode descriptor,JsonNode original,String observedAt,JsonNode context){
    @Override public String toString(){return "Protected occurrence";}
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
  boolean accept(JsonNode request){
    if(owner==null)throw new LotRuntime.Transient(null);
    CONTRACTS.validate(SCHEMA,request);
    require("RECHECK_REQUESTED".equals(str(request,"eventType")) && key(request).equals(str(request,"idempotencyKey")));
    return db.enqueue("RECOVERY",key(request),str(request.required("target"),"indexHash"),request);
  }
  @Scheduled(fixedDelayString="${ouf.ingestion.codelist-poll-ms:1000}")
  void tick(){db.claim("RECOVERY").ifPresent(this::run);}
  void run(CodelistRecoveryRepository.Claim claim){
    try{
      var request=claim.request();
      CONTRACTS.validate(SCHEMA,request);
      require(key(request).equals(claim.key()) && claim.key().equals(str(request,"idempotencyKey"))
          && claim.tenant().equals(str(request,"tenant")) && claim.source().equals(str(request,"sourceId")));
      if(claim.probing()){
        CodelistRecovery.probe(db,claim,()->switch(claim.target().operation().dependency){
          case UDP -> owner.probe(claim);
          case SEMANTIC,STAGING -> {
            var proof=indexes.probe(claim);
            if(proof.filter(claim.target()::equals).isEmpty())yield Optional.empty();
            db.checkProbe(claim);
            String status=owner.status(request,claim.fence());
            if(CodelistGateway.terminal(status))
              throw new CodelistGateway.Closed(status,obj());
            yield "CURRENT".equals(status)?proof:Optional.empty();
          }
          default -> Optional.empty();
        });
        return;
      }
      if(owner==null)throw new LotRuntime.Transient(null);
      var prepared=claim.prepared();
      if(prepared!=null){
        db.route(claim,Target.of(Operation.RECONCILE));
        var receipt=owner.reconcile(request,claim.fence());
        if(receipt.isPresent()){
          db.finish(claim,confirmed(prepared,receipt.get()));
          return;
        }
      }
      db.route(claim,Target.of(Operation.STATUS));
      String status=owner.status(request,claim.fence());
      if(!"CURRENT".equals(status)){
        if(!CodelistGateway.terminal(status))throw new LotRuntime.Transient(null);
        db.finish(claim,completion(request,status,null));
        return;
      }
      if(prepared==null){
        db.route(claim,Target.of(Operation.READ));
        Input data=owner.authorizedRead(request,claim.fence());
        var target=request.required("target");
        var publication=data.published();
        var rule=publication.required("rule");
        for(String k:List.of("ruleId","ruleVersion"))require(rule.required(k).equals(target.required(k)));
        for(String k:List.of("field","propertyIri"))require(rule.required(k).equals(request.required(k)));
        require(target.required("ruleHash").equals(publication.required("ruleHash"))
            && target.required("indexHash").equals(rule.at("/vocabulary/indexHash"))
            && target.required("approvalRef").equals(publication.at("/approval/receiptRef")));
        var resolver=indexes.compileRecovery(claim,publication,data.descriptor(),db.progress(claim));
        var proof=resolver.resolve(data.original(),data.observedAt(),data.context()::path);
        if("OBSERVED_AT".equals(rule.at("/validity/clock").textValue()) && request.hasNonNull("referenceDate"))
          require(request.required("referenceDate").equals(proof.required("referenceDate")));
        prepared=completion(request,proof.has("iri")?"RESOLVED":"STILL_UNRESOLVED",proof);
        db.prepare(claim,prepared);
      }
      db.route(claim,Target.of(Operation.STATUS));
      status=owner.status(request,claim.fence());
      if(!"CURRENT".equals(status) && !CodelistGateway.terminal(status))throw new LotRuntime.Transient(null);
      if(!"CURRENT".equals(status)){db.finish(claim,completion(request,status,null));return;}
      db.route(claim,Target.of(Operation.APPLY));
      db.finish(claim,confirmed(prepared,owner.apply(request,prepared,claim.fence())));
    }catch(CodelistGateway.Closed closed){
      db.finish(claim,completion(claim.request(),closed.status,null));
    }catch(RuntimeException failure){db.pause(claim,failure);}
  }
  static JsonNode confirmed(JsonNode prepared,JsonNode receipt){
    CONTRACTS.validate(SCHEMA,receipt);
    for(String k:List.of("eventType","operationId","idempotencyKey","tenant","sourceId","occurrenceId",
        "expectedOccurrenceVersion","expectedSourceRevision","targetBundleRef"))require(prepared.required(k).equals(receipt.required(k)));
    if(receipt.has("value"))require(receipt.equals(prepared));
    return receipt;
  }
  static JsonNode completion(JsonNode request,String status,JsonNode proof){
    var out=obj().put("eventType","RECHECK_COMPLETED").put("eventId",UUID.randomUUID().toString())
        .put("targetBundleRef",str(request.required("target"),"bundleRef")).put("completedAt",Instant.now().toString())
        .put("result",status);
    for(String k:List.of("contract","operationId","idempotencyKey","tenant","sourceId","occurrenceId",
        "expectedOccurrenceVersion","expectedSourceRevision"))out.set(k,request.required(k));
    if(proof!=null)out.set("value",proof);
    CONTRACTS.validate(SCHEMA,out);
    return out;
  }
}
