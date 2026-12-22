package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import java.util.function.Consumer;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Immutable, owner-staged artifacts. Only pinned bytes enter the cache. */
@Component
final class CodelistIndexCache {
  private record Key(String tenant,String source,String hash){}
  private final Map<Key,CodelistResolver> compiled=Collections.synchronizedMap(new LinkedHashMap<>(16,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Key,CodelistResolver> entry){return size()>64;}
  });
  private final Map<Key,JsonNode> receipts=Collections.synchronizedMap(new LinkedHashMap<>(16,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Key,JsonNode> entry){return size()>64;}
  });
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  private CodelistSemanticClient semantic;
  @org.springframework.beans.factory.annotation.Autowired
  private org.springframework.transaction.support.TransactionTemplate tx;
  private final JdbcTemplate db;
  final boolean enabled;
  @Value("${ouf.ingestion.activation.tenant-id:}") String tenant;
  static boolean vertical(ExecutionBundle bundle){
    return bundle.configuration().get("propertyMappings") instanceof Collection<?> properties
        && properties.stream().anyMatch(p->p instanceof Map<?,?> m && "VALUE_MAP_V2".equals(m.get("transform")));
  }
  CodelistIndexCache(JdbcTemplate db,@Value("${ouf.ingestion.codelist-v1-enabled:false}") boolean enabled){
    this.db=db;
    this.enabled=enabled;
  }
  static boolean present(JsonNode leaves){
    return leaves.valueStream().anyMatch(l->l.at("/codelist/rule").isObject());
  }
  private JsonNode artifact(Key scope,String hash,Operation operation,Consumer<Target> route){
    route.accept(new Target(operation,obj().put("digest",hash)));
    var rows=db.query("select content from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=? and available",
        (rs,i)->rs.getBytes(1),scope.tenant,scope.source,hash);
    if(rows.isEmpty())throw new LotRuntime.Transient(null);
    var result=parse(rows.getFirst());
    require(hash.equals(h(result)));
    return result;
  }
  private JsonNode receipt(String tenant,String source,JsonNode publication,Consumer<Target> route){
    var key=new Key(tenant,source,str(publication.required("verification"),"receiptHash"));
    var hit=receipts.get(key);
    if(hit!=null)return hit;
    var receipt=artifact(key,key.hash(),Operation.RECEIPT,route);
    CONTRACTS.validate(CodelistResolver.BASE+"codelist.receipt.v1.schema.json",receipt);
    receipts.put(key,receipt);
    return receipt;
  }
  CodelistResolver compileRecovery(CodelistRecoveryRepository.Claim claim,JsonNode publication,
                                    JsonNode pin,Consumer<Target> route){
    var receipt=receipt(claim.tenant(),claim.source(),publication,route);
    require(str(claim.request().required("target"),"generation").equals(str(receipt,"generation")));
    return compile(claim.tenant(),claim.source(),publication,pin,route);
  }
  Optional<Target> probe(CodelistRecoveryRepository.Claim claim){
    var target=claim.target();
    require(claim.probing());
    if(target.operation().dependency==Dependency.SEMANTIC){
      require(str(claim.request().required("target"),"indexHash").equals(str(target.pin(),"indexHash")));
      return semantic!=null && semantic.probe(claim)?Optional.of(target):Optional.empty();
    }
    require(target.operation().dependency==Dependency.STAGING);
    var pin=target.pin();
    switch(target.operation()){
      case PAGE_LOOKUP -> {
        if(pin.has("pages"))CodelistSemanticClient.batch(db,claim.tenant(),claim.source(),pin.required("pages"));
        else CodelistSemanticClient.lookup(db,claim.tenant(),claim.source(),pin);
      }
      case PAGE_STORE -> tx.executeWithoutResult(status->{
        status.setRollbackOnly();
        CodelistSemanticClient.store(db,claim.tenant(),claim.source(),pin,claim.checkpoint().required("pending"));
      });
      case RECEIPT, INDEX, LOCAL_MAP -> {
        String digest=str(pin,"digest");
        var value=artifact(new Key(claim.tenant(),claim.source(),digest),digest,target.operation(),t->{});
        if(target.operation()==Operation.RECEIPT){
          CONTRACTS.validate(CodelistResolver.BASE+"codelist.receipt.v1.schema.json",value);
          require(claim.tenant().equals(str(value,"tenant")) && claim.source().equals(str(value,"sourceId"))
              && str(claim.request().required("target"),"generation").equals(str(value,"generation")));
        }
      }
      default -> throw invalid();
    }
    return Optional.of(target);
  }
  void verifyReceipt(JsonNode scope,JsonNode codelist,JsonNode model,JsonNode bundle){
    var receipt=receipt(str(scope,"tenant"),str(scope,"sourceId"),codelist,t->{});
    for(String k:List.of("analysisId","revision"))require(receipt.required(k).equals(model.required(k)));
    require(receipt.required("evidenceRef").equals(codelist.required("evidenceRef"))
        && receipt.required("generation").equals(bundle.required("generation"))
        && receipt.required("profileHash").equals(model.at("/result/binding/profileHash"))
        && receipt.required("catalogHash").equals(model.at("/catalog/hash"))
        && ("CSV".equals(model.at("/source/mode").textValue())?"CSV_FILE":"FIRST_API_LOT").equals(str(receipt,"basis")));
  }
  CodelistResolver compile(String tenant,String source,JsonNode published,JsonNode pin){
    return compile(tenant,source,published,pin,t->{});
  }
  private CodelistResolver compile(String tenant,String source,JsonNode published,JsonNode pin,Consumer<Target> route){
    var key=new Key(tenant,source,h(arr().add(published).add(pin)));
    var hit=compiled.get(key);
    if(hit!=null)return hit;
    var rule=published.required("rule");
    var receipt=receipt(tenant,source,published,route);
    require(tenant.equals(str(receipt,"tenant")) && source.equals(str(receipt,"sourceId"))
        && str(receipt,"field").equals(str(rule,"field")) && str(receipt,"ruleHash").equals(str(published,"ruleHash"))
        && str(receipt,"assessmentRef").equals(published.at("/verification/assessmentRef").textValue())
        && Set.of("VERIFIED","VERIFIED_PARTIAL").contains(str(receipt,"status"))
        && receipt.at("/rows/matched").asLong()>0);
    for(String name:List.of("rows","distinct")){
      var counts=receipt.required(name);
      require(counts.path("total").longValue()==counts.path("matched").longValue()+counts.path("unmatched").longValue()
          +counts.path("missing").asLong() && counts.path("ambiguous").longValue()<=counts.path("unmatched").longValue());
    }
    var vocabulary=rule.required("vocabulary");
    var index=semantic==null ? artifact(key,str(vocabulary,"indexHash"),Operation.INDEX,route)
        : semantic.read(tenant,source,vocabulary,route);
    var match=rule.required("match");
    var resolver=new CodelistResolver(published,pin,index,
        match.has("localMapHash")?artifact(key,str(match,"localMapHash"),Operation.LOCAL_MAP,route):null);
    compiled.put(key,resolver);
    return resolver;
  }
}
