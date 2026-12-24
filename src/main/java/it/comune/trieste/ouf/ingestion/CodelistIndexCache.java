package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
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
  private final Map<Key,Boolean> verifiedEvidence=Collections.synchronizedMap(new LinkedHashMap<>(16,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Key,Boolean> entry){return size()>64;}
  });
  @org.springframework.beans.factory.annotation.Autowired(required=false)
  private CodelistSemanticClient semantic;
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
  @Value("${ouf.ingestion.codelist-v2-enabled:false}") boolean v2;
  @Value("${ouf.ingestion.codelist-v3-enabled:false}") boolean v3;
  @Value("${ouf.ingestion.codelist-cache-bytes:536870912}") long byteLimit=536870912;
  @Value("${ouf.ingestion.codelist-v2-identity-rule-hashes:}") Set<String> approvedIdentity=Set.of();
  private final CodelistV2Cache indexes=new CodelistV2Cache();

  CodelistV2 compileV2(String tenant,String source,JsonNode publication,JsonNode pin,JsonNode model,JsonNode bundle){
    CodelistV2Exchange.supported(enabled && (CodelistV2.third(publication)?v3:v2));
    var published=without(publication,"approval");
    var rule=published.required("rule");
    var key=new Key(tenant,source,str(rule,"indexHash"));
    // The verified receipt hash commits to evidenceHash. Never reuse a grant or a model decision.
    boolean identity=approvedIdentity.contains(str(published,"ruleHash"));
    var binding=h(arr().add(published).add(pin).add(identity));
    var verified=indexes.verified(tenant,source,key.hash,binding,byteLimit,()->{
      CodelistV2.publication(published);
      CONTRACTS.validateDefinition(CodelistResolver.BASE+"mapping-bundle.v1.codelist-v1.schema.json","valueMap",pin);
      var def=pin.required("definition");
      CodelistV2.same(def,rule,"indexHash","indexRef");
      CodelistV2.same(pin,rule,"valueMapRef","revisionId");
      CodelistV2.same(pin,def,"targetVocabulary");
      require("INDEX_REF".equals(str(def,"kind")) && h(def).substring(7).equals(str(pin,"definitionSha256"))
          && (str(rule.get("target"),"schemeIri")+"@"+str(rule,"publicationSetId")).equals(str(pin,"targetVocabulary")));
      var receipt=artifact(key,str(published.get("verification"),"receiptHash"));
      CodelistV2.schema("receipt",receipt,CodelistV2.third(publication));
      require(tenant.equals(str(receipt,"tenant")) && source.equals(str(receipt,"sourceId")));
      var evidence=artifact(key,str(receipt,"evidenceHash"));
      var index=indexes.get(tenant,source,key.hash,byteLimit,()->{
        var manifest=(ObjectNode)artifact(key,key.hash);
        manifest.put("indexHash",key.hash);
        return new CodelistV2Index(manifest,(i,digest)->artifact(key,digest),byteLimit);
      });
      var resolver=new CodelistV2(published,receipt,evidence,index,identity);
      long weight=(long)canonical(published).length+canonical(pin).length+canonical(receipt).length+canonical(evidence).length;
      return new CodelistV2Cache.Verified(resolver,receipt,weight);
    });
    if(model!=null){
      var receipt=verified.receipt();
      CodelistV2.same(receipt,model,"analysisId","revision");
      CodelistV2.same(receipt,bundle,"generation");
      CodelistV2.same(rule,model.get("catalog"),"publicationSetId");
      require(receipt.get("profileHash").equals(model.at("/result/binding/profileHash"))
          && receipt.get("catalogHash").equals(model.at("/catalog/hash"))
          && ("CSV".equals(model.at("/source/mode").textValue())?"CSV_FILE":"FIRST_API_LOT").equals(str(receipt,"basis")));
      var leaf=model.at("/plan/leaves").valueStream().filter(l->rule.get("field").equals(l.get("field"))).findFirst().orElseThrow();
      CodelistV2.same(receipt,leaf.get("codelist"),"evidenceRef");
    }
    return verified.resolver();
  }

  void stage(JsonNode mapping){
    require(enabled);
    if(CodelistV2Exchange.present(mapping.path("include"))){
      CodelistV2Exchange.supported(CodelistV3.PROFILE.equals(CodelistV2Exchange.profile(mapping.path("include")))?v3:v2);
      if(semantic!=null)semantic.stageV2(mapping);
    }else if(semantic!=null)semantic.stage(mapping);
  }
  void remember(JsonNode mapping){
    var scope=mapping.required("scope");
    for(var leaf:mapping.required("include")){
      var pub=leaf.path("codelist");
      if(!pub.has("rule"))continue;
      require(db.update("""
          insert into ouf_ingestion.codelist_target as t(tenant,source_id,bundle_ref,rule_hash,generation,publication)
          values(?,?,?,?,?,?) on conflict(tenant,source_id,bundle_ref,rule_hash)
          do update set generation=t.generation
          where t.generation=excluded.generation and t.publication=excluded.publication
          """,str(scope,"tenant"),str(scope,"sourceId"),str(scope,"bundleRef"),str(pub,"ruleHash"),
          str(mapping,"generation"),canonical(pub))==1);
    }
  }
  JsonNode target(JsonNode request){
    var target=request.required("target");
    var rows=db.query("""
        select publication,generation from ouf_ingestion.codelist_target
        where tenant=? and source_id=? and bundle_ref=? and rule_hash=?
        """,(r,n)->{
          if(!str(target,"generation").equals(r.getString(2)))throw new CodelistExchange.Refusal(409);
          return parse(r.getBytes(1));
        },str(request,"tenant"),str(request,"sourceId"),str(target,"bundleRef"),str(target,"ruleHash"));
    if(rows.isEmpty())throw new LotRuntime.Transient(null);
    // The proofs leave with the withdrawal of their bundle. Waiting would not bring them back.
    if(!db.queryForObject("""
        select exists(select 1 from ouf_ingestion.codelist_practice
          where tenant=? and source_id=? and (practice='' or scope->>'bundleRef'=?))
        """,Boolean.class,str(request,"tenant"),str(request,"sourceId"),str(target,"bundleRef")))
      throw new CodelistExchange.Refusal(410,"REVOKED");
    CodelistExchange.target(request,rows.getFirst());
    verifyRecoveryGeneration(str(request,"tenant"),str(request,"sourceId"),rows.getFirst(),target);
    return rows.getFirst();
  }
  static boolean present(JsonNode leaves){
    return leaves.valueStream().anyMatch(l->l.at("/codelist/rule").isObject());
  }
  private JsonNode artifact(Key scope,String hash){
    var rows=db.query("select content from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=? and available",
        (rs,i)->rs.getBytes(1),scope.tenant,scope.source,hash);
    if(rows.isEmpty())throw new LotRuntime.Transient(null);
    var result=parse(rows.getFirst());
    require(hash.equals(h(result)));
    return result;
  }
  private JsonNode receipt(String tenant,String source,JsonNode publication){
    var key=new Key(tenant,source,str(publication.required("verification"),"receiptHash"));
    var hit=receipts.get(key);
    if(hit!=null)return hit;
    var receipt=artifact(key,key.hash());
    CONTRACTS.validate(CodelistResolver.BASE+"codelist.receipt.v1.schema.json",receipt);
    receipts.put(key,receipt);
    return receipt;
  }
  void verifyRecoveryGeneration(String tenant,String source,JsonNode publication,JsonNode target){
    require(str(target,"generation").equals(str(receipt(tenant,source,publication),"generation")));
  }
  void verifyReceipt(JsonNode scope,JsonNode codelist,JsonNode model,JsonNode bundle){
    var receipt=receipt(str(scope,"tenant"),str(scope,"sourceId"),codelist);
    var validated=new Key(str(scope,"tenant"),str(scope,"sourceId"),h(arr().add(codelist.at("/verification/receiptHash")).add(model.at("/result/binding/profileHash"))));
    if(enabled && !verifiedEvidence.containsKey(validated)){
      var evidence=artifact(validated,str(receipt,"evidenceHash"));
      CodelistExchange.validate("evidence",evidence);
      CodelistExchange.same(receipt,evidence,"tenant","sourceId","practiceRef","analysisId","revision","field","basis",
          "profileHash","pinVersion","catalogHash","generation","evidenceRef");
      require(evidence.required("schemaHash").equals(model.at("/source/schemaHash")));
      if("CSV".equals(model.at("/source/mode").textValue()))
        require(evidence.required("inputHash").equals(model.at("/source/observed/fileHash")));
      verifiedEvidence.put(validated,true);
    }
    for(String k:List.of("analysisId","revision"))require(receipt.required(k).equals(model.required(k)));
    require(receipt.required("evidenceRef").equals(codelist.required("evidenceRef"))
        && receipt.required("generation").equals(bundle.required("generation"))
        && receipt.required("profileHash").equals(model.at("/result/binding/profileHash"))
        && receipt.required("catalogHash").equals(model.at("/catalog/hash"))
        && ("CSV".equals(model.at("/source/mode").textValue())?"CSV_FILE":"FIRST_API_LOT").equals(str(receipt,"basis")));
  }
  CodelistResolver compile(String tenant,String source,JsonNode published,JsonNode pin){
    var key=new Key(tenant,source,h(arr().add(published).add(pin)));
    var hit=compiled.get(key);
    if(hit!=null)return hit;
    var rule=published.required("rule");
    var receipt=receipt(tenant,source,published);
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
    var index=artifact(key,str(vocabulary,"indexHash"));
    var match=rule.required("match");
    var resolver=new CodelistResolver(published,pin,index,
        match.has("localMapHash")?artifact(key,str(match,"localMapHash")):null);
    compiled.put(key,resolver);
    return resolver;
  }
}
