package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Compile only against the independently authenticated archive, never the latest catalog. */
final class MappingPlan {
  // Convention 64. The verified basis pins the entire historical "liste" example before approval.
  private static final String HISTORICAL_LIST_BASIS="sha256:0b714b49db8d60e99f0d06e871b0e038d2d18ce7c604651ffdc7451ce0bb6535";
  static final List<String> PROFILE=List.of("ouf.row-model.v2","ouf.mapping-bundle.v1","ouf.lot-outcome.v1");
  record Archive(List<String> contracts, JsonNode model, JsonNode manifest, JsonNode scope,
                 String bundleHash,String receiptRef,String generation,String onboardingVersionId,
                 long configRevision,String configurationHash,String sourceSchemaRef,
                 String authorityPolicyRef,String changeRepresentationProfile,boolean openLinks) {}
  final JsonNode bundle, source;
  final Map<String,JsonNode> fields=new LinkedHashMap<>(), columns=new HashMap<>(), nodes=new HashMap<>();
  final Map<String,Map<String,String>> maps=new HashMap<>();
  final Map<String,CodelistResolver> resolvers=new HashMap<>();
  private final Map<String,JsonNode> indexed=new HashMap<>();
  private final CodelistIndexCache cache;
  final boolean controlled,v2;
  final Map<String,CodelistV2> v2Resolvers=new HashMap<>();
  private final JsonNode model;
  private final Map<String,BitSet> isolatedRelations=new HashMap<>();
  CsvKeys csvKeys(JsonNode asset){
    return CsvKeys.forFile(model,asset.required("rowGroups"),asset.path("version"),isolatedRelations);
  }
  final Set<String> required=new HashSet<>();
  final boolean csv;
  final boolean numbered;
  final boolean localKey;
  final MappingAccess access;
  final Map<String,String> sharedLabels;

  final ExecutionBundle execution;

  MappingPlan(JsonNode document,Archive a){this(document,a,null);}
  MappingPlan(JsonNode document,Archive a,ExecutionBundle execution){
    this(document,a,execution,false);
  }
  MappingPlan(JsonNode document,Archive a,ExecutionBundle execution,boolean localKeyEnabled){
    this(document,a,execution,localKeyEnabled,null);
  }
  MappingPlan(JsonNode document,Archive a,ExecutionBundle execution,boolean localKeyEnabled,CodelistIndexCache cache){
    this(document,a,execution,localKeyEnabled,cache,false);
  }
  MappingPlan(JsonNode document,Archive a,ExecutionBundle execution,boolean localKeyEnabled,CodelistIndexCache cache,
      boolean linksChoice){
    require(document.has("openLinksV1")==a.openLinks);
    require(!a.openLinks || linksChoice && document.path("openLinksV1").booleanValue());
    // Validate the optional extension separately from the three frozen schemas.
    // All hashes and execution checks still use the complete document.
    var base=a.openLinks?without(document,"openLinksV1"):document;
    this.cache=cache;
    this.execution=execution;
    model=a.model;
    numbered=CsvKeyPlan.numbered(model);
    controlled=CodelistIndexCache.present(document.path("include"));
    v2=CodelistV2Exchange.present(document.path("include"));
    if(controlled){
      require(cache!=null);
      if(v2){
        var profile=CodelistV2Exchange.profile(document.path("include"));
        CodelistV2Exchange.supported(profile.equals(CodelistV2Exchange.profile(model.at("/plan/leaves")))
            && cache.enabled && (CodelistV3.PROFILE.equals(profile)?cache.v3:cache.v2));
        CodelistV2Exchange.validate("bundle",base);
        CodelistV2Exchange.validate("model",model);
      }else{
        CONTRACTS.validate(CodelistResolver.BASE+"mapping-bundle.v1.codelist-v1.schema.json",base);
        CONTRACTS.validate(CodelistResolver.BASE+"row-model.v2.codelist-v1.schema.json",a.model);
      }
      require(localKeyEnabled || !CsvLocalKey.present(document.path("include")));
    }
    bundle=document.deepCopy();
    localKey=localKeyEnabled && (CsvLocalKey.present(bundle.path("include"))
        || CsvLocalKey.present(a.model.at("/plan/leaves")));
    if(localKey){
      if(!controlled)CsvLocalKey.schema(base,false);
      // Check the unprojected, approved leaves before clearing alternatives.
      CsvLocalKey.validatePlan(a.model);
      if(!controlled)CsvLocalKey.schema(a.model,true);
      CsvLocalKey.verifyBinding(a.model);
    }else if(!controlled)CONTRACTS.validate("/ondata2/ouf.mapping-bundle.v1.schema.json",base);
    require(PROFILE.equals(a.contracts) && a.scope.equals(bundle.get("scope"))
        && a.bundleHash.equals(str(bundle,"bundleHash")) && h(without(bundle,"bundleHash")).equals(a.bundleHash)
        && a.generation.equals(str(bundle,"generation")) && a.onboardingVersionId.equals(str(bundle,"onboardingVersionId"))
        && a.configRevision==bundle.path("configRevision").longValue()
        && a.configurationHash.equals(str(bundle,"configurationHash"))
        && a.sourceSchemaRef.equals(str(bundle.path("source"),"sourceSchemaRef"))
        && a.authorityPolicyRef.equals(str(bundle,"authorityPolicyRef"))
        && "FULL_SNAPSHOT".equals(a.changeRepresentationProfile)
        && a.changeRepresentationProfile.equals(str(bundle,"changeRepresentationProfile")));
    var model=a.model;
    if(!localKey && !controlled)CONTRACTS.validate("/ondata2/ouf.row-model.v2.schema.json",model);
    source=model.required("source").deepCopy();
    csv="CSV".equals(str(source,"mode"));
    var ref=bundle.required("model");
    var result=model.required("result");
    var plan=model.required("plan");
    var catalog=model.required("catalog");
    var approval=result.required("approval");
    var binding=result.required("binding");
    require(str(a.scope,"tenant").equals(str(model,"tenant")) && str(a.scope,"sourceId").equals(str(source,"sourceId")));
    same(ref,model,"contract","analysisId","revision","catalog");
    same(ref,result,"binding","approval","status");
    same(bundle.path("source"),source,"mode","schemaHash","schemaVersion","unitProfileRef");
    same(bundle,plan,"valueMaps","roots","groups");
    same(catalog,a.manifest,"version","publicationSetId");
    require((csv?"PASS":"ATTESA_LOTTO").equals(str(result,"status"))
        && str(approval,"receiptRef").equals(a.receiptRef) && h(a.manifest).equals(str(catalog,"hash"))
        && h(source).equals(str(binding,"profileHash")) && h(plan).equals(str(binding,"planHash"))
        && h(without(model,"result")).equals(str(binding,"basisHash"))
        && str(binding,"basisHash").equals(str(approval,"basisHash"))
        && h(result.required("rules")).equals(str(approval,"rulesHash")));
    ObjectNode snapshot=obj().put("schemaVersion",str(source,"schemaVersion"));
    snapshot.set("projection",source.required("projection"));
    require(h(snapshot).equals(str(source,"schemaHash")));
    var rules=arr();
    var seen=new HashSet<String>();
    for(var r:result.path("rules")){
      if("PASS".equals(str(r,"status")))continue;
      require(!csv && "DEFERRED".equals(str(r,"status")) && seen.add(h(r)));
      if("INGESTION".equals(str(r,"owner")))
        require(Set.of("KEY_COMPLETENESS_UNIQUENESS","VALUE_COVERAGE","INSTANCE_CARDINALITY").contains(str(r,"code")));
      else require("UDP".equals(str(r,"owner")));
      rules.add(r);
    }
    require(rules.equals(bundle.path("obligations")) && (csv || !rules.isEmpty()));
    var include=arr();
    access=new MappingAccess(csv,plan.required("leaves"));
    require(!a.openLinks || access.csvV1);
    for(var l:plan.required("leaves")){
      access.leaf(l);
      if("EXCLUDE".equals(str(l,"action")))continue;
      ObjectNode leaf=l.deepCopy();
      leaf.putArray("alternatives");
      if(leaf.at("/codelist/rule").isObject()){
        var modelRule=leaf.required("codelist");
        var published=bundle.required("include").required(include.size()).required("codelist");
        var decision=published.required("approval");
        same(decision,approval,"channel","receiptRef","basisHash","rulesHash");
        require(a.receiptRef.equals("ths:row-model:"+str(decision,"decisionId"))
            && without(modelRule,"evidenceRef").equals(without(published,"approval"))
            && model.required("evidence").valueStream().anyMatch(e->
                has(leaf.path("evidenceRefs"),e.required("id")) && (e.required("ref").equals(modelRule.required("evidenceRef"))
                    || e.required("ref").equals(source.at("/unitProfileRef/unitRef")))));
        if(!v2)cache.verifyReceipt(a.scope,modelRule,model,bundle);
        leaf.set("codelist",published);
      }
      include.add(leaf);
      String f=str(leaf,"field");
      require(fields.put(f,leaf)==null);
      columns.put(f,column(f));
    }
    require(include.equals(bundle.path("include")));
    verifyMaps(a.manifest,str(catalog,"publicationSetId"));
    verifyGraph(plan);
    var targets=new HashSet<List<String>>();
    var first=new HashMap<String,JsonNode>();
    var shared=new LinkedHashMap<String,String>();
    for(var leaf:fields.values()){
      verifyLeaf(leaf,model.required("evidence"));
      access.dependencies(leaf,fields);
      if(CsvLocalKey.technical(leaf))continue;
      var target=leaf.required("target");
      String iri=str(target,"propertyIri");
      require(targets.add(List.of(str(target,"node"),iri)));
      if(csv){
        var previous=first.putIfAbsent(iri,leaf);
        if(previous!=null){
          CsvPropertyConflict.checkLeaves(previous,leaf,columns);
          shared.put(iri,str(leaf,"dataAccessLabel"));
        }
      }
    }
    sharedLabels=Map.copyOf(shared);
    var used=new HashSet<String>();
    for(var l:fields.values())if(l.has("valueMapRef"))used.add(str(l,"valueMapRef"));
    require(used.equals(maps.keySet()));
  }
  private static void same(JsonNode left,JsonNode right,String... keys){
    for(String key:keys)require(left.required(key).equals(right.required(key)));
  }
  private JsonNode column(String field){
    var projection=source.path("projection");
    if(csv)return projection.path("columns").required(field);
    require(field.startsWith("/"));
    var node=projection.required("document");
    for(String token:field.substring(1).split("/",-1)){
      require(!token.matches(".*~(?![01]).*"));
      if("*".equals(token)){require("array".equals(str(node,"type")));node=node.required("items");continue;}
      require("object".equals(str(node,"type")));
      var key=token.replace("~1","/").replace("~0","~");
      if(has(node.path("required"),JSON.getNodeFactory().textNode(key)))required.add(field);
      node=node.path("properties").required(key);
    }
    return node;
  }
  private void verifyMaps(JsonNode manifest,String publication){
    int bytes=0;
    for(var pin:bundle.path("valueMaps")){
      String ref=str(pin,"valueMapRef");
      var def=pin.required("definition");
      int size=canonical(def).length;
      bytes+=size;
      boolean index="INDEX_REF".equals(def.path("kind").textValue());
      // The manifest lists local maps. CodelistResolver ties an index to its approved rule.
      require(size<=786432 && bytes<=1048576 && (index || has(manifest.path("valueMaps"),pin))
          && ref.endsWith("@"+publication) && str(def,"targetVocabulary").equals(str(pin,"targetVocabulary"))
          && h(def).substring(7).equals(str(pin,"definitionSha256")));
      if(index){
        require(controlled && !def.has("entries") && indexed.put(ref,pin)==null);
      }
      var codes=new HashMap<String,String>();
      String previous="";
      for(var entry:def.path("entries")){
        String code=str(entry,"code");
        require(code.equals(CellWhitespace.trim(code)) && previous.compareTo(code)<0);
        codes.put(code,str(entry,"concept"));
        previous=code;
      }
      require(maps.put(ref,Map.copyOf(codes))==null);
    }
  }
  static String context(String path){
    int i=path.lastIndexOf("/*");
    while(i>=0 && i+2<path.length() && path.charAt(i+2)!='/')i=path.lastIndexOf("/*",i-1);
    return i<0?"":path.substring(0,i+2);
  }
  private void verifyLeaf(JsonNode l,JsonNode evidence){
    String f=str(l,"field"),reader=str(l,"reader");
    var deps=new HashSet<String>();
    for(var dep:l.path("dependsOn")){
      String k=dep.asText();
      require(fields.containsKey(k) && !k.equals(f) && deps.add(k));
    }
    var col=columns.get(f);
    LotCells.verifyNumbers(col);
    // Neither the CRS for WKT nor an exact geometry encoding is negotiated by these leaves.
    require(!Set.of("WKT_V1","GEOJSON_V1").contains(reader));
    boolean text="string".equals(str(col,"type"));
    if(l.has("transformations"))require(text);
    if(l.has("constructor")){
      var inputs=new HashSet<String>();
      var roles=new HashSet<String>();
      boolean point="POINT_FROM_LAT_LON_V1".equals(l.at("/constructor/constructorId").asText());
      for(var input:l.at("/constructor/inputs")){
        String k=str(input,"fieldName");
        require(inputs.add(k) && (f.equals(k)||deps.contains(k)) && (csv || context(k).equals(context(f))));
        roles.add(str(input,"role"));
        if(!point)require("string".equals(str(columns.get(k),"type")));
      }
      require(inputs.contains(f) && (!point || roles.equals(Set.of("lat","lon"))));
    }
    if(l.has("nativeList")){
      require(text && "IDENTITY".equals(reader));
      var n=l.path("nativeList");
      if("LIST".equals(str(n,"kind"))){
        String iri=l.at("/target/propertyIri").asText();
        require(deps.isEmpty() && ("http://purl.org/dc/terms/identifier".equals(iri)
            || "urn:ns:dcterms:identifier".equals(iri)
                && HISTORICAL_LIST_BASIS.equals(bundle.at("/model/binding/basisHash").textValue())));
        if(n.has("scope")){
          boolean attested=false;
          for(var e:evidence)if(has(l.path("evidenceRefs"),e.path("id")) && "ATTESTED".equals(str(e,"kind")))attested=true;
          require(attested);
        }
      }else{
        String k=str(n,"listField");
        require(deps.contains(k) && (csv || context(k).equals(context(f))) && "LIST".equals(fields.get(k).at("/nativeList/kind").asText()));
      }
    }
    if(reader.startsWith("VALUE_MAP")){
      String ref=str(l,"valueMapRef");
      require(maps.containsKey(ref) && indexed.containsKey(ref)==l.at("/codelist/rule").isObject());
    }
    require("VALUE_MAP_V2".equals(reader)==l.has("codelist"));
    if(!l.has("codelist"))return;
    var c=l.path("codelist");
    String ref=str(l,"valueMapRef");
    if(indexed.containsKey(ref)){
      var rule=c.required("rule");
      if(v2){
        var target=l.required("target");
        same(rule.required("target"),target,"propertyIri","node");
        same(rule,l,"field","valueMapRef");
        var node=nodes.get(str(target,"node"));
        require(text && "FORWARD".equals(str(target,"direction"))
            && (csv || context(f).equals(node==null?"":node.path("portion").asText()))
            && rule.required("dependsOn").size()==deps.size());
        for(var dep:rule.get("dependsOn")){
          String k=dep.textValue();
          require(deps.contains(k) && (csv || context(k).equals(context(f)))
              && "string".equals(str(columns.get(k),"type")) && !CsvLocalKey.technical(fields.get(k)));
        }
        var scope=bundle.required("scope");
        v2Resolvers.put(f,cache.compileV2(str(scope,"tenant"),str(scope,"sourceId"),c,indexed.get(ref),model,bundle));
        return;
      }
      same(rule,l.required("target"),"propertyIri","node");
      same(rule,l,"field","valueMapRef");
      require(Set.of("string","integer","boolean").contains(str(col,"type")));
      var expected=new HashSet<String>();
      for(String path:List.of("/match/descriptionField","/validity/field")){
        var dep=rule.at(path);
        if(!dep.isMissingNode())expected.add(dep.asText());
      }
      require(expected.equals(deps));
      for(String k:deps)require((csv || context(k).equals(context(f))) && "string".equals(str(columns.get(k),"type"))
          && !CsvLocalKey.technical(fields.get(k)));
      var scope=bundle.required("scope");
      resolvers.put(f,cache.compile(str(scope,"tenant"),str(scope,"sourceId"),c,indexed.get(ref)));
      return;
    }
    var codes=maps.get(ref).keySet();
    require(text && str(c,"propertyIri").equals(l.at("/target/propertyIri").asText()) && has(l.path("evidenceRefs"),c.path("evidenceRef")));
    for(var pin:bundle.path("valueMaps"))if(ref.equals(str(pin,"valueMapRef")))
      require(str(pin,"targetVocabulary").equals(str(c,"codelistRef")+ref.substring(ref.lastIndexOf('@'))));
    for(var code:c.path("sentinels"))require(codes.contains(code.textValue()));
    if("PAIR".equals(str(c,"criterion"))){
      String k=str(c,"descriptionField");
      require(deps.contains(k) && (csv || context(k).equals(context(f))) && "string".equals(str(columns.get(k),"type")));
    }
    long matched=c.path("matched").longValue();
    require(matched>0 && matched<=codes.size());
    if(csv){
      var obs=source.path("observed");
      var stats=obs.path("columns").required(f);
      require("DISTINCT".equals(str(c,"basis")) && matched==stats.path("distinctCount").longValue()
          && c.at("/rows/matched").longValue()==obs.path("rowCount").longValue()-stats.path("nullCount").longValue());
    }else{
      long n=0;
      for(var value:col.path("enum"))if(!value.isNull()){require(codes.contains(value.textValue()));n++;}
      require("ENUM".equals(str(c,"basis")) && n==matched);
    }
  }
  private void verifyGraph(JsonNode plan){
    var live=new HashSet<String>();
    live.add("record");
    for(var leaf:fields.values())live.add(str(leaf.path("target"),"node"));
    for(var node:plan.path("nodes"))require(nodes.put(str(node,"id"),node)==null);
    for(String start:List.copyOf(live)){
      var visited=new HashSet<String>();
      String id=start;
      while(nodes.containsKey(id)){
        require(visited.add(id));
        id=str(nodes.get(id),"parent");
        live.add(id);
      }
      require(bundle.path("roots").has(id));
    }
    var used=arr();
    for(var node:plan.path("nodes"))if(live.contains(str(node,"id")))used.add(node);
    require(used.equals(bundle.path("nodes")));
    var groupIds=new HashSet<String>();
    for(var group:bundle.path("groups")){
      require(groupIds.add(str(group,"id")));
      for(var c:group.path("when"))require(fields.containsKey(str(c,"field")));
      for(var k:group.path("key"))require(fields.containsKey(k.asText()));
    }
    var types=new HashSet<String>();
    var pairs=new HashSet<String>();
    int expected=0;
    for(String id:live)expected+=nodes.containsKey(id)?nodes.get(id).path("path").size():1;
    for(var p:bundle.path("projections")){
      String id=str(p,"node"),type=str(p,"typeCode");
      int i=p.path("step").intValue();
      require(live.contains(id) && pairs.add(id+":"+i) && types.add(type));
      String strategy;
      if(i==0){
        require(str(bundle.path("roots"),id).equals(str(p,"classIri")));
        if("record".equals(id))require(type.equals(str(bundle.path("scope"),"typeCode")));
        strategy="SOURCE";
      }else{
        var step=nodes.get(id).path("path").required(i-1);
        require(str(step,"classIri").equals(str(p,"classIri")));
        for(var k:step.path("key"))require(fields.containsKey(k.asText()));
        strategy=step.path("key").isEmpty()?"OCCURRENCE":"CANONICAL_KEY";
      }
      String disposition=str(p,"onNoMatch");
      require(strategy.equals(str(p,"resolutionStrategy"))
          && ("CANONICAL_KEY".equals(strategy)?"QUARANTINE_RELATION":"NONE").equals(disposition));
      if(csv && "QUARANTINE_RELATION".equals(disposition) && nodes.get(id).path("path").get(i-1).has("recordGroup"))
        isolatedRelations.computeIfAbsent(id,k->new BitSet()).set(i);
    }
    require(types.size()==expected);
  }
}
