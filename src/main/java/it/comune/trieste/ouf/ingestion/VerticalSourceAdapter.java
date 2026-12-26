package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import java.io.IOException;
import java.time.*;
import java.util.*;

/** The durable worker owns pagination. A record cursor alone cannot express an empty page or an outcome barrier. */
final class VerticalSourceAdapter implements AdapterSpi {
  static final String MODE="VERTICAL_SOURCE_V1", ID="vertical-source-v1";
  private final RuntimePorts.GatewaySourcePort gateway;
  private final ObjectMapper json;
  final VerticalPollWorker worker;

  VerticalSourceAdapter(RuntimePorts.GatewaySourcePort gateway,ObjectMapper json,VerticalPollWorker worker){
    this.gateway=gateway;
    this.json=json.copy().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    this.worker=worker;
  }
  public String adapterId(){return ID;}
  public Set<String> acquisitionModes(){return Set.of(MODE);}
  public Compatibility compatibility(){return new Compatibility("1.0.0","1.0.0");}
  public RecordCursor open(ExecutionBundle b,Checkpoint c){throw new IllegalStateException("ING_API_PAGE_WORKER_REQUIRED");}

  record Profile(String collection,String version,String fields,String epoch,int pageSize,int maxPages,
                 Duration retention,Duration timeout,boolean revisionFromTime,String mode,boolean snapshot,
                 boolean snapshotBootstrap,boolean explicit,Duration lookback,int massDeletionGuard,Duration reconcileEvery) {}
  static Profile profile(ExecutionBundle b){
    try{return checkedProfile(b);}
    catch(IllegalArgumentException|DateTimeException|ArithmeticException malformed){throw invalid();}
  }
  private static Profile checkedProfile(ExecutionBundle b){
    var c=b.configuration();
    var extraction=PublishedActivation.map(c,"extractionProfile");
    var sync=PublishedActivation.map(extraction,"sync");
    var publishedSync=PublishedActivation.map(c,"syncProfile");
    var read=PublishedActivation.map(PublishedActivation.map(c,"readParameters"),"api");
    String collection=text(read,"collection"), fields=text(read,"fieldsSha256");
    int size=integer(read,"pageSize"), max=sync.containsKey("maxInFlightPages")?integer(sync,"maxInFlightPages"):4;
    var retention=Duration.parse(text(sync,"retention"));
    var lateness=Duration.parse(text(sync,"maxLateness"));
    var policy=PublishedActivation.map(publishedSync,"operationalPolicy");
    int timeout=integer(policy,"sourceTimeoutSeconds");
    String revision=String.valueOf(sync.getOrDefault("revisionFrom","REVISION"));
    Duration cadence=Duration.parse(text(publishedSync,"pollInterval"));
    Duration margin=sync.containsKey("clockMargin")?Duration.parse(text(sync,"clockMargin")):Duration.ofMinutes(1);
    int guard=sync.containsKey("massDeletionGuard")?integer(sync,"massDeletionGuard"):20;
    String mode=text(sync,"mode"), bootstrap=text(sync,"bootstrap"), deletions=text(sync,"deletions");
    if(!(sync.get("deltaModes") instanceof List<?> modes))throw invalid();
    boolean snapshot=modes.contains("SNAPSHOT"), snapshotBootstrap="SNAPSHOT".equals(bootstrap);
    boolean explicit="EXPLICIT".equals(deletions);
    Duration minimumLookback=lateness.plus(margin);
    Duration lookback=sync.get("lookback")==null?minimumLookback:Duration.parse(text(sync,"lookback"));
    Duration reconcile=sync.get("reconcileEvery")==null?null:Duration.parse(text(sync,"reconcileEvery"));
    String incremental=switch(mode){
      case "CURSOR" -> "CHANGE_TOKEN";
      case "WATERMARK" -> "LAST_MODIFIED";
      case "SNAPSHOT" -> "SNAPSHOT_DIFF";
      default -> throw invalid();
    };
    if(!ID.equals(c.get("adapterId")) || !"adapter://vertical-source/1".equals(c.get("adapterProfileRef"))
        || b.bindingRef()==null || !b.bindingRef().matches("gateway://sources/[a-z0-9][a-z0-9-]{0,62}")
        || !collection.matches("[a-z][a-z0-9_-]{0,62}") || !fields.matches("[0-9a-f]{64}")
        || !Set.of("CURSOR","WATERMARK","SNAPSHOT").contains(mode) || !mode.equals(read.get("deltaMode")) || !modes.contains(mode)
        || snapshotBootstrap && !snapshot
        || !snapshotBootstrap && (snapshot || !"CURSOR_FROM_START".equals(bootstrap) || !"CURSOR".equals(mode)
            || !sync.containsKey("retainedFrom") || sync.get("retainedFrom")!=null)
        || !explicit && (!"SNAPSHOT_ABSENCE".equals(deletions) || !snapshot || !"SNAPSHOT".equals(mode) && reconcile==null)
        || !"FULL_SNAPSHOT".equals(publishedSync.get("bootstrap"))
        || !incremental.equals(publishedSync.get("incremental"))
        || "WATERMARK".equals(mode) && lookback.compareTo(minimumLookback)<0
        || reconcile!=null && (!snapshot || reconcile.isZero() || reconcile.isNegative())
        || size!=integer(sync,"pageSize") || size!=integer(publishedSync,"pageSize") || size<1 || size>1000
        || max<1 || max>16 || timeout<1 || timeout>300 || retention.isNegative() || retention.isZero()
        || lateness.isNegative() || !List.of("REVISION","CHANGED_AT").contains(revision)
        || cadence.compareTo(Duration.ofMinutes(1))<0 || cadence.compareTo(Duration.ofDays(31))>0
        || retention.compareTo(cadence.multipliedBy(3))<0 || margin.isNegative() || margin.compareTo(Duration.ofMinutes(10))>0
        || guard<1 || guard>100
        || sync.containsKey("pollInterval") && !Duration.parse(text(sync,"pollInterval")).equals(cadence)
        || sync.containsKey("fieldsSha256") && !fields.equals(sync.get("fieldsSha256"))
        || sync.containsKey("schemaVersion") && !Objects.equals(read.get("schemaVersion"),sync.get("schemaVersion"))
        || !List.of("id").equals(c.get("identityFields"))
        || !"FULL_SNAPSHOT".equals(PublishedActivation.map(c,"changeRepresentationProfile").get("mode")))
      throw invalid();
    return new Profile(collection,text(read,"schemaVersion"),fields,text(sync,"epoch"),size,max,
        retention.plus(lateness).plusDays(1),Duration.ofSeconds(timeout),"CHANGED_AT".equals(revision),mode,snapshot,snapshotBootstrap,explicit,lookback,guard,reconcile);
  }
  private static int integer(Map<String,Object> map,String key){
    Object value=map.get(key);
    if(!(value instanceof Integer || value instanceof Long))throw invalid();
    return Math.toIntExact(((Number)value).longValue());
  }
  private static String text(Map<String,Object> map,String key){return PublishedActivation.text(map,key);}
  static IllegalArgumentException invalid(){return new IllegalArgumentException("ING_EXECUTION_PROFILE_INVALID");}

  record Schema(JsonNode fields,JsonNode geometry,JsonNode key) {
    Schema(JsonNode fields,JsonNode geometry){this(fields,geometry,null);}
  }
  record Page(JsonNode body,String version,String fields,String epoch,Schema schema,RuntimePorts.GatewayFailure verificationFailure,Copied copied) {
    Page(JsonNode body,String version,String fields,String epoch,Schema schema,RuntimePorts.GatewayFailure verificationFailure){
      this(body,version,fields,epoch,schema,verificationFailure,null);
    }
    Page(JsonNode body,String version,String fields,String epoch,Schema schema){this(body,version,fields,epoch,schema,null);}
    boolean approved(Profile p){return p.version.equals(version) && p.fields.equals(fields);}
  }
  /** The identity of an item as the source sent it, taken before the fields not approved are removed. */
  record Proof(String id,String sha256,String legacySha256) {}
  /** Where a page lies in a local copy. With fields null the whole approved schema is in use. */
  record Copied(UUID copy,int number,Set<String> fields,List<Proof> proofs,int limit) {
    // Before storage the download validates the page against its own frozen limit.
    Copied(UUID copy,int number,Set<String> fields,List<Proof> proofs){this(copy,number,fields,proofs,0);}
  }
  /** The fields named by the approved publication, or null when it takes the whole approved schema. */
  static SortedSet<String> approvedFields(ExecutionBundle b){
    if(!(b.configuration().get("expectedFieldNames") instanceof List<?> projection))return null;
    var fields=new TreeSet<String>();
    for(Object name:projection)fields.add((String)name);
    fields.add("id");
    if(b.configuration().get("publishedBundle") instanceof Map<?,?> published
        && published.get(RowProvenance.MAPPINGS) instanceof Map<?,?> rules && rules.get("mappings") instanceof List<?> mappings)
      for(Object rule:mappings)if(rule instanceof Map<?,?> named && named.get("sourceField") instanceof String field)fields.add(field);
    return fields;
  }
  /** Everything a copy depends on. With the same value another publication can use the same copy. */
  static String contract(ExecutionBundle b,Profile p){
    return VerticalCanonicalJson.hash(LotJson.JSON.valueToTree(Arrays.asList(b.bindingRef(),p.collection,p.epoch,p.version,p.fields,
        p.mode,p.explicit,p.revisionFromTime,approvedFields(b))));
  }
  /**
   * Checks every item against the approved contract and removes the fields not approved. An item refused here is refused
   * again, with its evidence, when the checks reach it. A snapshot with such an item is not a snapshot: it is not saved.
   */
  Page approvedCopy(Page page,ExecutionBundle b,Profile p,String tenant,String mode){
    var fields=approvedFields(b);
    var body=(com.fasterxml.jackson.databind.node.ObjectNode)page.body.deepCopy();
    var proofs=new ArrayList<Proof>();
    if(!body.path("items").isArray())throw badPage();
    var items=(com.fasterxml.jackson.databind.node.ArrayNode)body.path("items");
    for(int i=0;i<items.size();i++){
      var item=items.get(i);
      try{
        var event=event(item,page.schema,p,tenant,b,proofs.size());
        proofs.add(new Proof(event.id,event.digest,event.legacyDigest));
      }catch(IllegalArgumentException|DateTimeException|ArithmeticException refused){
        if("SNAPSHOT".equals(mode))throw refused;
        proofs.add(new Proof(null,null,null));
        // Preserve the ordinal and refusal, never the malformed input.
        items.set(i,json.createObjectNode());
        continue;
      }
      ((com.fasterxml.jackson.databind.node.ObjectNode)item).retain("id","op","changedAt","revision","properties");
      if(fields!=null && item.path("properties") instanceof com.fasterxml.jackson.databind.node.ObjectNode properties)
        properties.retain(fields);
    }
    return new Page(body,page.version,page.fields,page.epoch,page.schema,null,new Copied(null,0,fields,proofs));
  }
  private Schema projected(Schema schema,Set<String> names){
    if(names==null || schema==null || schema.fields==null)return schema;
    var fields=json.createArrayNode();
    schema.fields.forEach(field->{if(names.contains(field.path("name").textValue()))fields.add(field);});
    return new Schema(fields,schema.geometry,schema.key);
  }
  /** The event of an item already checked and reduced. Its digests are those of what the source sent. */
  Event copied(JsonNode item,Copied copy,int index,Schema schema,Profile p,String tenant,ExecutionBundle b,long ordinal,
      Long generation,String snapshotAt){
    var proof=copy.proofs.get(index);
    if(proof.id==null || !proof.id.equals(required(item,"id")))throw badPage();
    return observation(item,projected(schema,copy.fields),p,tenant,b,ordinal,generation,snapshotAt,proof);
  }
  Page fetch(ExecutionBundle b,Profile p,String cursor,String correlation){
    return fetch(b,p,p.mode,cursor,null,correlation);
  }
  Page fetch(ExecutionBundle b,Profile p,String mode,String cursor,Instant changedSince,String correlation){
    return fetch(b,p,mode,cursor,changedSince,correlation,p.pageSize,false);
  }
  Page fetch(ExecutionBundle b,Profile p,String mode,String cursor,Instant changedSince,String correlation,int limit,boolean schemaChange){
    var parameters=new LinkedHashMap<String,Object>();
    parameters.put("resource","ITEMS");parameters.put("collection",p.collection);
    parameters.put("mode",mode);parameters.put("limit",limit);
    if(cursor!=null)parameters.put("cursor",cursor);
    else if("WATERMARK".equals(mode)){
      if(changedSince==null)throw badPage();
      parameters.put("changedSince",changedSince.toString());
    }
    var response=gateway.fetchPage(b.bindingRef(),parameters,correlation,p.timeout);
    var page=parse(response.body());
    String epoch=required(page,"epoch");
    if(!p.collection.equals(required(page,"collection")) || !mode.equals(required(page,"mode"))
        || response.epoch()!=null && !epoch.equals(response.epoch()))throw badPage();
    String version=page.path("schemaVersion").textValue();
    if(schemaChange){
      if(version==null || !version.matches("[A-Za-z0-9._:-]{1,128}"))return new Page(page,"unverified",null,epoch,null);
      if(response.schemaVersion()!=null && !version.equals(response.schemaVersion())
          || page.hasNonNull("fieldsSha256") && !page.path("fieldsSha256").isTextual())return new Page(page,version,null,epoch,null);
    }else if(version==null || version.isEmpty() || response.schemaVersion()!=null && !version.equals(response.schemaVersion()))throw badPage();
    String fields=page.path("fieldsSha256").textValue();
    if(!epoch.equals(p.epoch))return new Page(page,version,fields,epoch,null);
    if(schemaChange)return verifyPageSchema(b,p,new Page(page,version,fields,epoch,null),correlation);
    Schema schema=null;
    if(fields==null){
      var metadata=gateway.fetchPage(b.bindingRef(),Map.of("resource","SCHEMA","collection",p.collection),correlation,p.timeout);
      var observed=parse(metadata.body());
      if(!p.collection.equals(required(observed,"collection"))
          || metadata.schemaVersion()!=null && !metadata.schemaVersion().equals(required(observed,"schemaVersion")))throw badPage();
      if(metadata.epoch()!=null && !epoch.equals(metadata.epoch()))return new Page(page,version,null,metadata.epoch(),null);
      fields=required(observed,"fieldsSha256");
      if(!version.equals(required(observed,"schemaVersion")))return new Page(page,version,null,epoch,null); // G3: never approved
      if(page.path("items").size()>0 && version.equals(p.version) && fields.equals(p.fields))
        schema=verifiedSchema(observed,fields);
    }
    var rendering=new Page(page,version,fields,epoch,schema);
    if(rendering.approved(p) && page.path("items").size()>0 && schema==null){
      schema=readSchema(b,p,rendering,correlation);
      if(schema==null)return new Page(page,version,null,epoch,null);
    }
    return new Page(page,version,fields,epoch,schema);
  }
  private Page verifyPageSchema(ExecutionBundle b,Profile p,Page page,String correlation){
    if(page.fields!=null && !page.fields.matches("[0-9a-f]{64}"))
      return new Page(page.body,page.version,null,page.epoch,null);
    if(page.fields!=null && page.approved(p) && page.body.path("items").isArray() && page.body.path("items").isEmpty())return page;
    if(page.fields!=null && !page.approved(p))return page;
    try{
      var schema=readSchema(b,p,page,correlation,true);
      if(schema==null)return new Page(page.body,page.version,null,page.epoch,null);
      return new Page(page.body,page.version,VerticalCanonicalJson.hash(schema.fields),page.epoch,schema);
    }catch(RuntimePorts.GatewayFailure unavailable){
      if(page.fields!=null)throw unavailable;
      return new Page(page.body,page.version,null,page.epoch,null,unavailable);
    }catch(IllegalArgumentException unavailable){
      return new Page(page.body,page.version,null,page.epoch,null);
    }
  }
  JsonNode parse(byte[] bytes){
    try{
      var node=json.readTree(bytes);
      if(node!=null && node.isObject())return node;
    }catch(IOException malformed){ /* Unconfirmed remote reply. */ }
    if(ExchangeScope.active())throw new LotRuntime.Transient(null);
    throw badPage();
  }
  /** A publication can outlive source retention. Check after reading the tokenless page, before admitting it. */
  String bootstrapBlock(ExecutionBundle b,Profile p,String correlation){
    var catalog=parse(gateway.fetchPage(b.bindingRef(),Map.of("resource","COLLECTIONS"),correlation,p.timeout).body());
    var entries=catalog.path("collections");
    if(!entries.isArray())throw badPage();
    JsonNode selected=null;
    for(var entry:entries)if(p.collection.equals(entry.path("collection").textValue())){
      if(selected!=null)throw badPage();
      selected=entry;
    }
    if(selected==null || !selected.has("retainedFrom") || !selected.path("epoch").isTextual())return "API_BOOTSTRAP_UNPROVEN";
    if(!p.epoch.equals(selected.get("epoch").textValue()))return "SOURCE_EPOCH_CHANGED";
    return selected.get("retainedFrom").isNull()?null:"POSITION_LOST";
  }
  private Schema readSchema(ExecutionBundle b,Profile p,Page page,String correlation){
    return readSchema(b,p,page,correlation,false);
  }
  Schema readSchema(ExecutionBundle b,Profile p,Page page,String correlation,boolean requireAttribution){
    var response=gateway.fetchPage(b.bindingRef(),Map.of("resource","SCHEMA","collection",p.collection),correlation,p.timeout);
    var schema=parse(response.body());
    String bodyEpoch=schema.path("epoch").textValue();
    if(!p.collection.equals(required(schema,"collection")) || !page.version.equals(required(schema,"schemaVersion"))
        || response.schemaVersion()!=null && !page.version.equals(response.schemaVersion())
        || response.epoch()!=null && !page.epoch.equals(response.epoch())
        || bodyEpoch!=null && !page.epoch.equals(bodyEpoch)
        || requireAttribution && page.fields==null && bodyEpoch==null && response.epoch()==null)return null;
    String digest=required(schema,"fieldsSha256");
    var verified=verifiedSchema(schema,page.fields==null && requireAttribution?digest:page.fields);
    if(verified!=null && requireAttribution && page.fields==null){
      if(!verified.key.isArray() || verified.key.isEmpty() || !schema.has("geometry"))return null;
      var versionInput=json.createArrayNode().add(verified.fields).add(verified.key).add(verified.geometry);
      if(!page.version.equals(VerticalCanonicalJson.hash(versionInput)))return null;
    }
    return verified;
  }
  private Schema verifiedSchema(JsonNode schema,String fingerprint){
    var fields=schema.path("fields");
    if(!fields.isArray() || fields.size()>1024)throw badPage();
    var ordered=new TreeMap<String,JsonNode>();
    for(var field:fields){
      if(!field.isObject() || field.size()!=4 || !field.path("nullable").isBoolean() || !field.path("description").isTextual()
          || !field.path("type").isTextual() || ordered.put(required(field,"name"),field)!=null)throw badPage();
    }
    var sorted=json.createArrayNode();ordered.values().forEach(sorted::add);
    var digest=VerticalCanonicalJson.hash(sorted);
    return digest.equals(fingerprint) && digest.equals(required(schema,"fieldsSha256"))
      ?new Schema(sorted,schema.get("geometry"),schema.path("key")):null;
  }
  static String required(JsonNode node,String key){
    String value=node.path(key).textValue();
    if(value==null || value.isEmpty())throw badPage();
    return value;
  }
  static IllegalArgumentException badPage(){return new IllegalArgumentException("ING_API_RESPONSE_INVALID");}
  record Event(String id,long revision,String version,String digest,String wireId,SourceRecord record,
               String epoch,String kind,Long generation,Instant changedAt,String legacyDigest) {}
  private static void validateProperties(JsonNode properties,Schema schema,long ordinal){
    if(schema==null)throw badPage();
    var descriptors=schema.fields();
    if(!properties.isObject() || descriptors==null || !descriptors.isArray() || properties.size()!=descriptors.size())throw badPage();
    for(var field:descriptors){
      String name=required(field,"name");
      var value=properties.path(name);
      if(value.isNull() && field.path("nullable").booleanValue())continue;
      String type=required(field,"type");
      boolean valid=switch(type){
        case "string" -> value.isTextual();
        case "integer" -> value.isIntegralNumber();
        case "decimal" -> value.isNumber();
        case "boolean" -> value.isBoolean();
        case "date","datetime" -> {
          if(!value.isTextual())yield false;
          if(type.equals("date"))LocalDate.parse(value.textValue());else OffsetDateTime.parse(value.textValue());
          yield true;
        }
        case "geometry" -> {
          var geometry=schema.geometry();
          if(!value.isObject() || geometry==null || !name.equals(geometry.path("field").textValue())
              || !required(geometry,"type").equals(value.path("type").textValue()))yield false;
          ValueGeometry.geoJson(value.toString(),ordinal);
          yield true;
        }
        default -> false;
      };
      if(!valid)throw badPage();
    }
  }
  Event event(JsonNode item,Schema schema,Profile p,String tenant,ExecutionBundle b,long ordinal){
    return observation(item,schema,p,tenant,b,ordinal,null,null);
  }
  Event observation(JsonNode item,Schema schema,Profile p,String tenant,ExecutionBundle b,long ordinal,Long generation,String snapshotAt){
    return observation(item,schema,p,tenant,b,ordinal,generation,snapshotAt,null);
  }
  private Event observation(JsonNode item,Schema schema,Profile p,String tenant,ExecutionBundle b,long ordinal,Long generation,
      String snapshotAt,Proof proof){
    String id=required(item,"id");
    if(id.codePointCount(0,id.length())>256 || id.codePoints().anyMatch(Character::isISOControl))throw badPage();
    String op=required(item,"op"), changed=required(item,"changedAt");
    Instant at=OffsetDateTime.parse(changed).toInstant();
    long revision;
    if(p.revisionFromTime){
      revision=Math.addExact(Math.multiplyExact(at.getEpochSecond(),1_000_000L),at.getNano()/1000);
    }else{
      var r=item.path("revision");
      if(!r.isIntegralNumber() || !r.canConvertToLong())throw badPage();
      revision=r.longValue();
    }
    var properties=item.path("properties");
    if("UPSERT".equals(op) && CodelistIndexCache.vertical(b)
        && b.configuration().get("expectedFieldNames") instanceof List<?> projected
        && projected.stream().anyMatch(name->!properties.has((String)name)))throw new LotRuntime.Transient(null);
    if("UPSERT".equals(op))validateProperties(properties,schema,ordinal);
    if("UPSERT".equals(op) && b.configuration().get("expectedFieldNames") instanceof List<?> expected
        && expected.stream().anyMatch(field->!properties.has((String)field)))throw badPage();
    if(revision<1 || !("DELETE".equals(op)?!item.has("properties"):
        "UPSERT".equals(op) && properties.isObject() && id.equals(properties.path("id").textValue())))throw badPage();
    String kind=generation==null?"EVENT":"DELETE".equals(op)?"SNAPSHOT_DELETE":"PRESENCE";
    if("DELETE".equals(op) && !p.explicit)throw badPage();
    Map<String,Object> data=properties.isObject()?json.convertValue(properties,
        new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>(){}):Map.of();
    return observation(p,tenant,b,ordinal,id,revision,kind,generation,snapshotAt,changed,op,data,
        proof==null?itemDigest(item):proof.sha256,proof==null?VerticalCanonicalJson.hash(item):proof.legacySha256);
  }
  static String itemDigest(JsonNode item){
    if(!item.isObject())throw badPage();
    var canonical=(com.fasterxml.jackson.databind.node.ObjectNode)item.deepCopy();
    if(item.has("revision")){
      var received=item.get("revision");
      if(!received.isIntegralNumber() || !received.canConvertToLong() || received.longValue()<1)throw badPage();
      canonical.put("revision",Long.toString(received.longValue()));
    }
    return VerticalCanonicalJson.hash(canonical);
  }
  Event absence(JsonNode proof,Profile p,String tenant,ExecutionBundle b,long ordinal){
    String id=required(proof,"sourceObjectId"),at=required(proof,"snapshotAt");
    return observation(p,tenant,b,ordinal,id,Long.parseLong(required(proof,"lastRevision")),"ABSENCE",
        proof.get("generation").longValue(),at,at,"DELETE",Map.of(),VerticalCanonicalJson.hash(proof),null);
  }
  private Event observation(Profile p,String tenant,ExecutionBundle b,long ordinal,String id,long revision,String kind,
      Long generation,String snapshotAt,String changed,String op,Map<String,Object> data,String digest,String legacyDigest){
    var key=json.createArrayNode().add(tenant).add(b.sourceId()).add(p.collection).add(p.epoch).add(kind)
        .add(id).add(Long.toString(revision));
    if(generation==null)key.addNull();else key.add(generation.longValue());
    key.add(CanonicalRecordPipeline.bundleRef(b));
    String wireId="api:"+VerticalCanonicalJson.hash(key);
    var observation=new LinkedHashMap<String,Object>(Map.of("schema","ouf.api-observation.v1","kind",kind,
        "epoch",p.epoch,"renderedSchemaVersion",p.version,"itemSha256",digest));
    observation.put("generation",generation);observation.put("snapshotAt",snapshotAt);
    var provenance=new LinkedHashMap<String,Object>(Map.of("operation","DELETE".equals(op)?"TOMBSTONE":"UPSERT",
        "observedAt",changed,"sourceRevision",Long.toString(revision),"apiObservation",observation));
    if(generation!=null)provenance.put("eventSequence",generation);
    return new Event(id,revision,p.version,digest,wireId,new SourceRecord(id,ordinal,data,provenance),
        p.epoch,kind,generation,OffsetDateTime.parse(changed).toInstant(),legacyDigest);
  }
}
