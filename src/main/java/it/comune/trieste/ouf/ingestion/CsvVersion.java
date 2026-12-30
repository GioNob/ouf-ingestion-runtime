package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.IOException;
import java.util.*;

/** Private CHECK evidence. Neither the delivery IDs nor the grant contain public identities. */
final class CsvVersion {
  private CsvVersion(){}
  /** A definitive verdict, with the status and the code of the contract. */
  static class Refused extends IllegalArgumentException {
    final int status;
    final String code;
    /** The final state of a comparison, when its owner sent one. */
    final JsonNode terminal;
    Refused(int status,String code){this(status,code,null);}
    Refused(int status,String code,JsonNode terminal){
      super(code);
      this.status=status;
      this.code=code;
      this.terminal=terminal;
    }
  }
  static final class BaseChanged extends Refused {
    BaseChanged(){this(null);}
    BaseChanged(JsonNode terminal){super(409,"CSV_BASE_CHANGED",terminal);}
  }
  static final class NoEntries extends Refused {
    NoEntries(){super(422,"CSV_ALL_ROWS_QUARANTINED");}
  }
  /** The status that belongs to a code. */
  static int status(String code){
    return switch(code){
      case "CSV_AUTHORITY" -> 403;
      case "CSV_EXPIRED","CSV_WITHDRAWN" -> 410;
      case "CSV_REF","CSV_DRIFT","CSV_GROUP_CONFLICT","CSV_INCOMPLETE","CSV_BASE_CHANGED" -> 409;
      case "UDP_LOT_TOO_LARGE" -> 413;
      default -> 422;
    };
  }
  /** Every object of the base returns with its key, changes key, is kept or ceases: none is left out, none is invented. */
  static void balance(JsonNode version,JsonNode previous){
    var counts=version.required("confirmedCounts");
    long told=(long)counts.required("recognized").intValue()-counts.required("returned").intValue()
        +counts.required("kept").intValue()+counts.required("ceased").intValue();
    long found=LotFeed.position(previous.required("outcome").required("represented"))
        +previous.at("/csvVersion/confirmedCounts").required("kept").intValue();
    if(told!=found)throw new Refused(422,"CSV_COUNTS");
  }
  static final String AMBIGUOUS="!NODE_IDENTITY_AMBIGUOUS";
  private static final int MAX_TYPED_COLUMNS=512,MAX_COLUMNS=1024,MAX_CELLS=2_000_000;

  private static final class Schema {
    static final JsonNode DOCUMENT=load();
    private static JsonNode load(){
      try(var in=CsvVersion.class.getResourceAsStream("/ouf.csv-version.v1.schema.json")){
        return JSON.readTree(Objects.requireNonNull(in));
      }catch(IOException bad){throw new IllegalStateException("ING_CSV_VERSION_SCHEMA");}
    }
  }
  static void shape(String definition,JsonNode value){
    // Use the extended dialect (including maximum, maxItems and uniqueItems).
    CONTRACTS.exchange(Schema.DOCUMENT,definition,value);
  }

  // Keep the pinned exchange intact. Only its asset definition is replaced, and checked by the
  // version schema in its own document so local references cannot resolve against the wrong profile.
  private static final Map<JsonNode,JsonNode> exchanges=new IdentityHashMap<>();
  static void exchange(JsonNode candidate,boolean v2){
    shape("asset",candidate.required("asset"));
    var original=!v2?CodelistExchange.SCHEMA:CodelistV2Exchange.third(candidate.path("evidence"))
        ?CodelistV2Exchange.ThirdWire.SCHEMA:CodelistV2Exchange.Wire.SCHEMA;
    JsonNode schema;
    synchronized(exchanges){
      schema=exchanges.computeIfAbsent(original,wire->{
        ObjectNode copy=wire.deepCopy();
        copy.withObject("/$defs").putObject("asset").put("type","object");
        return copy;
      });
    }
    CONTRACTS.exchange(schema,"check",CodelistExchange.withoutLinks(candidate));
  }

  static void verify(JsonNode candidate,JsonNode grant){
    var asset=candidate.required("asset");
    shape("asset",asset);
    var version=asset.required("version");
    var plan=version.required("identityPlan");
    var mapping=candidate.required("mapping");
    var source=candidate.at("/evidence/model/source");
    var scope=mapping.required("scope");
    require(h(candidate).equals(str(grant,"candidateHash")) && scope.equals(grant.required("scope"))
        && "CSV".equals(str(source,"mode")) && asset.required("fileHash").equals(source.at("/observed/fileHash"))
        && asset.required("unitProfileRef").equals(source.required("unitProfileRef"))
        && asset.required("unitProfileRef").equals(mapping.at("/source/unitProfileRef"))
        && asset.required("rows").equals(source.at("/observed/rowCount"))
        && asset.path("groupCount").asInt()<=asset.path("rows").asInt()
        && asset.path("groupCount").asInt()*1000L>=asset.path("rows").asInt()
        && h(plan).equals(str(version,"identityPlanHash")));
    // Excluded columns still occupy cells in the transported file.
    var header=source.at("/projection/header");
    int rows=asset.required("rows").intValue();
    require(header.isArray() && !header.isEmpty());
    if(header.size()>MAX_COLUMNS
        || mapping.required("include").size()>MAX_TYPED_COLUMNS
        || rows>LotBulkSettings.SINGLE_ROWS || (long)rows*header.size()>MAX_CELLS)
      throw new Refused(413,"UDP_LOT_TOO_LARGE");
    var counts=version.required("confirmedCounts");
    int recognized=counts.path("recognized").intValue();
    int represented=counts.path("new").intValue()+recognized;
    if(represented==0)throw new NoEntries();
    require(represented+counts.path("heldRows").intValue()<=asset.path("rows").intValue()
        && counts.path("returned").intValue()<=recognized
        && (!version.path("confirmUncertainCessations").asBoolean() || counts.path("heldRows").intValue()>0));
    var changes=renames(plan);
    if("NEW".equals(str(version,"mode"))){
      require(plan.at("/retired/groups").isEmpty() && plan.at("/retired/nodes").isEmpty());
      require(changes.isEmpty() && recognized==0 && counts.path("kept").intValue()==0 && counts.path("ceased").intValue()==0);
    }else{
      require(version.required("sourceId").equals(scope.required("sourceId"))
          && !version.required("basePublicationRef").equals(scope.required("bundleRef"))
          && !version.required("basePracticeRef").equals(mapping.required("onboardingVersionId")));
      if(version.required("confirmReplacement").booleanValue()!=(recognized==0 && counts.path("ceased").intValue()>0))
        throw new Refused(422,"CSV_REPLACEMENT_CONFIRMATION");
      for(String to:changes.values())require(has(source.at("/projection/header"),TextNode.valueOf(to)));
    }
    owners(mapping,plan);
  }

  private static void owners(JsonNode mapping,JsonNode plan){
    var fields=new HashMap<String,String>();
    var rootFields=new HashSet<String>();
    for(var leaf:mapping.required("include")){
      require(fields.put(str(leaf,"field"),leaf.path("reader").asText(""))==null);
      if("record".equals(leaf.at("/target/node").textValue()) && (CsvLocalKey.technical(leaf)
          || "IDENTITY".equals(leaf.at("/target/role").textValue()) && !leaf.at("/target/propertyIri").asText("").isBlank()))
        rootFields.add(str(leaf,"field"));
    }
    var groups=new HashMap<String,JsonNode>();
    var ids=new HashSet<String>();
    for(var group:mapping.required("groups")){
      String id=str(group,"id");
      require(ids.add(id) && !id.startsWith("!") && !group.path("reason").asText().startsWith("!"));
      if("INCLUDE".equals(str(group,"action")))groups.put(id,group);
    }
    String root=str(plan.at("/groups/0"),"roleRef");
    var declared=new HashMap<String,JsonNode>();
    for(var g:plan.required("groups")){
      String id=str(g,"group");
      var group=groups.get(id);
      require(group!=null && declared.put(id,g)==null && root.equals(str(g,"roleRef"))
          && group.required("scope").equals(g.required("scope")));
      components(g,group,fields);
      for(var part:g.required("key"))require(rootFields.contains(str(part,"field")));
    }
    require(groups.size()==declared.size());
    var paths=new HashSet<List<String>>();
    var roles=new HashSet<String>();
    roles.add(root);
    var links=new HashMap<List<String>,JsonNode>();
    for(var link:plan.required("nodes")){
      require(roles.add(str(link,"roleRef"))
          && paths.add(path(link))
          && links.put(List.of(str(link,"node"),link.required("step").asText()),link)==null);
    }
    var parents=new HashMap<String,String>();
    parents.put("record",root);
    for(var node:mapping.path("nodes")){
      var last=links.get(List.of(str(node,"id"),Integer.toString(node.required("path").size())));
      require(last!=null && parents.put(str(node,"id"),str(last,"roleRef"))==null);
    }
    for(var node:mapping.path("nodes")){
      String parent=parents.get(str(node,"parent"));
      int i=0;
      for(var step:node.required("path")){
        var link=links.remove(List.of(str(node,"id"),Integer.toString(++i)));
        require(link!=null && str(link,"parentRoleRef").equals(parent));
        for(String name:List.of("direction","propertyIri","recordGroup"))
          require(link.path(name).equals(step.path(name)));
        if(step.required("key").isEmpty())require(link.has("singlePerParent") && !step.has("identityScope"));
        else{
          components(link,step,fields);
          if(step.has("recordGroup")){
            var dest=declared.get(str(step,"recordGroup"));
            require(dest!=null && !step.path("optionalKey").asBoolean()
                && "LOT".equals(step.path("identityScope").asText("LOT"))
                && dest.required("key").size()==link.required("key").size());
            for(int j=0;j<link.required("key").size();j++)
              require(dest.path("key").get(j).required("type").equals(link.path("key").get(j).required("type")));
          }else require(step.required("identityScope").equals(link.required("identityScope"))
              && step.path("optionalKey").asBoolean()==link.required("optionalKey").booleanValue());
        }
        parent=str(link,"roleRef");
      }
    }
    require(links.isEmpty());
    for(var group:plan.at("/retired/groups"))
      require(root.equals(str(group,"roleRef")) && declared.put(str(group,"group"),group)==null);
    for(var link:plan.at("/retired/nodes"))
      require(roles.add(str(link,"roleRef")) && paths.add(path(link)));
    var types=new HashMap<String,String>();
    for(var section:List.of(plan,plan.required("retired")))
      for(String kind:List.of("groups","nodes"))for(var owner:section.required(kind)){
        var names=new HashSet<String>();
        var refs=new HashSet<String>();
        for(var part:owner.path("key")){
          String field=str(part,"field"),type=str(part,"type");
          require(names.add(field) && refs.add(str(part,"componentRef"))
              && types.computeIfAbsent(field,k->type).equals(type));
        }
      }
  }

  private static void components(JsonNode owner,JsonNode definition,Map<String,String> fields){
    int i=0;
    for(var part:owner.required("key")){
      String field=str(part,"field");
      require(fields.containsKey(field) && str(part,"type").equals(CsvKeyPart.type(fields.get(field)))
          && definition.required("key").required(i++).equals(part.required("field")));
    }
    require(i==definition.required("key").size());
  }

  private static Map<String,String> renames(JsonNode plan){
    var changes=new HashMap<String,String>();
    var targets=new HashSet<String>();
    for(var change:plan.required("correspondences")){
      String from=str(change,"from"),to=str(change,"to");
      require("RENAME".equals(str(change,"kind")) && !from.equals(to)
          && changes.put(from,to)==null && targets.add(to));
    }
    return changes;
  }

  static void continuity(JsonNode prior,JsonNode binding){
    var current=binding.at("/csvVersion/identityPlan");
    var changes=renames(current);
    for(var entry:changes.entrySet())
      require(has(prior.required("csvHeader"),TextNode.valueOf(entry.getKey()))
          && has(binding.required("csvHeader"),TextNode.valueOf(entry.getValue())));
    for(var from:changes.keySet())require(changes.containsValue(from)
        || !has(binding.required("csvHeader"),TextNode.valueOf(from)));
    for(var to:changes.values())require(changes.containsKey(to)
        || !has(prior.required("csvHeader"),TextNode.valueOf(to)));
    ObjectNode old=prior.at("/csvVersion/identityPlan").deepCopy();
    var targets=new HashSet<>(changes.values());
    var knownTypes=new HashMap<String,String>();
    var refs=new HashSet<String>();
    // Simultaneous substitution, including swaps. Never infer a rename from matching values.
    for(var section:List.of(old,old.required("retired")))
      for(String kind:List.of("groups","nodes"))for(var owner:section.required(kind))for(var part:owner.path("key")){
        String field=str(part,"field");
        require(!targets.contains(field) || changes.containsKey(field));
        String to=changes.getOrDefault(field,field);
        ((ObjectNode)part).put("field",to);
        knownTypes.put(to,str(part,"type"));
        refs.add(str(part,"componentRef"));
      }
    var groups=new LinkedHashMap<String,JsonNode>();
    var paths=new LinkedHashMap<List<String>,JsonNode>();
    var columnsByTypes=new HashMap<List<String>,Set<List<String>>>();
    for(var section:List.of(old.required("retired"),old)){
      for(var group:section.required("groups")){
        groups.put(str(group,"group"),group);
        columnsByTypes.computeIfAbsent(parts(group,"type"),k->new HashSet<>()).add(parts(group,"field"));
      }
      for(var link:section.required("nodes"))paths.put(path(link),link);
    }
    String root=str(old.at("/groups/0"),"roleRef");
    var active=new HashSet<List<List<String>>>();
    for(var group:old.required("groups"))active.add(List.of(parts(group,"field"),parts(group,"type")));
    boolean continued=false;
    for(var group:current.required("groups")){
      require(root.equals(str(group,"roleRef")));
      var known=groups.remove(str(group,"group"));
      var columns=parts(group,"field");
      var types=parts(group,"type");
      if(known!=null)require(known.equals(group));
      else{
        var alike=columnsByTypes.get(types);
        require(alike==null || alike.contains(columns));
        fresh(group,knownTypes,refs);
      }
      continued |= active.contains(List.of(columns,types));
    }
    require(continued && current.at("/retired/groups").equals(arr().addAll(groups.values())));
    for(var link:current.required("nodes")){
      var known=paths.remove(path(link));
      if(known==null)fresh(link,knownTypes,refs);
      else require(role(known).equals(role(link)));
    }
    require(current.at("/retired/nodes").equals(arr().addAll(paths.values())));
  }

  private static void fresh(JsonNode owner,Map<String,String> types,Set<String> refs){
    for(var part:owner.path("key")){
      String type=str(part,"type");
      require(type.equals(types.getOrDefault(str(part,"field"),type)) && refs.add(str(part,"componentRef")));
    }
  }

  private static List<String> parts(JsonNode owner,String name){
    return owner.required("key").valueStream().map(part->str(part,name)).toList();
  }

  private static List<String> path(JsonNode link){
    return List.of(str(link,"parentRoleRef"),str(link,"propertyIri"),str(link,"direction"));
  }

  private static JsonNode role(JsonNode link){
    ObjectNode stable=link.deepCopy();
    stable.remove(List.of("node","step","singlePerParent"));
    if(stable.has("recordGroup"))stable.put("recordGroup",true);
    return stable;
  }
}
