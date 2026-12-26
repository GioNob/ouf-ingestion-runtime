package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** One classification for the approved leaves, their executable targets and the staged handoff. */
final class MappingAccess {
  static final class InvalidChoice extends IllegalArgumentException {
    InvalidChoice(){super("CSV_LINK_APPROVAL_INVALID");}
  }
  private static final String POLICY="urn:ouf:csv:access:v1";
  private static final Set<String> LEGACY=Set.of("OPEN","ANONYMOUS");
  final boolean csvV1;
  private JsonNode handoffLabels;

  MappingAccess(boolean csv,JsonNode leaves){
    // One marked leaf (even excluded) precludes fallback to the historical rules.
    csvV1=leaves.valueStream().anyMatch(l->POLICY.equals(l.path("policyRef").textValue()));
    require(!csvV1 || csv);
  }

  void leaf(JsonNode leaf){
    String label=str(leaf,"dataAccessLabel");
    String reason=str(leaf,"accessReason");
    if(!csvV1){
      require(LEGACY.contains(label));
      return;
    }
    require(POLICY.equals(str(leaf,"policyRef")));
    require(switch(label){
      case "RESTRICTED" -> reason.equals("Riservata per difetto.");
      case "OPEN" -> reason.equals("Apertura esplicita in THS.") && "INCLUDE".equals(str(leaf,"action"));
      default -> false;
    });
  }

  void dependencies(JsonNode leaf,Map<String,JsonNode> fields){
    if(csvV1 && "OPEN".equals(str(leaf,"dataAccessLabel")))
      for(var dep:leaf.path("dependsOn"))require("OPEN".equals(str(fields.get(dep.textValue()),"dataAccessLabel")));
  }

  void publication(MappingPlan plan,JsonNode udp,JsonNode policies){
    var materialization=udp.path("materialization");
    if(!csvV1){
      var relationships=new HashSet<String>();
      for(var node:plan.bundle.required("nodes"))for(var edge:node.required("path"))
        relationships.add(str(edge,"propertyIri"));
      var properties=new HashSet<>(materialization.findValuesAsText("propertyIri"));
      for(var leaf:plan.fields.values())require(properties.contains(str(leaf.required("target"),"propertyIri")));
      for(var rule:policies)if("RELATIONSHIP".equals(rule.path("scope").textValue()))
        relationships.remove(str(rule,"target"));
      require(relationships.isEmpty());
      legacyLabels(plan,policies,"label");
      return;
    }

    var labelsByRelation=relationLabels(plan);
    var properties=new HashMap<String,String>();
    String point=null;
    for(var leaf:plan.fields.values()){
      if(CsvLocalKey.technical(leaf))continue;
      String iri=str(leaf.required("target"),"propertyIri"),label=str(leaf,"dataAccessLabel");
      if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").textValue())){
        require(point==null || point.equals(iri));
        point=iri;
      }
      String previous=properties.putIfAbsent(iri,label);
      require(previous==null || previous.equals(label));
    }
    var remaining=new HashMap<>(properties);
    var ordered=new LinkedHashSet<String>();
    require(policies.isArray() && !policies.isEmpty());
    for(var rule:policies){
      String iri=str(rule,"target"),label=str(rule,"label");
      switch(str(rule,"scope")){
        case "PROPERTY" -> require(label.equals(remaining.remove(iri)));
        case "RELATIONSHIP" -> require(label.equals(labelsByRelation.remove(iri)));
        default -> throw invalid();
      }
      ordered.add(label);
    }
    require(remaining.isEmpty() && labelsByRelation.isEmpty());
    var entries=materialization.path("properties");
    require(entries.isArray());
    var geometry=udp.at("/spatial/geometry");
    require((point==null)==geometry.isMissingNode());
    for(var entry:entries){
      String iri=str(entry,"propertyIri");
      require(iri.equals(str(entry,"sourceField")) && str(entry,"accessLabel").equals(properties.remove(iri)));
      if(iri.equals(point))require(iri.equals(str(geometry,"sourceField"))
          && str(entry,"accessLabel").equals(str(geometry,"accessLabel")));
    }
    require(properties.isEmpty());
    for(var leaf:plan.fields.values())if(CsvLocalKey.technical(leaf))ordered.add(str(leaf,"dataAccessLabel"));
    var labels=arr();
    for(String label:ordered)labels.addObject().put("labelId",label);
    require(handoffLabels==null || handoffLabels.equals(labels));
    handoffLabels=labels;
  }

  private static Map<String,String> relationLabels(MappingPlan plan){
    boolean eligible=plan.bundle.has("openLinksV1");
    boolean included=false;
    var groups=new HashMap<String,JsonNode>();
    for(var group:plan.bundle.required("groups")){
      groups.put(str(group,"id"),group);
      if(!"INCLUDE".equals(str(group,"action")))continue;
      included=true;
      var key=group.path("key");
      eligible &= plan.numbered || !key.isEmpty();
      for(var component:key)eligible &= plan.fields.containsKey(component.textValue());
    }
    // MappingPlan already checks dependencies for every open field, including derived inputs.
    var columns=new HashMap<String,Boolean>();
    boolean publicRecord=false;
    for(var leaf:plan.fields.values()){
      String owner=str(leaf.required("target"),"node");
      boolean open=publicField(leaf);
      if("record".equals(owner) && open)publicRecord=true;
      columns.merge(owner,open,Boolean::logicalAnd);
    }
    var result=new HashMap<String,String>();
    for(var node:plan.bundle.required("nodes"))for(var edge:node.required("path"))
      result.put(str(edge,"propertyIri"),"RESTRICTED");
    // The columns that tell the rows apart may stay reserved, and are never shown: a public description of the row is enough.
    if(!eligible || !included || !publicRecord)return result;
    // The owner and the UDP reader use the same rule: a linked column constrains EVERY hop
    // back to the row, together with the parent columns, the keys of those hops and the key of another row.
    var decisions=new HashMap<String,Boolean>();
    for(String id:columns.keySet()){
      if(!plan.nodes.containsKey(id))continue;
      var relations=new HashSet<String>();
      var seen=new HashSet<String>();
      boolean open=true;
      for(String at=id;!"record".equals(at);){
        var node=plan.nodes.get(at);
        require(node!=null && seen.add(at));
        open&=columns.getOrDefault(at,true);
        for(var edge:node.required("path")){
          relations.add(str(edge,"propertyIri"));
          for(var key:edge.required("key"))open&=publicField(plan.fields.get(key.textValue()));
          if(edge.has("recordGroup"))for(var key:groups.get(str(edge,"recordGroup")).required("key"))
            open&=publicField(plan.fields.get(key.textValue()));
        }
        at=str(node,"parent");
      }
      for(String iri:relations)decisions.merge(iri,open,Boolean::logicalAnd);
    }
    decisions.forEach((iri,open)->{if(open)result.put(iri,"OPEN");});
    return result;
  }

  private static boolean publicField(JsonNode leaf){
    return leaf!=null && !CsvLocalKey.technical(leaf) && "OPEN".equals(str(leaf,"dataAccessLabel"));
  }

  JsonNode labels(){return handoffLabels.deepCopy();}

  void handoff(MappingPlan plan,JsonNode labels){
    if(csvV1)require(labels.equals(handoffLabels));
    else legacyLabels(plan,labels,"labelId");
  }

  private static void legacyLabels(MappingPlan plan,JsonNode entries,String key){
    var labels=new HashSet<String>();
    for(var entry:entries){
      String label=str(entry,key);
      require(LEGACY.contains(label));
      labels.add(label);
    }
    for(var leaf:plan.fields.values())require(labels.contains(str(leaf,"dataAccessLabel")));
  }
}
