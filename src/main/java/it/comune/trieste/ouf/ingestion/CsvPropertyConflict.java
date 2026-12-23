package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** A published property has one UDP rule and one access policy across all CSV nodes. */
final class CsvPropertyConflict extends IllegalArgumentException {
  final String reason;
  private CsvPropertyConflict(String code,String reason){
    super(code);
    this.reason=reason;
  }
  private static CsvPropertyConflict datatype(){
    return new CsvPropertyConflict("CSV_PROPERTY_DATATYPE_CONFLICT","Tipi di dato incompatibili per la proprietà condivisa.");
  }
  private static CsvPropertyConflict rule(){
    return new CsvPropertyConflict("CSV_PROPERTY_MATERIALIZATION_CONFLICT","La proprietà condivisa richiede una sola regola di materializzazione coerente.");
  }
  private static CsvPropertyConflict access(){
    return new CsvPropertyConflict("CSV_PROPERTY_ACCESS_CONFLICT","La proprietà condivisa richiede la stessa etichetta di accesso su tutti i nodi.");
  }

  static void checkLeaves(JsonNode first,JsonNode next,Map<String,JsonNode> columns){
    var a=columns.get(str(first,"field"));
    var b=columns.get(str(next,"field"));
    if(!a.path("type").equals(b.path("type")) || !a.path("format").equals(b.path("format")))throw datatype();
    if(!first.path("dataAccessLabel").equals(next.path("dataAccessLabel")))throw access();
    for(String key:List.of("reader","transformations"))
      if(!first.path(key).equals(next.path(key)))throw rule();
    if(!vocabulary(first).equals(vocabulary(next)))throw rule();
    // Field bindings and evidence are local to the node, not part of the output rule.
    if(!constructor(first).equals(constructor(next))
        || !first.at("/nativeList/kind").equals(next.at("/nativeList/kind"))
        || !first.at("/nativeList/scope").equals(next.at("/nativeList/scope")))throw rule();
  }

  // From v2 every column has its own rule, and the map takes its name from the rule. Fields, routes and dates
  // say how a column is read. The columns of one property share the terms they can give.
  private static JsonNode vocabulary(JsonNode leaf){
    if(!CodelistV2Exchange.published(leaf.path("codelist")))return leaf.path("valueMapRef");
    ObjectNode shared=leaf.at("/codelist/rule").deepCopy();
    shared.remove(List.of("ruleId","ruleVersion","field","dependsOn","valueMapRef","routes","combination","validity"));
    ((ObjectNode)shared.required("target")).remove("node");
    return shared.put("contract",str(leaf.get("codelist"),"contract"));
  }

  private static JsonNode constructor(JsonNode leaf){
    JsonNode definition=leaf.path("constructor").deepCopy();
    for(var input:definition.path("inputs"))((ObjectNode)input).remove("fieldName");
    return definition;
  }

  static void checkPublication(JsonNode publication,MappingPlan plan){
    var shared=plan.sharedLabels;
    var transforms=new HashMap<String,JsonNode>();
    var pending=new HashSet<String>();
    for(var leaf:plan.fields.values())
      if(shared.containsKey(leaf.at("/target/propertyIri").asText()))pending.add(str(leaf,"field"));
    for(var mapping:publication.at("/semanticMapping/propertyMappings")){
      String iri=mapping.path("targetPropertyIri").asText();
      if(!shared.containsKey(iri))continue;
      String field=mapping.path("sourceField").asText();
      if(!pending.remove(field))throw rule();
      var leaf=plan.fields.get(field);
      var transform=without(mapping,"sourceField");
      // checkNative compares the map of each column with its own rule.
      if(CodelistV2Exchange.published(leaf.path("codelist")))transform.remove("valueMapRef");
      var previous=transforms.putIfAbsent(iri,transform);
      if(previous!=null && !previous.equals(transform))throw rule();
      if(!iri.equals(leaf.at("/target/propertyIri").textValue())
          || !leaf.path("reader").equals(mapping.path("transform")))throw rule();
    }
    if(!pending.isEmpty())throw rule();
    var policies=new HashSet<String>();
    for(var policy:publication.path("dataAccessPolicies")){
      String iri=policy.path("target").asText();
      if(shared.containsKey(iri) && "PROPERTY".equals(policy.path("scope").textValue())
          && (!policies.add(iri) || !shared.get(iri).equals(policy.path("label").textValue())))throw access();
    }
    if(!policies.equals(shared.keySet()))throw access();
    var rules=new HashMap<String,JsonNode>();
    for(var entry:publication.at("/extractionProfile/runtime/udp/materialization/properties")){
      String iri=entry.path("propertyIri").asText();
      if(!shared.containsKey(iri))continue;
      if(!shared.get(iri).equals(entry.path("accessLabel").textValue()))throw access();
      if(!entry.path("datatype").isTextual() || entry.path("datatype").asText().isBlank())throw datatype();
      var previous=rules.putIfAbsent(iri,entry);
      if(previous!=null && !previous.path("datatype").equals(entry.path("datatype")))throw datatype();
      if(previous!=null || !iri.equals(entry.path("sourceField").textValue()))throw rule();
    }
    if(!rules.keySet().equals(shared.keySet()))throw rule();
  }
}
