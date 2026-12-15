package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Invariants specific to an explicitly chosen technical component in a managed CSV. */
final class CsvLocalKey {
  private CsvLocalKey(){}
  static final class Refusal extends IllegalArgumentException {
    Refusal(String code){super(code);}
  }
  private static void valid(boolean ok){if(!ok)throw new Refusal("CSV_LOCAL_KEY_INVALID");}
  private static void usage(boolean ok){if(!ok)throw new Refusal("CSV_LOCAL_KEY_USAGE");}
  private static void pins(boolean ok){if(!ok)throw new Refusal("ROW_EXECUTION_PINS");}
  private static void material(boolean ok){if(!ok)throw new Refusal("CSV_LOCAL_KEY_MATERIALIZED");}
  static void matches(boolean ok){if(!ok)throw new Refusal("CSV_LOCAL_KEY_MISMATCH");}

  static boolean technical(JsonNode leaf){return "LOCAL_KEY".equals(leaf.at("/target/role").textValue());}
  static boolean present(JsonNode leaves){return leaves.valueStream().anyMatch(CsvLocalKey::technical);}

  static void schema(JsonNode document,boolean row){
    String name=row?"ouf.row-model.v2":"ouf.mapping-bundle.v1";
    try{CONTRACTS.validate("/ondata2/"+name+".csv-key-128.schema.json",document);}
    catch(FrozenContractValidator.ContractViolation invalid){
      if(!"ING_CONTRACT_INVALID".equals(invalid.getMessage()))throw invalid;
      throw new Refusal("CSV_LOCAL_KEY_INVALID");
    }
  }

  static void verifyBinding(JsonNode model){
    pins(h(model.required("plan")).equals(model.at("/result/binding/planHash").textValue())
        && h(without(model,"result")).equals(model.at("/result/binding/basisHash").textValue()));
  }

  static void validatePlan(JsonNode model){
    var plan=model.path("plan");
    var source=model.path("source");
    valid("CSV".equals(source.path("mode").textValue()) && "table:0".equals(source.at("/unitProfileRef/unitRef").textValue()));
    pins("http://www.w3.org/ns/dcat#Dataset".equals(plan.at("/roots/dataset").textValue()));
    var columns=source.at("/projection/columns");
    var header=source.at("/projection/header");
    valid(header.isArray() && header.size()==columns.size() && header.size()==plan.path("leaves").size());
    int files=0;
    for(var evidence:model.path("evidence"))if("file".equals(evidence.path("id").textValue())){
      valid("OBSERVED".equals(evidence.path("kind").textValue()) && "table:0".equals(evidence.path("ref").textValue())
          && source.at("/observed/fileHash").equals(evidence.path("detail")));
      files++;
    }
    valid(files==1);
    var technical=new HashSet<String>();
    var components=new HashSet<String>();
    var seen=new HashSet<String>();
    boolean property=false;
    for(var leaf:plan.path("leaves")){
      String field=leaf.path("field").asText();
      valid(leaf.path("field").equals(header.path(seen.size())) && seen.add(field) && columns.has(field));
      var target=leaf.path("target");
      boolean record="record".equals(target.path("node").textValue());
      boolean included="INCLUDE".equals(leaf.path("action").textValue());
      if(technical(leaf)){
        valid(included && record && "string".equals(columns.path(field).path("type").textValue())
            && leaf.path("reason").isTextual() && !CellWhitespace.trim(leaf.path("reason").asText()).isEmpty());
        technical.add(field);
        components.add(field);
      }else if(included){
        if("IDENTITY".equals(target.path("role").textValue())){
          usage(record);
          components.add(field);
        }
        property|=record && target.hasNonNull("propertyIri");
      }
    }

    var used=new HashSet<String>();
    var technicalGroups=new HashSet<String>();
    int residuals=0;
    for(var group:plan.path("groups")){
      if(group.path("when").isEmpty())usage(++residuals<=1);
      for(var condition:group.path("when"))usage(!technical.contains(condition.path("field").asText()));
      if(!"INCLUDE".equals(group.path("action").textValue()))continue;
      var key=group.path("key");
      usage("LOT".equals(group.path("scope").textValue()) && key.isArray() && key.size()>=1 && key.size()<=3);
      var distinct=new HashSet<String>();
      for(var component:key){
        String field=component.asText();
        usage(components.contains(field) && distinct.add(field));
        used.add(field);
        if(technical.contains(field))technicalGroups.add(group.path("id").asText());
      }
    }
    usage(!used.isEmpty() && used.equals(components));
    for(var leaf:plan.path("leaves")){
      for(var dep:leaf.path("dependsOn"))usage(!technical.contains(dep.asText()));
      for(var input:leaf.at("/constructor/inputs"))usage(!technical.contains(input.path("fieldName").asText()));
      usage(!technical.contains(leaf.at("/nativeList/listField").textValue())
          && !technical.contains(leaf.at("/codelist/descriptionField").textValue()));
    }
    for(var node:plan.path("nodes"))for(var step:node.path("path")){
      for(var field:step.path("key"))usage(!technical.contains(field.asText()));
      usage(!technicalGroups.contains(step.path("recordGroup").textValue()));
    }
    if(!property)throw new Refusal("CSV_RECORD_PROPERTY_REQUIRED");
  }

  static String digest(JsonNode scope,JsonNode group,JsonNode tuple){
    return h(arr().add(str(scope,"tenant")).add(str(scope,"sourceId")).add(str(group,"classIri")).add(tuple));
  }

  static void publication(JsonNode b,MappingPlan plan){
    var udp=b.at("/extractionProfile/runtime/udp");
    var resolution=obj().put("strategyId","SOURCE").put("strategyVersion","1")
        .put("policyRef",str(plan.bundle,"authorityPolicyRef")).put("canonicalType",str(plan.bundle.path("roots"),"record"));
    if(!resolution.equals(udp.path("resolution")))throw new Refusal("CSV_LOCAL_KEY_RESOLUTION");
    var projection=b.at("/extractionProfile/projection");
    pins(projection.size()==1 && JSON.valueToTree(plan.fields.keySet()).equals(
        projection.path(str(plan.bundle.required("scope"),"typeCode"))));
    pins(arr().add("$managedRowOrdinal").equals(b.at("/sourceObjectIdentityPolicy/sourceFields"))
        && plan.source.required("unitProfileRef").equals(b.at("/extractionProfile/selection/unitProfileRef")));
    var mappings=arr();
    var properties=new HashSet<String>();
    for(var leaf:plan.fields.values())if(!technical(leaf)){
      String iri=str(leaf.required("target"),"propertyIri");
      material(properties.add(iri));
      mappings.addObject().put("sourceField",str(leaf,"field")).put("targetPropertyIri",iri)
          .put("transform",str(leaf,"reader"));
    }
    material(mappings.equals(b.at("/semanticMapping/propertyMappings"))
        && b.at("/semanticMapping/compositions").isEmpty()
        && arr().equals(udp.at("/materialization/bitemporalProperties")));
    for(var rule:b.path("dataAccessPolicies"))if("PROPERTY".equals(rule.path("scope").textValue()))
      material(properties.contains(rule.path("target").textValue()));
    for(var entry:udp.at("/materialization/properties"))
      material(properties.contains(entry.path("propertyIri").textValue())
          && entry.path("propertyIri").equals(entry.path("sourceField")));
  }

  // CHECK pins the approved asset. Recheck all staged ordinals (including acknowledged
  // rows) before trusting a cursor, emitting an outcome or resuming delivery.
  static void verifyJournal(JsonNode state,JsonNode binding,JsonNode asset){
    var lot=state.required("lot");
    var bundle=state.required("bundle");
    var pages=state.required("pages");
    var rows=state.required("rows");
    var messages=state.required("handoffs");
    var labels=binding.required("localKeyLabels");
    var hashes=asset.required("rowHashes");
    matches(present(bundle.path("include")) && lot.required("scope").equals(bundle.path("scope"))
        && lot.required("revision").equals(bundle.at("/model/revision"))
        && lot.required("bundleHash").equals(bundle.path("bundleHash"))
        && h(without(bundle,"bundleHash")).equals(str(lot,"bundleHash"))
        && rows.size()<=hashes.size() && !state.has("checkpoint"));
    int prefix=state.required("prefix").asInt(-1);
    matches(prefix>=0 && prefix<=rows.size());
    var groups=new HashMap<String,JsonNode>();
    for(var group:bundle.required("groups"))groups.put(str(group,"id"),group);
    int ordinal=0,index=0;
    for(int page=0;page<pages.size();page++){
      var saved=pages.required(page);
      var position=saved.required("position");
      int start=ordinal,end=saved.required("end").asInt();
      boolean prepared=saved.path("prepared").asBoolean();
      matches(start<=end && end<=rows.size() && start==position.path("firstOrdinal").asInt(-1)
          && !position.has("snapshot") && labels.equals(position.path("labels"))
          && binding.required("fileProof").equals(position.path("fileProof"))
          && position.required("fileProof").equals(state.path("fileProof"))
          && position.required("unitProfileRef").equals(asset.path("unitProfileRef")));
      if(page+1<pages.size())matches(prepared && !saved.path("closed").asBoolean());
      if(!saved.path("closed").asBoolean())matches(Integer.toString(end).equals(saved.path("next").textValue()));
      for(;ordinal<end;ordinal++){
        var row=rows.required(ordinal);
        matches(row.path("ordinal").asInt(-1)==ordinal && row.path("page").asInt(-1)==page
            && row.path("offset").asInt(-1)==ordinal-start);
        if(row.has("block"))matches(saved.path("blocked").asBoolean() && ordinal==rows.size()-1 && ordinal>=prefix);
        if(!row.has("original")){
          matches("INCOMPATIBLE_DRIFT".equals(row.path("block").textValue()) && row.path("items").isEmpty());
          continue;
        }
        var original=row.required("original");
        var group=groups.get(str(row,"group"));
        matches(group!=null && group.path("id").equals(asset.path("rowGroups").path(ordinal))
            && row.path("rawHash").equals(hashes.path(ordinal)) && h(original).equals(str(row,"rawHash"))
            && row.has("excluded")=="EXCLUDE".equals(group.path("action").textValue()));
        if(!row.has("excluded") && !row.has("block")){
          var tuple=LotCells.csvGroupKey(original,group.required("key"));
          matches(tuple.size()==group.path("key").size() && digest(lot.required("scope"),group,tuple).equals(str(row,"keyHash")));
          matches(!row.path("contributions").isEmpty());
          for(var leaf:bundle.required("include"))if(technical(leaf)){
            String field=str(leaf,"field");
            var value=original.required(field);
            var cell=row.required("cells").valueStream().filter(c->field.equals(c.path("field").textValue()))
                .findFirst().orElseThrow(LotJson::invalid);
            matches(value.equals(cell.path("original")));
            String comparison=value.isNull()?"":CellWhitespace.trim(value.asText());
            if(comparison.isEmpty())matches(!cell.has("comparison") && !cell.has("value"));
            else matches(comparison.equals(cell.path("comparison").textValue()) && value.equals(cell.path("value")));
            for(var part:row.path("contributions"))matches(!part.path("values").has(field));
          }
        }
        if(prepared)matches(row.path("items").size()==row.path("contributions").size());
        if(ordinal<prefix)matches(prepared);
        for(var item:row.required("items")){
          matches(item.asInt(-1)==index);
          var message=messages.required(index);
          matches(message.at("/payload/lotOccurrence/ordinal").asInt(-1)==ordinal);
          if(ordinal<prefix)matches(state.at("/jobs/item-"+index).has("receipt"));
          verifyMessage(bundle,original,asset,message,lot,labels);
          index++;
        }
      }
    }
    matches(ordinal==rows.size() && index==messages.size());
    if(state.has("outcome")){
      var manifest=new TreeMap<String,JsonNode>();
      for(var message:messages){
        var item=message.required("item");
        matches(manifest.put(str(item,"handoffId"),item)==null);
      }
      matches(h(JSON.valueToTree(manifest.values())).equals(state.at("/outcome/handoffsHash").textValue())
          && state.at("/outcome/handoffCount").asInt(-1)==index);
    }
    if(state.has("closed"))matches(pages.path(pages.size()-1).path("closed").asBoolean()
        && (rows.size()==hashes.size() || pages.path(pages.size()-1).path("blocked").asBoolean()));
    if(state.at("/jobs/read").isObject() && !state.at("/jobs/read").has("receipt") && !pages.isEmpty())
      matches(Integer.toString(ordinal).equals(state.path("cursor").textValue()));
  }

  static void verifyMessage(JsonNode bundle,JsonNode raw,JsonNode asset,JsonNode message,JsonNode lot,JsonNode labels){
    var payload=message.required("payload");
    var item=message.required("item");
    var occurrence=payload.required("lotOccurrence");
    int i=occurrence.path("ordinal").asInt(-1);
    matches(lot.equals(message.path("lot")) && h(raw).equals(asset.path("rowHashes").path(i).textValue())
        && occurrence.required("group").equals(asset.path("rowGroups").path(i)));
    String k=LotHandoff.key(lot,asset.required("unitProfileRef"),occurrence);
    matches(k.equals(payload.at("/sourceIdentity/sourceObjectId").textValue()) && k.equals(item.path("sourceObjectId").textValue()));
    var properties=new HashSet<String>();
    for(var leaf:bundle.required("include"))if(!technical(leaf)
        && occurrence.required("node").equals(leaf.at("/target/node")))properties.add(str(leaf.required("target"),"propertyIri"));
    var curated=payload.required("canonicalPayload");
    material(curated.isObject() && curated.properties().stream().allMatch(e->properties.contains(e.getKey())));
    if(!labels.equals(payload.path("dataAccessLabels")) || !h(payload).equals(item.path("payloadHash").textValue())
        || !h(curated).equals(payload.path("contentHash").textValue()))throw new Refusal("UDP_LOT_INVALID");
  }
}
