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
      // Keep every source mapping in plan order. UDP rules are keyed by IRI.
      properties.add(iri);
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

  // Replay the deterministic part of acquisition and preparation. Only the original
  // row, the page position and the durable receipts are inputs from the journal.
  static void verifyJournal(JsonNode state,JsonNode binding,JsonNode grant,JsonNode candidate){
    verifyJournal(state,binding,grant,candidate,null);
  }
  static void verifyJournal(JsonNode state,JsonNode binding,JsonNode grant,JsonNode candidate,CodelistIndexCache cache){
    var lot=state.required("lot");
    var bundle=state.required("bundle");
    var plan=new MappingPlan(bundle,MappingAuthority.candidateArchive(candidate,grant),null,true,cache,
        binding.path("openLinksV1").booleanValue());
    MappingInstallation.checkNative(candidate.required("publication"),plan);
    var changes=MappingInput.listChanges(grant);
    var asset=candidate.required("asset");
    var hashes=asset.required("rowHashes");
    var pages=state.required("pages");
    var rows=state.required("rows");
    var messages=state.required("handoffs");
    var jobs=state.required("jobs");
    var labels=plan.access.labels();
    matches(plan.localKey && labels.equals(binding.required("localKeyLabels"))
        && lot.required("scope").equals(bundle.path("scope"))
        && lot.required("revision").equals(bundle.at("/model/revision"))
        && lot.required("bundleHash").equals(bundle.path("bundleHash"))
        && rows.isArray() && pages.isArray() && messages.isArray()
        && rows.size()<=hashes.size() && !state.has("checkpoint"));
    int ordinal=0,index=0,prefix=0,cursorRow=0,cursorPart=0;
    String cursor=null;
    boolean closed=false;
    var manifest=new TreeMap<String,JsonNode>();
    var pending=jobs.path("recheck").path("after");
    for(int page=0;page<pages.size();page++){
      var saved=pages.required(page);
      var position=saved.required("position");
      int start=ordinal,end=Math.toIntExact(LotFeed.position(saved.required("end")));
      boolean prepared=saved.path("prepared").booleanValue();
      boolean blocked=saved.path("blocked").booleanValue();
      cursorRow=start;
      cursorPart=0;
      matches(start<=end && end<=rows.size() && start==LotFeed.position(position.required("firstOrdinal"))
          && !position.has("snapshot") && labels.equals(position.path("labels"))
          && binding.required("fileProof").equals(position.path("fileProof"))
          && position.required("fileProof").equals(state.path("fileProof"))
          && position.required("unitProfileRef").equals(asset.path("unitProfileRef")));
      closed=blocked || end==hashes.size();
      matches(saved.required("closed").isBoolean() && saved.path("closed").booleanValue()==closed
          && (page+1==pages.size() || prepared && !closed)
          && (closed || Integer.toString(end).equals(saved.path("next").textValue())));
      if(prepared && !closed)cursor=Integer.toString(end);
      for(;ordinal<end;ordinal++){
        var row=rows.required(ordinal);
        var expected=row.has("original")?new LotCells(plan,changes).read(canonical(row.required("original")))
            :LotCells.blocked("INCOMPATIBLE_DRIFT");
        LotRuntime.stageRow(lot,expected,page,start,ordinal-start);
        matches(expected.has("block")==(blocked && ordinal==end-1));
        if(expected.has("original"))matches(expected.required("rawHash").equals(hashes.required(ordinal))
            && expected.required("group").equals(asset.path("rowGroups").required(ordinal)));
        boolean delivered=prepared && !expected.has("block");
        for(var part:expected.path("contributions")){
          if(index==messages.size()){
            matches(!prepared);
            break;
          }
          String name="item-"+index;
          var job=jobs.required(name);
          expected.set("position",position);
          var metadata=LotSource.metadata(lot,expected,part,(type,id,bytes,key)->job.required("rawReceipt"));
          expected.remove("position");
          var entry=LotHandoff.reconstruct(plan,lot,expected,part,metadata);
          if(!entry.message().equals(messages.required(index))){
            // Preserve the contractual diagnostic, including for a substituted technical value.
            verifyMessage(bundle,expected.required("original"),asset,messages.required(index),lot,labels);
            throw new Refusal("CSV_LOCAL_KEY_MISMATCH");
          }
          matches(entry.idempotencyKey().equals(str(job,"key"))
              && job.required("fileHash").equals(asset.required("fileHash")));
          var item=entry.message().required("item");
          matches(manifest.put(str(item,"handoffId"),item)==null);
          expected.withArray("items").add(index++);
          cursorRow=ordinal;
          cursorPart=expected.path("items").size();
          if(job.has("receipt"))str(job,"receipt");
          // An acknowledged write advances the prefix only after the authority recheck.
          delivered &= job.has("receipt") && !name.equals(pending.textValue());
        }
        matches(expected.equals(row));
        if(delivered && prefix==ordinal)prefix++;
      }
    }
    matches(ordinal==rows.size() && index==messages.size()
        && index==jobs.properties().stream().filter(e->e.getKey().startsWith("item-")).count()
        && prefix==LotFeed.position(state.required("prefix"))
        && (cursor==null?!state.has("cursor"):cursor.equals(state.path("cursor").textValue())));
    if(pages.isEmpty())matches(!jobs.has("prepare") && !state.has("closed"));
    else{
      var prepare=jobs.required("prepare");
      boolean prepared=pages.required(pages.size()-1).path("prepared").booleanValue();
      var read=jobs.required("read");
      matches((prepared && !closed?!read.has("receipt"):"STAGED".equals(read.path("receipt").textValue()))
          && cursorRow==LotFeed.position(prepare.required("row"))
          && cursorPart==LotFeed.position(prepare.required("contribution"))
          && (prepared?"PREPARED".equals(prepare.path("receipt").textValue()):!prepare.has("receipt"))
          && (prepared && closed)==state.path("closed").booleanValue());
    }
    if(state.has("outcome"))matches(closed && state.path("closed").booleanValue()
        && h(JSON.valueToTree(manifest.values())).equals(state.at("/outcome/handoffsHash").textValue())
        && LotFeed.position(state.at("/outcome/handoffCount"))==index);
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
    var content=payload.has("codeResolutions") && CodelistV2Exchange.present(bundle.path("include"))
        ?CodelistValue.content(curated,payload.get("codeResolutions")):curated;
    if(!labels.equals(payload.path("dataAccessLabels")) || !h(payload).equals(item.path("payloadHash").textValue())
        || !h(content).equals(payload.path("contentHash").textValue()))throw new Refusal("UDP_LOT_INVALID");
  }
}
