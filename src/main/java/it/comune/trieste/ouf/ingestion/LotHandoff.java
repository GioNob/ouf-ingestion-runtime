package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Technical values supplied by the approved channel, independently for each autonomous contribution. */
final class LotHandoff {
  record Native(String idempotencyKey,String handoffId,UUID lineageId,String ingestionId,
                String sourceObjectId,String rawObjectRef,String rawHash,String acquiredAt,
                String operation,JsonNode contractRefs,JsonNode changeRepresentation,
                JsonNode apiObservation,JsonNode labels,JsonNode identityMetadata,String occurrenceRef,JsonNode rawReceipt) {}
  record Entry(String idempotencyKey,ObjectNode message,String occurrenceRef){}
  private LotHandoff(){}

  static ObjectNode occurrence(JsonNode row,JsonNode contribution){
    var p=contribution.required("projection");
    var o=obj().put("ordinal",row.required("ordinal").intValue()).put("group",str(row,"group"));
    o.set("indices",contribution.required("index"));
    return o.put("node",str(p,"node")).put("step",p.required("step").intValue());
  }
  static String key(JsonNode lot,JsonNode unit,JsonNode occurrence){
    var ref=h(arr().add(lot).add(unit).add(occurrence.required("group")).add(occurrence.required("ordinal")));
    return h(arr().add(ref).add(occurrence.required("node")).add(occurrence.required("step")).add(occurrence.required("indices")));
  }

  static Entry build(MappingPlan plan,JsonNode lot,ObjectNode row,JsonNode contribution,Native n){
    var entry=reconstruct(plan,lot,row,contribution,n);
    CodelistValue.validate(CONTRACTS,"/contracts/rc3/handoff-payload-v1.json",entry.message.required("payload"));
    // The v2 proofs were validated above. Validate the unchanged lot envelope independently.
    if(plan.v2){
      // Only the two objects on the path are new. Nothing below them is modified.
      var envelope=shallow(entry.message);
      var payload=shallow(entry.message.required("payload"));
      payload.remove("codeResolutions");
      envelope.set("payload",payload);
      CONTRACTS.validateDefinition(CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json","lotHandoff",envelope);
    }else CONTRACTS.validateDefinition(plan.controlled?CodelistResolver.BASE+"lot-outcome.v1.codelist-v1.schema.json":
        "/ondata2/ouf.lot-outcome.v1.schema.json","lotHandoff",entry.message);
    return entry;
  }

  // Only for comparison against an already prepared entry. New entries always go through build.
  static Entry reconstruct(MappingPlan plan,JsonNode lot,ObjectNode row,JsonNode contribution,Native n){
    require(n.rawHash.equals(str(row,"rawHash")) && !n.rawObjectRef.isBlank() && !n.idempotencyKey.isBlank()
        && !n.handoffId.isBlank() && !n.sourceObjectId.isBlank() && n.labels.isArray() && !n.labels.isEmpty());
    var scope=lot.required("scope");
    var projection=contribution.required("projection");
    var type=str(projection,"typeCode");
    var refs=n.contractRefs;
    require(str(refs,"bundleRef").equals(str(scope,"bundleRef"))
        && str(refs,"sourceSchemaRef").equals(plan.bundle.at("/source/sourceSchemaRef").asText())
        && str(refs,"authorityPolicyRef").equals(str(plan.bundle,"authorityPolicyRef")));
    plan.access.handoff(plan,n.labels);
    var change=(ObjectNode)n.changeRepresentation.deepCopy();
    String mode=str(change,"mode");
    require(mode.equals(str(plan.bundle,"changeRepresentationProfile")));
    require("FULL_SNAPSHOT".equals(mode));
    var payload=obj().put("handoffId",n.handoffId).put("lineageId",n.lineageId.toString())
        .put("ingestionRunId",str(lot,"ingestionRunId")).put("ingestionId",n.ingestionId)
        .put("operation",n.operation).put("rawObjectRef",n.rawObjectRef).put("acquiredAt",n.acquiredAt)
        .put("publicationRef",str(scope,"bundleRef"));
    payload.set("lotOccurrence",occurrence(row,contribution));
    var identity=payload.putObject("sourceIdentity");
    identity.setAll((ObjectNode)n.identityMetadata);
    identity.put("sourceId",str(scope,"sourceId")).put("typeCode",type).put("sourceObjectId",n.sourceObjectId);
    payload.set("contractRefs",refs);
    payload.set("dataAccessLabels",n.labels);
    payload.set("changeRepresentation",change);
    if(n.apiObservation!=null)payload.set("apiObservation",n.apiObservation);
    var values=obj();
    var proofs=obj();
    var node=str(projection,"node");
    for(var cell:row.path("cells")){
      String field=str(cell,"field");
      var leaf=plan.fields.get(field);
      if(!node.equals(str(leaf.path("target"),"node")) || !cell.path("index").equals(contribution.path("index")))continue;
      if(plan.nodes.containsKey(node) && projection.path("step").intValue()!=plan.nodes.get(node).path("path").size())continue;
      ((ObjectNode)cell).put("lineageId",n.lineageId.toString());
      if(!"UPSERT".equals(n.operation) || CsvLocalKey.technical(leaf))continue;
      String property=str(leaf.path("target"),"propertyIri");
      if(cell.has("resolution")){
        require((plan.v2?plan.v2Resolvers.containsKey(field):plan.resolvers.containsKey(field)) && !proofs.has(property));
        if(plan.v2){
          var proof=cell.required("resolution");
          require(node.equals(proof.path("target").path("node").textValue()) && leaf.path("codelist").path("ruleHash").equals(proof.get("ruleHash")));
          // UDP recomputes the outcome from the lake record: no relation, same classes in the counts.
          if(CodelistV2.oversize(proof.required("originals"))){
            require(!cell.has("value"));
            continue;
          }
        }
        proofs.set(property,cell.required("resolution"));
      }
      if(cell.hasNonNull("value")){
        require(!values.has(property));
        if(leaf.has("nativeList"))values.put(property,CellWhitespace.trim(str(cell,"original")));
        else values.set(property,cell.get("value"));
      }
    }
    boolean upsert="UPSERT".equals(n.operation);
    var curated=upsert?values:obj().put("operation",n.operation).put("sourceObjectId",n.sourceObjectId);
    if(!upsert && identity.hasNonNull("sourceRevision"))curated.set("sourceRevision",identity.get("sourceRevision"));
    String contentHash;
    if(plan.controlled && upsert && !proofs.isEmpty()){
      payload.set("codeResolutions",proofs);
      contentHash=h(CodelistValue.content(values,proofs));
    }else if(plan.csv)contentHash=h(curated);
    else {
      try{contentHash=digest(JSON.writeValueAsBytes(parse(canonical(curated))));}
      catch(java.io.IOException malformed){throw invalid();}
    }
    if(upsert){
      payload.set("canonicalPayload",values);
      change.put("canonicalContentHash",contentHash);
    }
    payload.put("contentHash",contentHash);
    var envelope=obj().put("contract","ouf.lot-handoff.v1");
    envelope.set("lot",lot);
    envelope.set("payload",payload);
    envelope.putObject("item").put("handoffId",n.handoffId).put("lineageId",n.lineageId.toString())
        .put("typeCode",type).put("sourceObjectId",n.sourceObjectId).put("payloadHash",h(payload));
    return new Entry(n.idempotencyKey,envelope,n.occurrenceRef);
  }
}
