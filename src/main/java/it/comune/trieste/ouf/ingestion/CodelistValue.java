package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

final class CodelistValue {
  private CodelistValue(){}
  static ObjectNode content(JsonNode canonical,JsonNode proofs){
    var body=obj();
    body.set("canonicalPayload",canonical);
    body.set("codeResolutions",proofs);
    return body;
  }
  static byte[] curated(Map<String,Object> values,Map<String,Object> proofs,byte[] delivery){
    if(proofs!=null && proofs.values().stream().anyMatch(p->p instanceof JsonNode n
        && modern(n)))
      return canonical(JSON.valueToTree(values));
    return delivery;
  }
  private static boolean modern(JsonNode n){
    return "ouf.codelist.value.v2".equals(n.path("contract").textValue()) || CodelistV3.VALUE.equals(n.path("contract").textValue());
  }
  static void validate(FrozenContractValidator contracts,String base,Object payload){
    JsonNode wire=CONTRACTS.tree(payload);
    if(!wire.has("codeResolutions")){contracts.validate(base,payload);return;}
    // Only the first level is new. Nothing below it is modified.
    var legacy=shallow(wire);
    legacy.remove("codeResolutions");
    contracts.validate(base,legacy);
    var proofs=wire.required("codeResolutions");
    var values=wire.required("canonicalPayload");
    require(proofs.isObject() && !proofs.isEmpty() && "UPSERT".equals(str(wire,"operation")));
    var first=proofs.elements().next();
    boolean v2=modern(first);
    proofs.fields().forEachRemaining(e->{
      var proof=e.getValue();
      if(v2)CodelistV2.schema("value",proof,CodelistV2.third(first));
      else contracts.validate(CodelistResolver.BASE+"codelist.value.v1.schema.json",proof);
      require(e.getKey().equals(str(v2?proof.get("target"):proof,"propertyIri")) && (proof.has("iri")
          ?proof.get("iri").equals(values.get(e.getKey())):!values.has(e.getKey())));
    });
    String hash=h(content(values,proofs));
    require(hash.equals(str(wire,"contentHash")) && hash.equals(wire.at("/changeRepresentation/canonicalContentHash").textValue()));
  }
}
