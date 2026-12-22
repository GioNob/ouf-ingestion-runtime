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
  static void validate(FrozenContractValidator contracts,String base,Object payload){
    JsonNode wire=JSON.valueToTree(payload);
    if(!wire.has("codeResolutions")){contracts.validate(base,payload);return;}
    contracts.validate(base,without(wire,"codeResolutions"));
    var proofs=wire.required("codeResolutions");
    var values=wire.required("canonicalPayload");
    require(proofs.isObject() && !proofs.isEmpty() && "UPSERT".equals(str(wire,"operation")));
    proofs.fields().forEachRemaining(e->{
      var proof=e.getValue();
      contracts.validate(CodelistResolver.BASE+"codelist.value.v1.schema.json",proof);
      require(e.getKey().equals(str(proof,"propertyIri")) && (proof.has("iri")
          ?proof.get("iri").equals(values.get(e.getKey())):!values.has(e.getKey())));
    });
    String hash=h(content(values,proofs));
    require(hash.equals(str(wire,"contentHash")) && hash.equals(wire.at("/changeRepresentation/canonicalContentHash").textValue()));
  }
}
