package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.util.*;

final class CodelistExchange {
  static final int PROBE_SECONDS=RetryPolicy.MAX_DELAY;
  private CodelistExchange(){}
  static JsonNode load(String name){
    try(var input=CodelistExchange.class.getResourceAsStream("/contracts/ouf.codelist-exchange.v1/"+name)){
      return JSON.readTree(input);
    }catch(IOException failure){throw new IllegalStateException("ING_CODELIST_SCHEMA");}
  }
  static final JsonNode SCHEMA=manyRows(load("exchange.schema.json"));
  static final Set<String> TERMINAL_STATES=Set.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET");
  // Keep the frozen positive proofs intact. Each alternative inherits its own operation, dependency and pin.
  private static final JsonNode TERMINAL_READ=terminal("readyREAD","ouf.codelist.probe-read-terminal.v1",TERMINAL_STATES);
  private static final JsonNode TERMINAL_MANDATE=terminal("readyMANDATE","ouf.codelist.probe-mandate-terminal.v1",
      Set.of("REVOKED","EXPIRED"));
  private static JsonNode terminal(String definition,String contract,Set<String> states){
    ObjectNode closed=SCHEMA.at("/$defs/"+definition).deepCopy();
    closed.withArray("required").add("contract");
    var properties=closed.withObject("/properties");
    properties.putObject("contract").put("const",contract);
    properties.putObject("healthy").put("const",false);
    properties.putObject("status").set("enum",JSON.valueToTree(states));
    properties.withObject("/fence").put("minimum",1);
    var definitions=shallow(SCHEMA.required("$defs"));
    definitions.set("terminal",closed);
    return obj().set("$defs",definitions);
  }
  static void validateTerminalRead(JsonNode reply){
    CONTRACTS.exchange(TERMINAL_READ,"terminal",reply);
  }
  static void validateTerminalMandate(JsonNode reply){
    CONTRACTS.exchange(TERMINAL_MANDATE,"terminal",reply);
  }
  /**
   * The frozen document describes files of 10000 rows. Larger ones differ only in the two lists of rows and in the
   * limit declared by Onboarding, up to the physical bound. The limit of the installation is checked by the caller.
   */
  private static JsonNode manyRows(JsonNode document){
    var defs=document.required("$defs");
    for(String list:List.of("rowHashes","rowGroups"))
      ((ObjectNode)defs.at("/asset/properties/"+list)).put("maxItems",LotBulkSettings.MAX_ROWS);
    var declared=(ObjectNode)defs.at("/nativeCsv/properties/extractionProfile/properties/runtime/properties/execution/properties/maxRows");
    int usual=declared.remove("const").intValue();
    declared.put("type","integer").put("minimum",usual).put("maximum",LotBulkSettings.MAX_ROWS);
    return document;
  }
  static final JsonNode ROUTES=routes();
  // Overlay on frozen v1. readySNAPSHOT has 247 fixed canonical bytes (including
  // a 16-digit fence), 4096 cursor scalars and up to 256 generation scalars.
  // Canonical maximum: 247 + 4096*6 + 2 + 254*6 = 26349. On the wire even
  // ASCII-only JSON writers can use 12 bytes/scalar for surrogate pairs.
  private static JsonNode routes(){
    var routes=load("routes.json").required("routes");
    ((ObjectNode)routes.required("PROBE_SNAPSHOT")).put("responseBytes",65536);
    return routes;
  }
  static void validate(String definition,JsonNode value){
    CONTRACTS.exchange(SCHEMA,definition,"check".equals(definition)?withoutLinks(value):value);
  }
  /** The exchange packages, whatever their profile, describe a candidate without the consent to public links. */
  static JsonNode withoutLinks(JsonNode candidate){
    if(!candidate.path("mapping").has("openLinksV1"))return candidate;
    // Check the extension as a pair. Size, identity and attestations use the original bytes.
    require("CSV".equals(candidate.at("/mapping/source/mode").textValue())
        && candidate.at("/mapping/openLinksV1").booleanValue()
        && candidate.at("/evidence/thsApproval/openLinksV1").booleanValue());
    ObjectNode base=candidate.deepCopy();
    base.withObject("/mapping").remove("openLinksV1");
    base.withObject("/evidence/thsApproval").remove("openLinksV1");
    return base;
  }
  static final class Refusal extends RuntimeException {
    final int status;
    final Duration after;
    Refusal(int status){this(status,"ING_CODELIST_REFUSED");}
    Refusal(int status,String code){this(status,code,null);}
    Refusal(int status,String code,Duration after){super(code);this.status=status;this.after=after;}
  }
  static void request(String name,JsonNode body,List<String> keys){
    var r=ROUTES.required(name);
    require(keys.equals("H(body)".equals(str(r,"idempotencyKey"))?List.of(h(body)):List.of()));
    require(canonical(body).length<=r.required("requestBytes").intValue());
    validate(str(r,"request"),body);
  }
  static String nextSnapshot(JsonNode page){
    var value=page.required("next");
    if(!value.isNull()){
      require(value.isTextual());
      String cursor=value.textValue();
      require(!cursor.isEmpty() && cursor.codePointCount(0,cursor.length())<=4096);
    }
    boolean more=!value.isNull();
    require(page.path("hasMore").isBoolean() && page.path("hasMore").booleanValue()==more
        && page.path("snapshotComplete").isBoolean() && page.path("snapshotComplete").booleanValue()!=more);
    return value.textValue();
  }
  static JsonNode response(String name,int status,JsonNode body){
    var r=ROUTES.required(name);
    require(status==r.required("success").intValue() && canonical(body).length<=r.required("responseBytes").intValue());
    if("PROBE_READ".equals(name) && body.has("contract"))validateTerminalRead(body);
    else if("PROBE_MANDATE".equals(name) && body.has("contract"))validateTerminalMandate(body);
    else validate(str(r,"response"),body);
    return body;
  }
  static void status(int code,List<String> after){
    if(code!=200)throw failure(code,after,"ING_CODELIST_REFUSED");
  }
  // Resolve contract-specific alternatives first. Diagnostic bodies cannot override this verdict.
  // A service 403 proves nothing about the mandate (D-155): policies and identities are reloaded while it works.
  // A withdrawal has its own answer or event, and closes from there.
  static RuntimeException failure(int code,List<String> after,String reason){
    if(code>=400 && code<500 && !RetryPolicy.waitForService(code))
      return new Refusal(code,reason,retryAfter(after));
    return new LotRuntime.Transient(retryAfter(after),null,code);
  }
  static Duration retryAfter(List<String> values){
    return RetryPolicy.retryAfter(values,java.time.Instant.now());
  }
  static String legacyKey(JsonNode mandate){
    return h(arr().add(str(mandate,"lotRef")).add(str(mandate,"generation")));
  }
  static JsonNode upgrade(JsonNode mandate){
    String id=str(mandate,"operationId");
    require(UUID.fromString(id).toString().equals(id));
    var current=mandate.<ObjectNode>deepCopy();
    current.put("operationId",operationId(mandate));
    validate("firstLot",current);
    context(current);
    return current;
  }
  private static String operationId(JsonNode mandate){
    var basis=without(mandate,"operationId");
    basis.remove(List.of("expiresAt","evidenceRef","lotRef","purpose","proposal","extensions",
        "unitProfileRef","schemaVersion","collection","fieldsSha256","basis","epoch"));
    return h(arr().add(basis).add(mandate.required("proposal")).add(mandate.required("epoch")));
  }
  static ObjectNode context(JsonNode mandate){
    var lot=without(mandate,"operationId");
    lot.remove(List.of("expiresAt","field","evidenceRef","lotRef","purpose","proposal","extensions"));
    require(("urn:ouf:lot:"+h(lot).substring(7)).equals(str(mandate,"lotRef")));
    lot.remove(List.of("unitProfileRef","schemaVersion","collection","fieldsSha256"));
    lot.set("field",mandate.required("field"));
    var proposal=mandate.required("proposal");
    require(proposal.required("field").equals(mandate.required("field"))
        && str(mandate,"operationId").equals(operationId(mandate)));
    lot.set("lotRef",mandate.required("lotRef"));
    require(("urn:ouf:evidence:"+h(lot).substring(7)).equals(str(mandate,"evidenceRef")));
    lot.set("evidenceRef",mandate.required("evidenceRef"));
    return lot;
  }

  static void same(JsonNode a,JsonNode b,String... keys){
    for(String k:keys)require(a.required(k).equals(b.required(k)));
  }
  static void target(JsonNode request,JsonNode published){
    var rule=published.required("rule");
    var target=request.required("target");
    same(request,rule,"field","propertyIri");
    same(target,rule,"ruleId","ruleVersion");
    require(str(target,"ruleHash").equals(h(rule)) && str(target,"ruleHash").equals(str(published,"ruleHash"))
        && str(target,"indexHash").equals(rule.at("/vocabulary/indexHash").textValue())
        && str(target,"approvalRef").equals(published.at("/approval/receiptRef").textValue()));
  }
  static void recheck(JsonNode request){
    validate("recheck",request);
    require(CodelistRecoveryWorker.key(request).equals(str(request,"idempotencyKey")));
  }
  static JsonNode completion(JsonNode request,JsonNode result){
    response("RECHECK",200,result);
    same(request,result,"operationId","idempotencyKey","tenant","sourceId","occurrenceId",
        "expectedOccurrenceVersion","expectedSourceRevision");
    var target=request.required("target");
    require(str(target,"bundleRef").equals(str(result,"targetBundleRef")));
    if(result.has("value")){
      var proof=result.required("value");
      same(target,proof,"ruleHash","ruleId","ruleVersion");
      same(request,proof,"field","propertyIri");
    }
    return result;
  }
}
