package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.util.*;

final class CodelistExchange {
  // D-174, ouf.codelist-exchange.v1: minimum between probes of a spent operation.
  static final int PROBE_SECONDS=3600;
  private CodelistExchange(){}
  private static JsonNode load(String name){
    try(var input=CodelistExchange.class.getResourceAsStream("/contracts/ouf.codelist-exchange.v1/"+name)){
      return JSON.readTree(input);
    }catch(IOException failure){throw new IllegalStateException("ING_CODELIST_SCHEMA");}
  }
  private static final JsonNode SCHEMA=load("exchange.schema.json");
  static final JsonNode ROUTES=load("routes.json").required("routes");
  static void validate(String definition,JsonNode value){CONTRACTS.exchange(SCHEMA,definition,value);}
  static final class Refusal extends RuntimeException {
    final int status;
    Refusal(int status){this(status,"ING_CODELIST_REFUSED");}
    Refusal(int status,String code){super(code);this.status=status;}
  }
  static void request(String name,JsonNode body,List<String> keys){
    var r=ROUTES.required(name);
    require(keys.equals("H(body)".equals(str(r,"idempotencyKey"))?List.of(h(body)):List.of()));
    require(canonical(body).length<=r.required("requestBytes").intValue());
    validate(str(r,"request"),body);
  }
  static JsonNode response(String name,int status,JsonNode body){
    var r=ROUTES.required(name);
    require(status==r.required("success").intValue() && canonical(body).length<=r.required("responseBytes").intValue());
    validate(str(r,"response"),body);
    return body;
  }
  static boolean retryable(int code){
    return code==401 || code==408 || code==425 || code==429 || code>=500 && code<=599;
  }
  static boolean refused(int code){
    return code>=400 && code<500 && !retryable(code);
  }
  static void status(int code,List<String> after){
    if(code==200)return;
    if(!refused(code)){
      Duration wait=null;
      if(after.size()==1){
        String header=after.getFirst().strip();
        if(header.matches("[0-9]{1,18}"))wait=Duration.ofSeconds(Long.parseLong(header));
        else try{
          var date=java.time.ZonedDateTime.parse(header,java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);
          wait=Duration.between(java.time.Instant.now(),date.toInstant());
        }catch(java.time.DateTimeException invalid){ /* Ordinary backoff. */ }
        if(wait!=null && !wait.isPositive())wait=null;
      }
      throw new LotRuntime.Transient(wait);
    }
    throw new Refusal(code);
  }
  static ObjectNode context(JsonNode mandate){
    var lot=without(mandate,"operationId");
    lot.remove(List.of("expiresAt","field","evidenceRef","lotRef","purpose","proposal","extensions"));
    require(("urn:ouf:lot:"+h(lot).substring(7)).equals(str(mandate,"lotRef")));
    lot.remove(List.of("unitProfileRef","schemaVersion","collection","fieldsSha256"));
    lot.set("field",mandate.required("field"));
    var proposal=mandate.required("proposal");
    require(proposal.required("field").equals(mandate.required("field"))
        && str(mandate,"operationId").equals(h(arr().add(without(without(lot,"basis"),"epoch"))
            .add(proposal).add(mandate.required("epoch")))));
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
