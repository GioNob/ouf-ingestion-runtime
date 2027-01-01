package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.util.*;

/** The requests of ouf.lot-bulk.v1, their answers, and what each error asks the sender to do. */
final class LotBulkContract {
  private static final String BASE="/contracts/ouf.lot-bulk.v1/";
  private static final JsonNode ROUTES=read("routes.json"),RESPONSES=read("responses.schema.json");
  private LotBulkContract(){}

  private static JsonNode read(String name){
    try(var in=LotBulkContract.class.getResourceAsStream(BASE+name)){
      return JSON.readTree(Objects.requireNonNull(in));
    }catch(IOException missing){throw new IllegalStateException("ING_CONTRACT_SCHEMA_UNAVAILABLE",missing);}
  }

  enum Route {
    ORIGINAL("original"), MANIFEST("manifest"), GROUP("group"),
    // The outcome keeps the routes and the document of the single delivery.
    UDP(LotRuntime.UDP,LotRuntime.UDP_WRITE), ONBOARDING(LotRuntime.ONBOARDING,LotRuntime.ONBOARDING_WRITE);
    final String response,method,path,scope;
    final int maxBytes;
    boolean outcome(){return response==null;}
    Route(String path,String scope){
      response=null;
      method="POST";
      this.path=path;
      this.scope=scope;
      maxBytes=Integer.MAX_VALUE;
    }
    Route(String response){
      this.response=response;
      var route=ROUTES.required("routes").required(name());
      method=str(route,"method");
      path=str(route,"path");
      scope=str(route,"scope");
      maxBytes=route.required("maxBytes").intValue();
    }
  }
  /** The actions of routes.json. */
  enum Action { STOP, PERMISSION, WAIT_RELEASE, SEND_OUTCOME, SEND_ORIGINAL, SEND_MANIFEST, READ_STATE, AS_SINGLE, SPLIT, RETRY_SAME }

  /** A repetition is this same object: same key, same bytes. */
  record Request(Route route,String path,byte[] body,Map<String,String> headers,int elementCount){
    Request(Route route,String path,byte[] body,Map<String,String> headers){this(route,path,body,headers,-1);}
    String key(){return headers.get("Idempotency-Key");}
    String hash(){return headers.get("X-OUF-Content-Hash");}
  }

  /** The answer is an action, never which element is wrong. */
  static final class Refused extends RuntimeException {
    private static final String PREDECESSOR="UDP_LOT_PREDECESSOR_PENDING";
    final Action action;
    final int status;
    final String code;
    final Duration after;
    Refused(Action action,int status,String code,Duration after){
      super("ING_LOT_BULK_"+action,null,false,false);
      this.action=action;
      this.status=status;
      this.code=code;
      this.after=after;
    }
    boolean soon(){return LotFailure.soon(status) || PREDECESSOR.equals(code);}
    LotFailure.Reason reason(){
      return switch(action){
        case STOP -> LotFailure.Reason.INVALID;
        case PERMISSION -> status==401?LotFailure.Reason.TOKEN:LotFailure.Reason.ACCESS;
        case WAIT_RELEASE -> LotFailure.Reason.CONFIGURATION;
        case READ_STATE -> LotFailure.Reason.CONFIGURATION;
        case RETRY_SAME -> LotFailure.Reason.SERVICE;
        // The previous lot is still closing. The other codes say, as in the single delivery, that this one lost its place.
        case AS_SINGLE -> PREDECESSOR.equals(code)?LotFailure.Reason.PENDING:LotFailure.Reason.INVALID;
        default -> LotFailure.Reason.PENDING;
      };
    }
  }

  private static Request request(Route route,String path,JsonNode lot,byte[] body,String key,Map<String,String> more){
    if(body.length>route.maxBytes)throw new Refused(Action.STOP,413,"UDP_LOT_TOO_LARGE",null);
    var headers=new LinkedHashMap<>(more);
    headers.put("X-OUF-Source-Id",str(lot.required("scope"),"sourceId"));
    headers.put("X-OUF-Run-Id",str(lot,"ingestionRunId"));
    headers.put("X-OUF-Content-Hash",digest(body));
    headers.put("Idempotency-Key",key==null?"manifest:"+headers.get("X-OUF-Content-Hash"):key);
    return new Request(route,path,body,Map.copyOf(headers));
  }
  static Request original(JsonNode lot,byte[] csv){
    String run=str(lot,"ingestionRunId");
    return request(Route.ORIGINAL,Route.ORIGINAL.path.replace("{runId}",run).replace("{n}","1"),lot,csv,"original:"+run+":1",
        Map.of("Content-Type","application/octet-stream","X-OUF-Media-Type","text/csv"));
  }
  static Request group(JsonNode lot,String itemsHash,LotBulkGroup group){
    var sent=group(lot,itemsHash,group.body(str(lot,"lotId"),itemsHash));
    return new Request(sent.route,sent.path,sent.body,sent.headers,group.elements());
  }
  static Request group(JsonNode lot,String itemsHash,byte[] body){
    return request(Route.GROUP,Route.GROUP.path,lot,body,"group:"+itemsHash,Map.of("Content-Type","application/json"));
  }
  static Request outcome(Route route,byte[] canonical,String outcomeHash){
    require(route.outcome());
    return new Request(route,route.path,canonical,Map.of("Content-Type","application/json","Idempotency-Key",outcomeHash));
  }
  /** Built from the journal alone, so that it is the same after a restart. */
  static Request manifest(JsonNode lot,ObjectNode common,JsonNode original,JsonNode groups,String outcomeHash){
    var m=obj().put("contract","ouf.lot-manifest.v1").put("final",true).put("outcomeHash",outcomeHash)
        .put("fileHash",str(original,"contentHash"));
    m.set("lot",lot);
    m.set("common",common);
    m.putArray("originals").addObject().put("part",1).put("ref",str(original,"ref"))
        .put("contentHash",str(original,"contentHash")).set("bytes",original.required("bytes"));
    var declared=m.putArray("groups");
    for(var g:groups){
      var d=declared.addObject().put("mode","SHARED");
      for(String k:List.of("itemsHash","elements","firstRow","lastRow"))d.set(k,g.required(k));
    }
    return request(Route.MANIFEST,Route.MANIFEST.path,lot,canonical(m),null,Map.of("Content-Type","application/json"));
  }
  /** What does not change from one element to the next. The announcement says it once. */
  static ObjectNode common(JsonNode lot,JsonNode position){
    var common=obj().put("ingestionRunId",str(lot,"ingestionRunId")).put("publicationRef",str(lot.required("scope"),"bundleRef"))
        .put("acquiredAt",str(position,"acquiredAt"));
    common.set("contractRefs",position.required("contractRefs"));
    common.set("dataAccessLabels",position.required("labels"));
    return common;
  }

  /** A truncated response leaves the effect unknown. A readable but contradictory receipt is a refusal. */
  static JsonNode reply(Request sent,byte[] body){
    JsonNode answer;
    boolean ours;
    try{
      answer=parse(body);
    }catch(IllegalArgumentException incomplete){
      throw new RuntimePorts.GatewayFailure("ING_LOT_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    }
    if(sent.route==Route.GROUP)return groupReceipt(sent,answer);
    try{
      if(!sent.route.outcome())CONTRACTS.document(RESPONSES,sent.route.response,answer);
      ours=switch(sent.route){
        case ORIGINAL -> answer.path("part").intValue()==1 && answer.path("bytes").longValue()==sent.body.length
            && sent.hash().equals(str(answer,"contentHash"));
        case MANIFEST -> sent.hash().equals(str(answer,"manifestHash"));
        case GROUP -> throw new AssertionError();
        case UDP,ONBOARDING -> outcomeReceipt(answer,sent.key());
      };
    }catch(FrozenContractValidator.ContractViolation | IllegalArgumentException malformed){ours=false;}
    if(!ours){
      if(sent.route==Route.ORIGINAL && (answer.path("part").isIntegralNumber() && answer.path("part").asLong()!=1
          || answer.path("bytes").isIntegralNumber() && answer.path("bytes").asLong()!=sent.body.length))
        throw new Refused(Action.STOP,200,"ING_LOT_REPLY_INVALID",null);
      if(sent.route.outcome())throw invalidReply(answer,"outcomeHash",sent.key());
      throw invalidReply(answer,sent.route==Route.ORIGINAL?"contentHash":"manifestHash",sent.hash());
    }
    return answer;
  }

  // A partial receipt extends the frozen group shape with exactly one owner guarantee.
  // Never infer quarantine from a legacy rejection, a count, or the published head.
  private static JsonNode groupReceipt(Request sent,JsonNode answer){
    if(!answer.isObject() || !sent.key().equals("group:"+answer.path("itemsHash").textValue()))
      throw invalidReply(answer,"itemsHash",sent.key().substring("group:".length()));
    try{
      var rejected=answer.required("rejected");
      var base=shallow(answer);
      if(!rejected.isEmpty()){
        require("ouf.lot-quarantine.v1".equals(str(base,"rejectionPolicy")));
        base.remove("rejectionPolicy");
      }
      CONTRACTS.document(RESPONSES,"group",base);
      // The normal case already has the count from composition. Re-read
      // the request only to bind refusals to the precise handoff and row.
      var elements=sent.elementCount<0 || !rejected.isEmpty()?JSON.readTree(sent.body).required("elements"):null;
      int count=elements==null?sent.elementCount:elements.size();
      require(answer.required("received").isIntegralNumber()
          && answer.path("received").intValue()+rejected.size()==count);
      if(!rejected.isEmpty()){
        var ordinals=new HashMap<String,Long>();
        for(var element:elements)
          require(ordinals.put(str(element.required("item"),"handoffId"),element.required("row").longValue())==null);
        for(var one:rejected){
          var row=one.required("row");
          require(str(one,"code").matches("[A-Z][A-Z0-9_]{1,80}") && row.isIntegralNumber()
              && Objects.equals(ordinals.remove(str(one,"handoffId")),row.longValue()));
        }
      }
      return answer;
    }catch(IOException | FrozenContractValidator.ContractViolation | IllegalArgumentException inconsistent){
      // An unconfirmed effect is reconciled by replaying the identical group.
      throw new Refused(Action.RETRY_SAME,200,"ING_LOT_REPLY_INVALID",null);
    }
  }

  static RuntimeException invalidReply(JsonNode answer,String field,String expected){
    String actual=answer.path(field).textValue();
    if(actual!=null && !actual.isBlank() && !expected.equals(actual))
      return new Refused(Action.STOP,200,"ING_LOT_REPLY_INVALID",null);
    return new RuntimePorts.GatewayFailure("ING_LOT_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
  }

  static boolean outcomeReceipt(JsonNode answer,String hash){
    return answer.size()==3 && answer.path("duplicate").isBoolean()
        && answer.path("receiptRef").isTextual() && !answer.path("receiptRef").asText().isBlank()
        && hash.equals(answer.path("outcomeHash").textValue());
  }

  static final String ONB_CONFLICT="ONB_LOT_OUTCOME_CONFLICT";

  static JsonNode onboardingConflict(String hash,byte[] body,Duration after){
    var refusal=refused(Route.ONBOARDING,409,body,after);
    if(!ONB_CONFLICT.equals(refusal.code))throw refusal;
    var registered=PeriodicPreflight.parseObject(body);
    var receipt=obj().put("duplicate",true);
    receipt.set("receiptRef",registered.path("receiptRef"));
    receipt.set("outcomeHash",registered.path("outcomeHash"));
    if(!outcomeReceipt(receipt,hash))throw refusal;
    return receipt;
  }

  static Refused refused(Route route,int status,byte[] body,Duration after){
    String code=null;
    try{code=PeriodicPreflight.parseObject(body).path("code").textValue();}
    catch(RuntimeException none){/* The Gateway and the proxies answer without a code. */}
    var action=action(route,status,code);
    boolean known="UDP_LOT_CONFLICT".equals(code) || ONB_CONFLICT.equals(code)
        || "ROW_ARGUMENTS".equals(code) || "OUTCOME_SCHEMA".equals(code);
    for(var error:ROUTES.required("errors"))if(error.path("code").asText("").equals(code))known=true;
    if(!known)code=null;
    LotFailure.trace(route.name(),route==Route.ONBOARDING?"Onboarding":"UDP",status,code);
    return new Refused(action,status,code,after);
  }
  static Action action(Route route,int status,String code){
    if(RetryPolicy.waitForService(status) && status!=401 && status!=403)return Action.RETRY_SAME;
    if(route.outcome()){
      if(status==401 || status==403)return Action.PERMISSION;
      if(route==Route.UDP && status==409 && "UDP_LOT_CONFLICT".equals(code))return Action.STOP;
      if(route==Route.ONBOARDING && status==409 && ONB_CONFLICT.equals(code))return Action.STOP;
      if(status==400 && "ROW_ARGUMENTS".equals(code))return Action.STOP;
      return status==413 || status==422?Action.STOP:Action.WAIT_RELEASE;
    }
    for(var e:ROUTES.required("errors")){
      if(e.required("status").isTextual() || e.required("status").intValue()!=status
          || !has(e.required("routes"),JSON.getNodeFactory().textNode(route.name())))continue;
      if(e.required("code").isNull() || e.required("code").textValue().equals(code))return Action.valueOf(str(e,"action"));
    }
    // A proxy on the way has a lower limit than the contract: a smaller group can pass.
    if(status==413 && route==Route.GROUP)return Action.SPLIT;
    if(status==413 || status==422)return Action.STOP;
    // Any other refusal is a disagreement between services. Nobody can correct it in the file.
    return Action.WAIT_RELEASE;
  }
}
