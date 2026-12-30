package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.*;

/** Frozen at CHECK. Publication identity and partition head arrive only afterwards. */
record CsvPublication(PeriodicPreflight proof,String partition,JsonNode binding) {
  static final String CONTENT="ouf.object-storage.content.read";

  static final String CONTENT_SCOPE="ouf.internal.object-storage.read";

  /** Only a conflict from UDP with this exact code closes the installation for the entire lot. */
  static void checkInstallation(byte[] body){
    if(body==null)return;
    JsonNode reply;
    try{reply=PeriodicPreflight.parseObject(body);}
    catch(IllegalArgumentException unreadable){return;}
    if("LOT_INSTALL_HELD".equals(reply.path("code").textValue()))
      throw new CsvVersion.Refused(409,"LOT_INSTALL_HELD");
  }

  static long confirm(PeriodicPreflight proof,PublicationGatewayClient owner,LotCredentials credentials){
    var query=obj();
    for(String k:List.of("scope","candidateHash","evidenceHash"))query.set(k,proof.body().required(k));
    long asked=System.currentTimeMillis();
    var answer=owner.candidate(query,credentials);
    require(answer.isObject() && answer.size()==7 && "ouf.lot-candidate.v1".equals(str(answer,"contract"))
        && "CSV".equals(str(answer,"mode")) && "APPROVED".equals(str(answer,"state")));
    query.properties().forEach(e->require(e.getValue().equals(answer.required(e.getKey()))));
    var until=answer.required("validUntil");
    long now=System.currentTimeMillis();
    require(until.isIntegralNumber() && until.canConvertToLong() && until.longValue()>asked
        && until.longValue()<=now+30000 && until.longValue()<=proof.expiresAt().toEpochMilli());
    // It ended on the way: the approval stands, and is confirmed again.
    if(until.longValue()<=now)throw new LotRuntime.Transient(null);
    return until.longValue();
  }

  enum Stage { CHECKED, REQUESTED, PROJECTED, ACTIVE }

  // CHECKED is the SQL binding. Each subsequent transition is made under the
  // admission token and the command lock. A replay may finish the same transition.
  static void transition(ObjectNode state,Stage next){
    Stage current=Stage.valueOf(state.path("stage").asText(Stage.CHECKED.name()));
    require(next==current || switch(current){
      case CHECKED -> next==Stage.REQUESTED;
      case REQUESTED -> next==Stage.PROJECTED;
      case PROJECTED -> next==Stage.ACTIVE;
      case ACTIVE -> false;
    });
    state.put("stage",next.name());
  }

  static JsonNode commandKey(JsonNode scope){return arr().add("csv-request").add(scope);}

  static CsvPublication checked(PeriodicPreflight proof,String partition,MappingPlan plan){
    return checked(proof,partition,plan,null);
  }
  boolean versioned(){return binding.has("csvVersion");}
  static CsvPublication checked(PeriodicPreflight proof,String partition,MappingPlan plan,JsonNode asset){
    require(plan.csv && !partition.isBlank() && proof.scope().equals(plan.bundle.required("scope"))
        && proof.body().required("bundleHash").equals(plan.bundle.required("bundleHash")));
    var binding=obj();
    binding.set("revision",plan.bundle.at("/model/revision"));
    binding.set("configRevision",plan.bundle.required("configRevision"));
    if(asset!=null && asset.has("version")){
      binding.set("csvVersion",asset.required("version"));
      binding.set("csvHeader",plan.source.at("/projection/header"));
      binding.put("csvAssetHash",h(asset));
    }
    // Private CHECK binding only. The grant and fileProof stay unchanged.
    if(plan.localKey)binding.set("localKeyLabels",plan.access.labels());
    if(plan.bundle.has("openLinksV1"))binding.put("openLinksV1",true);
    // The disabled CHECK view and the live envelope have different publication IDs.
    // Pin the original reference independently of the hash of its bytes.
    if(plan.execution!=null)binding.put("stagingHash",h(JSON.valueToTree(plan.execution.bindingRef())));
    var file=binding.putObject("fileProof");
    file.set("fileHash",plan.source.at("/observed/fileHash"));
    file.set("unitProfileRef",plan.source.required("unitProfileRef"));
    file.set("onboardingVersionId",plan.bundle.required("onboardingVersionId"));
    return new CsvPublication(proof,partition,binding);
  }

  JsonNode request(UUID publication,JsonNode base,UUID lotId,UUID runId){
    require(CsvSuccession.readable(base,proof.scope(),partition) && !lotId.equals(runId));
    long seq=LotFeed.position(base.required("sequenceNo"));
    if(versioned())CsvSuccession.base(binding.required("csvVersion"),base);
    if(seq>0)require(!id(base,"lotId").equals(lotId) && !id(base,"ingestionRunId").equals(runId));
    var lot=obj().put("partitionKey",partition).put("lotId",lotId.toString()).put("ingestionRunId",runId.toString())
        .put("sequenceNo",Math.addExact(seq,1));
    lot.set("scope",proof.scope());
    lot.set("bundleHash",proof.body().required("bundleHash"));
    lot.set("revision",binding.required("revision"));
    lot.set("baseVisibleHash",base.required("visibleHash"));
    CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lot",lot);
    var request=obj().put("publicationId",publication.toString()).put("commandHash",h(obj().set("lot",lot)));
    request.set("lot",lot);
    request.set("base",base);
    require(canonical(request).length<=PeriodicPreflight.MAX_BYTES);
    return parse(canonical(request));
  }

  void predecessor(JsonNode request,JsonNode previous){
    var base=request.required("base");
    if(LotFeed.position(base.required("sequenceNo"))==0){require(previous.isEmpty());return;}
    require(previous.path("finished").booleanValue() && !previous.has("revoked")
        && !previous.path("vertical").booleanValue() && "COMPLETE".equals(str(previous.required("outcome"),"status"))
        && str(base,"outcomeHash").equals(str(previous.required("outcome"),"outcomeHash"))
        && previous.at("/jobs/udp").has("receipt") && previous.at("/jobs/onboarding").has("receipt"));
    var prior=previous.required("lot");
    require(LotJournal.partition(prior).equals(LotJournal.partition(request.required("lot"))));
    for(String k:List.of("lotId","ingestionRunId","sequenceNo"))require(base.required(k).equals(prior.required(k)));
  }

  /**
   * The pair received from Onboarding, against the proof that is valid now. A file admitted late has a grant made with
   * a renewed proof, or the pair that Onboarding had already issued before the renewal: the same one, by now expired.
   * That pair is checked as it was issued. It fixes the lot, and only the live decisions of the owners let it work.
   */
  JsonNode received(PeriodicPreflight live,JsonNode request,JsonNode pair,Instant now){
    var grant=pair.required("grant");
    require(proof.sameCsvMandate(live));
    if(live.equals(proof))issued(grant,proof);
    else require(!Instant.parse(str(grant,"attestationExpiresAt")).isAfter(live.expiresAt()));
    var end=Instant.parse(str(grant,"expiresAt"));
    return validate(request,pair,now.isBefore(end)?now:end.minusMillis(1));
  }
  private static void issued(JsonNode grant,PeriodicPreflight proof){
    // The exchange profile can shorten this validity. PeriodicAssent checks its ceiling.
    require(ExchangeScope.active() || grant.required("attestationExpiresAt").equals(proof.body().required("attestationExpiresAt")));
  }

  JsonNode validate(JsonNode request,JsonNode pair,Instant now){
    var lot=request.required("lot");
    require(request.equals(request(id(request,"publicationId"),request.required("base"),id(lot,"lotId"),id(lot,"ingestionRunId"))));
    var grant=pair.required("grant");
    var command=pair.required("command");
    require(pair.isObject() && pair.size()==2 && command.isObject() && command.size()==1
        && lot.equals(command.required("lot")) && h(command).equals(str(request,"commandHash"))
        && grant.isObject() && grant.size()==(proof.body().has("extensions")?27:26)
        && grant.path("extensions").equals(proof.body().path("extensions")) && grant.path("udpInstalled").booleanValue()
        && grant.required("fileProof").equals(binding.required("fileProof"))
        && request.required("publicationId").equals(grant.at("/events/ONBOARDING/0/eventId")));
    var valid=proof;
    if(Instant.parse(str(grant,"attestationExpiresAt")).isAfter(proof.expiresAt()))
      valid=proof.until(str(grant,"attestationExpiresAt"));
    issued(grant,valid);
    valid.checkCsvGrant(grant);
    PeriodicAssent.bindRequest(valid,request,grant,now);
    PeriodicAssent.execution(valid,grant,CONTENT,now);
    return grant;
  }
}
