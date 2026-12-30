package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.List;

/** A technical head is returned with the new scope. Its lot and outcome still belong to the old scope. */
final class CsvSuccession {
  private CsvSuccession(){}

  /** Whether the head can be believed. An incomplete one proves neither the base nor a change of it. */
  static boolean readable(JsonNode head,JsonNode scope,String partition){
    try{
      if(!head.isObject() || head.size()!=7 || !scope.equals(head.required("scope"))
          || !partition.equals(str(head,"partitionKey")))return false;
      if(LotFeed.position(head.required("sequenceNo"))==0)
        return List.of("lotId","ingestionRunId","outcomeHash","visibleHash").stream().allMatch(k->head.required(k).isNull());
      return !PeriodicAssent.id(head,"lotId").equals(PeriodicAssent.id(head,"ingestionRunId"))
          && str(head,"outcomeHash").matches("sha256:[0-9a-f]{64}")
          && h(arr().add("visible").add(head.required("outcomeHash"))).equals(str(head,"visibleHash"));
    }catch(IllegalArgumentException incomplete){return false;}
  }

  static void base(JsonNode version,JsonNode head){
    long sequence=LotFeed.position(head.required("sequenceNo"));
    if("NEW".equals(str(version,"mode"))){
      if(sequence!=0)throw new CsvVersion.BaseChanged();
    }else if(sequence!=LotFeed.position(version.required("baseSequenceNo"))
        || !version.required("baseOutcomeHash").equals(head.required("outcomeHash"))
        || !version.required("sourceId").equals(head.at("/scope/sourceId")))
      throw new CsvVersion.BaseChanged();
  }

  static void sameHead(JsonNode request,JsonNode head){
    if(!request.required("base").equals(head))throw new CsvVersion.BaseChanged();
  }

  /** Called both before requesting the grant and under the partition lock before changing the lot. */
  static void check(LotJournal journal,CsvPublication csv,JsonNode request,JsonNode previous){
    if(!csv.versioned()){
      require(!previous.has("csvVersion"));
      csv.predecessor(request,previous);
      return;
    }
    var next=request.required("lot");
    var head=request.required("base");
    var version=csv.binding().required("csvVersion");
    base(version,head);
    require(head.required("scope").equals(next.required("scope"))
        && head.required("partitionKey").equals(next.required("partitionKey"))
        && next.required("baseVisibleHash").equals(head.required("visibleHash"))
        && LotFeed.position(next.required("sequenceNo"))==LotFeed.position(head.required("sequenceNo"))+1);
    journal.csvSource(next,!previous.has("lot"),false);
    var promoted=previous;
    if(previous.has("lot")){
      var attempt=previous.required("lot");
      require(LotJournal.partition(attempt).equals(LotJournal.partition(next))
          && !attempt.required("lotId").equals(next.required("lotId"))
          && !attempt.required("ingestionRunId").equals(next.required("ingestionRunId")));
      if(!settled(previous) && !released(previous))throw new LotRuntime.Transient(null);
      if(previous.has("csvStopped")){
        require(stopped(previous));
        // A receipt for BLOCKED, or the end of its comparison, proves non-promotion. A fresh, unchanged head proves the slot.
        var old=previous.required("csvBase");
        for(String name:List.of("sequenceNo","lotId","ingestionRunId","outcomeHash","visibleHash","partitionKey"))
          if(!old.required(name).equals(head.required(name)))throw new CsvVersion.BaseChanged();
        promoted=head.required("lotId").isNull()?obj():journal.promoted(head);
      }
    }
    if("NEW".equals(str(version,"mode"))){
      if(!promoted.isEmpty())throw new CsvVersion.BaseChanged();
      return;
    }
    if(!settled(promoted) || !promoted.has("csvVersion"))throw new LotRuntime.Transient(null);
    if(!version.required("basePracticeRef").equals(promoted.at("/bundle/onboardingVersionId"))
        || !version.required("basePublicationRef").equals(promoted.at("/lot/scope/bundleRef"))
        || !version.required("baseOutcomeHash").equals(promoted.at("/outcome/outcomeHash")))
      throw new CsvVersion.BaseChanged();
    for(String name:List.of("sequenceNo","lotId","ingestionRunId"))
      if(!promoted.required("lot").required(name).equals(head.required(name)))throw new CsvVersion.BaseChanged();
    csv.predecessor(request,promoted);
    CsvVersion.continuity(promoted,csv.binding());
    CsvVersion.balance(version,promoted);
  }

  private static boolean settled(JsonNode s){
    return s.path("finished").booleanValue() && s.has("csvGrantHash") && !s.has("revoked")
        && !s.has("hold") && !s.has("reconciliationRequired") && !s.path("jobs").has("recheck")
        && s.path("jobs").valueStream().noneMatch(job->job.has("token"))
        && s.required("lot").equals(s.at("/outcome/lot"))
        && s.at("/outcome/outcomeHash").equals(s.at("/jobs/measure/receipt"))
        && !s.at("/jobs/udp/receipt").asText("").isBlank() && !s.at("/jobs/onboarding/receipt").asText("").isBlank();
  }

  static boolean stop(ObjectNode state){
    if(!state.has("csvVersion") || !"BLOCKED".equals(state.at("/outcome/status").textValue())
        || !state.at("/jobs/udp").has("receipt") || !state.at("/jobs/onboarding").has("receipt"))return false;
    state.put("csvStopped",proof(state)).put("finished",true);
    return true;
  }
  static boolean stopped(JsonNode state){
    return released(state) || state.has("csvVersion") && settled(state) && "BLOCKED".equals(state.at("/outcome/status").textValue())
        && proof(state).equals(str(state,"csvStopped"));
  }

  /** An attempt that no step of this module can move again, and that keeps the place of the next one. */
  static boolean stuck(JsonNode state,long now){
    if(!state.has("csvVersion") || state.path("finished").asBoolean())return false;
    boolean stopped=state.has("revoked") || state.has("hold");
    for(var job:state.path("jobs")){
      if(job.has("token") && job.path("due").asLong()>now)return false;
      stopped|=job.has("stop");
    }
    return stopped;
  }
  static ObjectNode question(JsonNode version){
    var query=obj().put("groupNo",1);
    for(String field:List.of("comparisonRef","comparisonHash"))query.set(field,version.required(field));
    return query;
  }
  /** UDP has closed the comparison of this attempt, and a closed one never promotes. */
  static void release(ObjectNode state,JsonNode terminal){
    require(terminal.required("comparisonRef").equals(state.at("/csvVersion/comparisonRef")));
    state.set("csvTerminal",terminal);
    state.put("csvStopped",ending(state)).put("finished",true);
    // A result on its way back belongs to an attempt that is over.
    for(var job:state.path("jobs"))((ObjectNode)job).remove("token");
  }
  static boolean released(JsonNode state){
    return state.has("csvTerminal") && state.path("finished").booleanValue() && state.has("csvGrantHash")
        && state.path("jobs").valueStream().noneMatch(job->job.has("token"))
        && ending(state).equals(state.path("csvStopped").textValue());
  }
  private static String ending(JsonNode state){
    return h(arr().add(state.required("lot")).add(state.required("csvBase")).add(state.at("/csvVersion/comparisonRef"))
        .add(state.required("csvTerminal")));
  }
  private static String proof(JsonNode state){
    return h(arr().add(state.required("lot")).add(state.required("csvBase")).add(state.required("outcome"))
        .add(state.at("/jobs/udp/receipt")).add(state.at("/jobs/onboarding/receipt")));
  }
}
