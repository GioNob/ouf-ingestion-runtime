package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.List;

/** A technical head is returned with the new scope. Its lot and outcome still belong to the old scope. */
final class CsvSuccession {
  private CsvSuccession(){}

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
      if(!settled(previous))throw new LotRuntime.Transient(null);
      if(previous.has("csvStopped")){
        require(stopped(previous));
        // A receipt for BLOCKED proves non-promotion. A fresh, unchanged head proves the slot.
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
    return state.has("csvVersion") && settled(state) && "BLOCKED".equals(state.at("/outcome/status").textValue())
        && proof(state).equals(str(state,"csvStopped"));
  }
  private static String proof(JsonNode state){
    return h(arr().add(state.required("lot")).add(state.required("csvBase")).add(state.required("outcome"))
        .add(state.at("/jobs/udp/receipt")).add(state.at("/jobs/onboarding/receipt")));
  }
}
