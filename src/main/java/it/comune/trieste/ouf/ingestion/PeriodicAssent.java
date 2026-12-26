package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.*;

/** Closed C4 and C5 documents. Neither the file name nor a positive GET supplies missing fields. */
final class PeriodicAssent {
  private PeriodicAssent() {}

  static UUID id(JsonNode node,String name) {
    var value=str(node,name);
    var id=UUID.fromString(value);
    require(id.toString().equals(value) && !id.equals(new UUID(0,0)));
    return id;
  }

  static void bind(PeriodicPreflight p,JsonNode request,JsonNode grant,Instant now){
    requireLive(grant,identity(p,request,grant,now),now);
  }

  private static Instant identity(PeriodicPreflight p,JsonNode request,JsonNode grant,Instant now){
    for(var e:p.body().properties()){
      if(!Set.of("expiresAt","attestationExpiresAt").contains(e.getKey()))
        require(h(e.getValue()).equals(h(grant.required(e.getKey()))));
    }
    return requestExpiry(p,request,grant,now);
  }

  static void bindRequest(PeriodicPreflight p,JsonNode request,JsonNode grant,Instant now){
    requireLive(grant,requestExpiry(p,request,grant,now),now);
  }

  private static Instant requestExpiry(PeriodicPreflight p,JsonNode request,JsonNode grant,Instant now){
    boolean exchange=ExchangeScope.active();
    request.properties().forEach(e->require(h(e.getValue()).equals(h(grant.required(e.getKey())))));
    String value=str(grant,"expiresAt");
    require(value.matches(exchange && p.body().has("extensions")?"[0-9-]{10}T[0-9:]{8}([.][0-9]{1,9})?Z"
        :"[0-9-]{10}T[0-9:]{8}([.][0-9]{1,6})?Z"));
    var expiry=java.time.LocalDateTime.parse(value.substring(0,value.length()-1)).toInstant(java.time.ZoneOffset.UTC);
    String attested=str(grant,"attestationExpiresAt");
    require(attested.matches("[0-9-]{10}T[0-9:]{8}([.][0-9]{1,9})?Z"));
    // A proof renewed later for the same mandate leaves the grant as it was issued.
    var ceiling=Instant.parse(attested);
    require(!expiry.isAfter(ceiling) && !ceiling.isAfter(p.expiresAt()));
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      var stream=grant.required("events").required(owner);
      require(stream.isArray() && !stream.isEmpty());
      var at=Instant.parse(str(stream.required(stream.size()-1),"effectiveAt"));
      require(!at.isAfter(now) && !expiry.isAfter(at.plusSeconds(86400)));
    }
    return expiry;
  }

  private static void requireLive(JsonNode grant,Instant expiry,Instant now){
    // The binding is right but its time is over: wait for the owners, never close the lot.
    var end=grant instanceof MappingAuthority.Reissued renewed?renewed.until:expiry;
    if(!now.isBefore(end))throw new LotRuntime.Transient(null);
  }

  static JsonNode validate(PeriodicPreflight p,JsonNode request,JsonNode pair,String fetchScope,Instant now) {
    if(received(p,request,pair,fetchScope,now)==Admission.PIN_THEN_RENEW)throw new LotRuntime.Transient(null);
    return pair.required("grant");
  }

  enum Admission { CONFIRM_THEN_PIN, PIN_THEN_RENEW }

  // Receipt validates identity and the original interval. Only the live path may use that interval today.
  static Admission received(PeriodicPreflight p,JsonNode request,JsonNode pair,String fetchScope,Instant now) {
    return received(p,p,request,pair,fetchScope,now);
  }

  static Admission received(PeriodicPreflight p,PeriodicPreflight issuer,JsonNode request,JsonNode pair,String fetchScope,Instant now){
    require(p.sameMandate(issuer));
    var grant=pair.required("grant");
    var command=pair.required("command");
    var lot=request.required("lot");
    var base=request.required("base");
    long sequence=LotFeed.position(base.required("sequenceNo"));
    var prior=new PeriodicSlot.Checkpoint(id(request,"scopeId"),
        LotFeed.position(request.required("snapshotGeneration"))-1,sequence,
        sequence==0?null:id(base,"lotId"),sequence==0?null:id(base,"ingestionRunId"),
        sequence==0?null:str(base,"outcomeHash"));
    var due=Instant.parse(str(request,"dueAt"));
    if(!now.isBefore(p.expiresAt()))throw new LotRuntime.Transient(null);
    require(!due.isAfter(now) && h(request).equals(h(PeriodicSlot.request(p,id(request,"publicationId"),id(request,"receiptId"),
            due,LotFeed.position(lot.required("revision")),prior,base,id(lot,"lotId"),id(lot,"ingestionRunId")))));
    require(pair.isObject() && pair.size()==2 && command.isObject() && command.size()==1
        && h(lot).equals(h(command.required("lot"))) && h(command).equals(str(request,"commandHash"))
        && grant.isObject() && grant.size()==(p.body().has("extensions")?30:29)
        && grant.path("extensions").equals(p.body().path("extensions")) && grant.path("udpInstalled").booleanValue());
    var expiry=identity(issuer,request,grant,now);
    require(due.isBefore(expiry));
    execution(p,grant,fetchScope,now);
    for(var stream:grant.required("events"))
      require(Instant.parse(str(stream.required(stream.size()-1),"effectiveAt")).isBefore(expiry));
    return now.isBefore(expiry)?Admission.CONFIRM_THEN_PIN:Admission.PIN_THEN_RENEW;
  }

  static void execution(PeriodicPreflight p,JsonNode grant,String fetchScope,Instant now){
    var refs=grant.required("attestationRefs");
    require(refs.isObject() && refs.size()==2
        && ("ingestion:"+str(p.body(),"candidateHash").substring(7)).equals(str(refs,"INGESTION_RUNTIME")));
    id(refs,"UDP");
    var caps=List.of(LotRuntime.READ,MappingAuthority.EVIDENCE,fetchScope,"datalake.write",
        LotRuntime.WRITE,LotRuntime.UDP_WRITE,LotRuntime.ONBOARDING_WRITE);
    require(fetchScope.matches("[a-z][a-z0-9.-]+") && new HashSet<>(caps).size()==7
        && fetchScope.equals(str(grant,"sourceCapability")) && "datalake.write".equals(str(grant,"lakeCapability"))
        && JSON.valueToTree(caps).equals(grant.required("capabilities")));
    var changes=grant.required("listChanges");
    require(changes.isObject());
    changes.properties().forEach(e->{require(!e.getKey().isBlank());str(changes,e.getKey());});
    var events=grant.required("events");
    require(events.isObject() && events.size()==2);
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      var stream=events.required(owner);
      require(stream.isArray() && !stream.isEmpty());
      for(var event:stream){
        id(event,"eventId");
        String at=str(event,"effectiveAt");
        require(at.matches("[0-9-]{10}T[0-9:]{8}([.][0-9]{1,6})?Z") && !Instant.parse(at).isAfter(now));
      }
    }
  }

  static JsonNode result(JsonNode lot,String outcome) {
    require(outcome.matches("sha256:[0-9a-f]{64}"));
    var result=obj().put("partitionKey",str(lot,"partitionKey")).put("lotId",id(lot,"lotId").toString())
        .put("ingestionRunId",id(lot,"ingestionRunId").toString()).put("outcomeHash",outcome)
        .put("visibleHash",h(arr().add("visible").add(outcome)));
    result.set("scope",lot.required("scope"));
    result.set("sequenceNo",lot.required("sequenceNo"));
    return result;
  }

  static void promoted(JsonNode grant,JsonNode outcome,JsonNode head){
    var lot=grant.required("lot");
    require(lot.equals(outcome.required("lot")) && "COMPLETE".equals(str(outcome,"status")));
    if(h(grant.required("base")).equals(h(head)))throw new LotRuntime.Transient(null);
    require(h(result(lot,str(outcome,"outcomeHash"))).equals(h(head)));
  }

  static JsonNode receipt(JsonNode request,String checkpoint) {
    var lot=request.required("lot");
    require(LotFeed.position(lot.required("sequenceNo"))==1
        && checkpoint.matches("api-position:"+id(request,"scopeId")+"/[1-9][0-9]*"));
    return obj().put("publicationId",id(request,"publicationId").toString())
        .put("publicationRef",str(lot.required("scope"),"bundleRef"))
        .put("receiptId",id(request,"receiptId").toString()).put("runId",id(lot,"ingestionRunId").toString())
        .put("confirmedCheckpointRef",checkpoint).put("positionConfirmed",true).put("udpHandoffConfirmed",true);
  }

  static void acknowledged(JsonNode receipt,JsonNode ack) {
    require(ack.isObject() && ack.size()==3 && ack.path("positionConfirmed").booleanValue()
        && id(receipt,"runId").equals(id(ack,"runId")) && id(receipt,"publicationId").equals(id(ack,"publicationId")));
  }
}
