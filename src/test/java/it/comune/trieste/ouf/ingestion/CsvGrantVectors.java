package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.time.Clock;
import java.time.ZoneOffset;
import java.nio.file.*;
import java.util.UUID;

final class CsvGrantVectors {
  static ObjectNode head(JsonNode scope,String partition){
    return obj().put("partitionKey",partition).put("sequenceNo",0).putNull("lotId")
        .putNull("ingestionRunId").putNull("visibleHash").putNull("outcomeHash").set("scope",scope);
  }
  static ObjectNode file(JsonNode model,JsonNode mapping){
    var file=obj().put("fileHash",str(model.at("/source/observed"),"fileHash"));
    file.set("unitProfileRef",model.at("/source/unitProfileRef"));
    return file.set("onboardingVersionId",mapping.required("onboardingVersionId"));
  }
  static ObjectNode response(ObjectNode grant,JsonNode request,JsonNode file,String udp){
    check(request.isObject() && request.size()==4 && request.has("publicationId") && request.has("base"));
    var command=obj();
    command.set("lot",request.required("lot"));
    check(h(command).equals(str(request,"commandHash")));
    grant.setAll((ObjectNode)request);
    grant.putObject("attestationRefs").put("UDP",udp)
        .put("INGESTION_RUNTIME","ingestion:"+str(grant,"candidateHash").substring(7));
    String source="ouf.object-storage.content.read";
    grant.put("udpInstalled",true).put("sourceCapability",source).put("lakeCapability","datalake.write");
    grant.putArray("capabilities").add(READ).add(MappingAuthority.EVIDENCE).add(source).add("datalake.write")
        .add(WRITE).add(UDP_WRITE).add(ONBOARDING_WRITE);
    grant.putObject("listChanges");
    grant.set("fileProof",file);
    check(grant.size()==26);
    var pair=obj();
    pair.set("command",command);
    return pair.set("grant",grant);
  }
  static void run(){
    var p=plan("liste");
    var lot=CsvVectors.lot(p);
    var now=Instant.parse("2026-01-15T09:00:00Z");
    var scope=lot.required("scope");
    var until=now.plusSeconds(3600).toString();
    var body=obj().put("withdrawalSequence",0).put("expiresAt",until).put("attestationExpiresAt",until)
        .put("reserved",true).put("newPractice",true).put("policyVerified",true).put("historyVerified",true)
        .put("onboardingClient","test").put("gatewayCertificateSha256",h(scope)).put("candidateHash",h(lot))
        .put("evidenceHash",h(p.source));
    for(String k:new String[]{"scope","bundleHash","generation"})body.set(k,p.bundle.required(k));
    var proof=PeriodicPreflight.of(body);
    var publication=UUID.randomUUID();
    var base=head(scope,str(lot,"partitionKey"));
    var csv=CsvPublication.checked(proof,str(lot,"partitionKey"),p);
    var request=csv.request(publication,base,UUID.fromString(str(lot,"lotId")),UUID.fromString(str(lot,"ingestionRunId")));
    check(h(lot).equals(h(request.required("lot"))));
    var grant=body.deepCopy();
    for(String owner:new String[]{"ONBOARDING","AUTHORIZATION"}){
      grant.withObject("/events").putArray(owner).addObject().put("sequence",1).put("version",2)
          .put("eventId",("ONBOARDING".equals(owner)?publication:UUID.randomUUID()).toString())
          .put("effectiveAt",now.toString()).put("tenant",str(scope,"tenant")).put("sourceId",str(scope,"sourceId"))
          .put("revoked",false).set("scope",scope);
    }
    var pair=response(grant,request,file(obj().set("source",p.source),p.bundle),UUID.randomUUID().toString());
    check(grant.equals(csv.validate(request,pair,now)));
    rejects(()->csv.validate(request,pair.deepCopy().put("extra",true),now));
    var wrong=pair.deepCopy();
    wrong.withObject("/grant").set("asset",wrong.withObject("/grant").remove("fileProof"));
    rejects(()->csv.validate(request,wrong,now));
    var bad=pair.deepCopy();
    bad.withObject("/grant/fileProof").put("fileHash",h(obj()));
    rejects(()->csv.validate(request,bad,now));
    var mixed=pair.deepCopy();
    mixed.withObject("/grant").put("scopeId",UUID.randomUUID().toString());
    rejects(()->csv.validate(request,mixed,now));
    var changed=pair.deepCopy();
    changed.withObject("/grant").put("publicationId",UUID.randomUUID().toString());
    rejects(()->csv.validate(request,changed,now));
    var tampered=pair.deepCopy();
    tampered.withObject("/grant").put("udpInstalled",false);
    rejects(()->csv.validate(request,tampered,now));
    tampered.withObject("/grant").put("udpInstalled","true");
    rejects(()->csv.validate(request,tampered,now));
    var extraProof=pair.deepCopy();
    extraProof.withObject("/grant/fileProof").putArray("rowHashes");
    rejects(()->csv.validate(request,extraProof,now));
    var missing=pair.deepCopy();
    missing.withObject("/grant/events").remove("AUTHORIZATION");
    rejects(()->csv.validate(request,missing,now));
    rejects(()->csv.validate(request,pair,proof.expiresAt()));
    rejects(()->csv.request(publication,base.deepCopy().put("extra",true),UUID.randomUUID(),UUID.randomUUID()));
    rejects(()->csv.request(publication,base.deepCopy().put("sequenceNo",1),UUID.randomUUID(),UUID.randomUUID()));
    rejects(()->csv.request(publication,base,publication,publication));
    var state=obj();
    rejects(()->CsvPublication.transition(state,CsvPublication.Stage.ACTIVE));
    CsvPublication.transition(state,CsvPublication.Stage.REQUESTED);
    CsvPublication.transition(state,CsvPublication.Stage.PROJECTED);
    CsvPublication.transition(state,CsvPublication.Stage.PROJECTED);
    CsvPublication.transition(state,CsvPublication.Stage.ACTIVE);
    rejects(()->CsvPublication.transition(state,CsvPublication.Stage.REQUESTED));
    var previous=obj().put("finished",true).put("vertical",false);
    previous.set("lot",lot);
    previous.putObject("outcome").put("status","COMPLETE").put("outcomeHash",h(lot));
    previous.withObject("/jobs/udp").put("receipt","u");
    previous.withObject("/jobs/onboarding").put("receipt","o");
    var second=csv.request(UUID.randomUUID(),PeriodicAssent.result(lot,h(lot)),UUID.randomUUID(),UUID.randomUUID());
    check(second.at("/lot/sequenceNo").asInt()==2 && second.at("/lot/baseVisibleHash").equals(second.at("/base/visibleHash")));
    csv.predecessor(second,previous);
    rejects(()->csv.predecessor(second,obj()));
    var corrupt=second.required("base").deepCopy();
    ((ObjectNode)corrupt).put("visibleHash","sha256:"+"0".repeat(64));
    rejects(()->csv.request(publication,corrupt,UUID.randomUUID(),UUID.randomUUID()));
  }

  static void admission(Path dir,String veto)throws Exception{
    var candidate=MappingActivation.candidate(true);
    var now=Instant.parse("2026-01-15T09:00:00Z");
    var clock=Clock.fixed(now,ZoneOffset.UTC);
    var grant=MappingExchange.grant(candidate,now.plusSeconds(3600).toString())
        .put("gatewayCertificateSha256",h(obj()));
    var proof=PeriodicPreflight.of(without(grant,"events"));
    var scope=proof.scope();
    String tenant=str(scope,"tenant");
    var plan=new MappingPlan(candidate.required("mapping"),MappingAuthority.candidateArchive(candidate,proof.body()));
    var csv=CsvPublication.checked(proof,"test-partition",plan);
    for(var stream:grant.required("events"))((ObjectNode)stream.get(0)).put("effectiveAt",now.minusSeconds(1).toString());
    var publication=PeriodicAssent.id(grant.at("/events/ONBOARDING/0"),"eventId");
    var request=csv.request(publication,head(scope,csv.partition()),UUID.randomUUID(),UUID.randomUUID());
    var pair=response(grant,request,file(candidate.at("/evidence/model"),candidate.required("mapping")),UUID.randomUUID().toString());
    var store=new LotJournal(dir,2000000);
    var revoked=new java.util.concurrent.atomic.AtomicBoolean();
    MappingDecisions.Reader reader=(owner,s)->{
      check(scope.equals(s));
      return MappingExchange.answer(owner,grant).put("allowed",!revoked.get() || !veto.equals(owner));
    };
    var authority=new MappingAuthority(dir,store,clock,tenant,"reader-i","reader-u",reader);
    authority.attest(candidate,proof.body());
    authority.preflightFile(proof);
    check(authority.withdrawals.publication(csv).isEmpty());
    var publishOnly=grant.deepCopy();
    publishOnly.withObject("/events").putArray("AUTHORIZATION");
    MappingExchange.project(authority,publishOnly,candidate.required("evidence"));
    check(publication.equals(authority.withdrawals.publication(csv).orElseThrow()));
    rejects(()->authority.projectCsv(csv,request,pair,Runnable::run));
    check(authority.commands().isEmpty());
    MappingExchange.project(authority,grant,candidate.required("evidence"));
    rejects(()->authority.projectCsv(csv,request,pair,action->{throw invalid();}));
    check(authority.pinned(request).isEmpty() && authority.commands().isEmpty());
    authority.projectCsv(csv,request,pair,Runnable::run);
    var lot=request.required("lot");
    check(authority.commands().size()==1 && authority.pinned(request).orElseThrow().equals(pair));
    var restarted=new MappingAuthority(dir,new LotJournal(dir,2000000),clock,tenant,"reader-i","reader-u",reader);
    check(restarted.run(lot,WRITE).equals(grant));
    if("WITHDRAWAL".equals(veto)){
      var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",tenant)
          .put("sourceId",str(scope,"sourceId")).put("bundleRef",str(scope,"bundleRef"))
          .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt",now.toString());
      authority.withdrawals.receive(event,str(event,"eventId"));
    }else if("DRIFT".equals(veto)){
      var drift=((ObjectNode)proof.body().deepCopy()).put("generation","different");
      LotJournal.publish(dir.resolve(PeriodicPreflight.name(scope)),canonical(drift));
    }else revoked.set(true);
    if(revoked.get()){
      // Only the live admission token can persist a denial returned by the reader.
      var admission=new CsvAdmission(store,scope,clock);
      check(admission.apply(CsvAdmission.Event.FOUND));
      try{
        restarted.run(lot,"datalake.write");
        throw new AssertionError("Expected owner denial");
      }catch(MappingDecisions.CsvDenial denial){
        admission.failed(denial,()->null);
      }
      check(store.control(scope,s->s.has("revoked") && s.has("denial")));
    }else rejects(()->restarted.run(lot,"datalake.write"));
    revoked.set(false);
    for(String capability:new String[]{WRITE,UDP_WRITE,ONBOARDING_WRITE})rejects(()->authority.run(lot,capability));
  }
  static void vetoes(Path dir)throws Exception{
    for(String cause:new String[]{"ONBOARDING","AUTHORIZATION","WITHDRAWAL","DRIFT"})
      admission(Files.createDirectory(dir.resolve(cause)),cause);
  }
  public static void main(String[] args)throws Exception{
    run();
    vetoes(Files.createTempDirectory("csv-veto"));
    System.out.println("OK CSV grant and vetoes");
  }
}
