package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.io.IOException;
import java.nio.file.*;
import java.time.*;

/** Read-only, atomically projected owner decisions. Local watermarks cannot grant authority. */
final class MappingAuthority {
  static final String CHECK="ouf.ingestion.mapping.check", DISTINCT="ouf.ingestion.lot-distinct.read";
  static final String EVIDENCE="ouf.onboarding.mapping-evidence.read";
  private final Path directory;
  private final LotJournal journal;
  private final Clock clock;
  private final String tenant;
  MappingAuthority(Path directory,LotJournal journal,Clock clock,String tenant){
    require(directory.isAbsolute() && Files.isDirectory(directory) && !tenant.isBlank());
    this.directory=directory;this.journal=journal;this.clock=clock;this.tenant=tenant;
  }
  private static JsonNode load(Path path){
    try(var in=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)){
      var bytes=in.readNBytes(2097153);
      require(bytes.length<=2097152);
      return parse(bytes);
    }catch(IOException unavailable){throw invalid();}
  }
  List<Path> commands() throws IOException{
    try(var files=Files.list(directory)){
      return files.filter(p->p.getFileName().toString().matches("[0-9a-f]{64}\\.activation")).sorted().toList();
    }
  }
  JsonNode command(Path path){
    var command=load(path);
    require(path.getFileName().toString().equals(h(command.required("lot")).substring(7)+".activation"));
    return command;
  }
  JsonNode current(JsonNode scope){
    require(tenant.equals(str(scope,"tenant")));
    var grant=load(directory.resolve(h(scope).substring(7)+".json"));
    require(scope.equals(grant.required("scope")));
    return journal.control(scope,state->{
      var history=state.withObject("/events");
      for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
        var events=grant.required("events").required(owner);
        require(events.isArray() && !events.isEmpty());
        var saved=history.withArray(owner);
        require(events.size()>=saved.size());
        var ids=new HashSet<String>();
        long version=0;
        for(int i=0;i<events.size();i++){
          var e=events.get(i);
          require(ids.add(str(e,"eventId")) && scope.equals(e.required("scope"))
              && tenant.equals(str(e,"tenant")) && str(scope,"sourceId").equals(str(e,"sourceId"))
              && LotFeed.position(e.required("sequence"))==i+1
              && LotFeed.position(e.required("version"))>version
              && !Instant.parse(str(e,"effectiveAt")).isAfter(clock.instant())
              && e.path("revoked").isBoolean());
          version=e.path("version").longValue();
          if(i<saved.size())require(h(e).equals(saved.get(i).textValue()));
          else saved.add(h(e));
          if(e.path("revoked").booleanValue())state.put("revoked",true);
        }
      }
      return state.has("revoked")?null:grant;
    });
  }
  JsonNode valid(JsonNode scope){
    var g=current(scope);
    require(g!=null && clock.instant().isBefore(Instant.parse(str(g,"expiresAt")))
        && g.path("policyVerified").booleanValue() && g.path("historyVerified").booleanValue()
        && g.path("newPractice").booleanValue() && g.path("reserved").booleanValue());
    return g;
  }
  JsonNode run(JsonNode lot,String capability){
    var g=valid(lot.required("scope"));
    require(g.path("udpInstalled").booleanValue() && lot.equals(g.required("lot"))
        && str(lot,"bundleHash").equals(str(g,"bundleHash"))
        && has(g.required("capabilities"),TextNode.valueOf(capability)));
    return g;
  }
  void installed(JsonNode lot,JsonNode g){
    var installed=journal.control(lot.required("scope"),state->state.required("installed"));
    require(clock.instant().isBefore(Instant.parse(str(installed,"expiresAt")))
        && installed.required("attestationRefs").equals(g.required("attestationRefs"))
        && str(installed,"candidateHash").equals(str(g,"candidateHash")));
  }
  static void service(JsonNode scope,JsonNode grant,String tenant,String client,Set<String> scopes,
                      String certificate,String expected){
    if(!scope.equals(grant.path("scope")) || !tenant.equals(str(scope,"tenant"))
        || !str(grant,"onboardingClient").equals(client) || !scopes.equals(Set.of(expected))
        || !str(grant,"gatewayCertificateSha256").equals(certificate))throw new SecurityException();
  }
  static MappingPlan.Archive archive(JsonNode doc,JsonNode grant){
    require(MappingPlan.PROFILE.size()==doc.required("contracts").size()
        && JSON.valueToTree(MappingPlan.PROFILE).equals(doc.path("contracts"))
        && grant.required("scope").equals(doc.required("scope"))
        && str(grant,"bundleHash").equals(str(doc,"bundleHash"))
        && str(grant,"generation").equals(str(doc,"generation"))
        && str(grant,"evidenceHash").equals(h(without(doc,"attestations"))));
    var ths=doc.required("thsProof");
    var decision=doc.required("nativeDecision");
    require(str(ths,"receiptRef").equals(str(doc,"receiptRef"))
        && str(ths,"basisHash").equals(doc.at("/model/result/approval/basisHash").textValue())
        && ths.path("approved").booleanValue() && decision.path("approved").booleanValue());
    str(decision,"decisionRef");
    for(String k:List.of("configurationHash","configRevision","onboardingVersionId"))
      require(doc.required(k).equals(decision.required(k)));
    return new MappingPlan.Archive(MappingPlan.PROFILE,doc.required("model"),doc.required("manifest"),
        doc.required("scope"),str(doc,"bundleHash"),str(doc,"receiptRef"),str(doc,"generation"),
        str(doc,"onboardingVersionId"),LotFeed.position(doc.required("configRevision")),str(doc,"configurationHash"),
        str(doc,"sourceSchemaRef"),str(doc,"authorityPolicyRef"),str(doc,"changeRepresentationProfile"));
  }
  JsonNode attest(JsonNode candidate,JsonNode grant){
    String hash=h(candidate);
    require(hash.equals(str(grant,"candidateHash")));
    var doc=candidate.required("evidence");
    var a=obj().put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+hash.substring(7))
        .put("compatible",true).put("expiresAt",str(grant,"attestationExpiresAt"));
    require(clock.instant().isBefore(Instant.parse(str(a,"expiresAt"))));
    for(String k:List.of("configurationHash","configRevision","bundleHash"))a.set(k,doc.required(k));
    return journal.control(doc.required("scope"),s->{
      require(!s.has("revoked") && (!s.has("attestation") || a.equals(s.path("attestation"))));
      s.set("attestation",a);
      return a;
    });
  }
  void verify(JsonNode doc,JsonNode grant){
    var local=journal.control(doc.required("scope"),s->{require(!s.has("revoked"));return s.required("attestation");});
    var list=doc.required("attestations");
    require(list.isArray() && list.size()==2 && has(list,local));
    require(str(local,"attestationRef").equals("ingestion:"+str(grant,"candidateHash").substring(7)));
    var consumers=new HashSet<String>();
    Instant until=Instant.MAX;
    for(var a:list){
      require(a.size()==7 && a.path("compatible").booleanValue() && consumers.add(str(a,"consumer"))
          && clock.instant().isBefore(Instant.parse(str(a,"expiresAt")))
          && str(a,"attestationRef").equals(str(grant.required("attestationRefs"),str(a,"consumer"))));
      var expiry=Instant.parse(str(a,"expiresAt"));
      if(expiry.isBefore(until))until=expiry;
      for(String k:List.of("configurationHash","configRevision","bundleHash"))require(doc.required(k).equals(a.required(k)));
    }
    require(consumers.equals(Set.of("INGESTION_RUNTIME","UDP"))
        && !str(local,"attestationRef").equals(grant.at("/attestationRefs/UDP").textValue()));
    var record=obj().put("expiresAt",until.toString()).put("candidateHash",str(grant,"candidateHash"));
    record.set("attestationRefs",grant.required("attestationRefs"));
    journal.control(doc.required("scope"),s->{
      require(!s.has("revoked"));
      s.set("installed",record);
      return null;
    });
  }
}
