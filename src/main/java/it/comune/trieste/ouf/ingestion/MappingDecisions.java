package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

/** Live owner attestations. A local projection (including a command) is only a proposal. */
final class MappingDecisions {
  // The HTTP reader does not own the admission or lot token. Carry only the
  // digest to the caller that can still prove ownership under the journal lock.
  static final class CsvDenial extends IllegalArgumentException {
    final String digest;
    CsvDenial(String digest){super("ING_CSV_OWNER_DENIED");this.digest=digest;}
    // The marker tells the explicit refusal of an owner from a denial of the previous version,
    // which also recorded here a service 403.
    void record(ObjectNode s){s.put("revoked",true).put("denial",digest).put("refused",true);}
    void record(LotJournal journal,JsonNode scope){
      journal.control(scope,s->{record(s);return null;});
    }
    static boolean reopen(ObjectNode s){
      if(!s.has("revoked") || !s.has("denial") || s.has("refused"))return false;
      s.remove(List.of("revoked","denial"));
      return true;
    }
    static void reopen(LotJournal journal,JsonNode scope){
      journal.control(scope,s->{reopen(s);return null;});
    }
  }
  interface Reader { JsonNode read(String owner,JsonNode scope); }
  private final Reader reader,csvReader;
  private final Clock clock;
  private final LotJournal journal;

  MappingDecisions(Reader reader,Clock clock,LotJournal journal){
    this(reader,reader,clock,journal);
  }

  MappingDecisions(Reader reader,Reader csvReader,Clock clock,LotJournal journal){
    this.reader=reader;
    this.csvReader=csvReader;
    this.clock=clock;
    this.journal=journal;
  }

  static Reader gateway(PublicationGatewayClient gateway,LotCredentials credentials,
                        String onboardingPath,String authorizationPath){
    return gateway(gateway,scope->credentials,onboardingPath,authorizationPath);
  }
  static Reader gateway(PublicationGatewayClient gateway,java.util.function.Function<JsonNode,LotCredentials> credentials,
                        String onboardingPath,String authorizationPath){
    return gateway(gateway,credentials,onboardingPath,authorizationPath,scope->Optional.empty());
  }
  static Reader gateway(PublicationGatewayClient gateway,java.util.function.Function<JsonNode,LotCredentials> credentials,
                        String onboardingPath,String authorizationPath,
                        java.util.function.Function<JsonNode,Optional<String>> notice){
    require("/api/internal/v1/onboarding/ingestion-decision".equals(onboardingPath)
        && "/api/internal/v1/authorization/ingestion-decision".equals(authorizationPath));
    return (owner,scope)->{
      boolean onboarding="ONBOARDING".equals(owner);
      String path=onboarding?onboardingPath:authorizationPath;
      String capability=onboarding?"ouf.onboarding.ingestion-decision.read":"ouf.authorization.ingestion-decision.read";
      // Only Onboarding shows the state of the lot. An older Onboarding ignores the optional header.
      return gateway.mappingDocument(path+"?scopeHash="+h(scope).substring(7),credentials.apply(scope),capability,
          onboarding?notice.apply(scope).orElse(null):null);
    };
  }

  /** Repeats the state of a closed lot. The answer is not an authorization and is ignored. */
  void announce(JsonNode scope){csvReader.read("ONBOARDING",scope);}

  void check(JsonNode grant){check(grant,false);}

  // D-166: each live producer re-attests the entire immutable grant (including
  // installation, file and THS evidence), at the original decision version.
  Instant check(JsonNode grant,boolean renew){
    var scope=grant.required("scope");
    String hash=h(grant);
    boolean csv=grant.has("base") && grant.has("fileProof");
    var selected=csv?csvReader:reader;
    var answers=new LinkedHashMap<String,JsonNode>();
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      // A 401 or 403 concerns the caller, not the mandate: only an explicit answer refuses it.
      var answer=selected.read(owner,scope);
      if(!(answer.isObject() && (answer.size()==9 || renew && answer.size()==10 && answer.has("consentExpiresAt"))
          && owner.equals(answer.path("producer").textValue())
          && "INGESTION_RUNTIME".equals(answer.path("recipient").textValue()) && scope.equals(answer.path("scope"))
          && answer.path("allowed").isBoolean()))
        throw new RuntimePorts.GatewayFailure("ING_DECISION_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      long seq=LotFeed.position(answer.required("sequence"));
      long version=LotFeed.position(answer.required("version"));
      require(seq>0 && version>0);
      if(!answer.path("allowed").booleanValue()){
        if(csv)throw new CsvDenial(h(answer));
        journal.control(scope,s->{s.put("revoked",true).put("denial",h(answer));return null;});
        throw invalid();
      }
      answers.put(owner,answer);
    }
    if(renew)return reissued(grant,answers);
    // A changed positive from the first producer must not mask a veto from the second.
    for(var entry:answers.entrySet()){
      String owner=entry.getKey();
      var answer=entry.getValue();
      long seq=LotFeed.position(answer.required("sequence"));
      long version=LotFeed.position(answer.required("version"));
      var at=Instant.parse(str(answer,"effectiveAt"));
      var until=Instant.parse(str(answer,"expiresAt"));
      require(!at.isAfter(clock.instant()) && clock.instant().isBefore(until)
          && !until.isAfter(at.plusSeconds(86400)) && !Instant.parse(str(grant,"expiresAt")).isAfter(until));
      var events=grant.required("events").required(owner);
      if(grant.has("base"))require(str(grant,"expiresAt").equals(str(answer,"expiresAt"))
          && str(events.required(events.size()-1),"effectiveAt").equals(str(answer,"effectiveAt")));
      require(seq==events.size() && version==LotFeed.position(events.required(events.size()-1).required("version"))
          && at.equals(Instant.parse(str(events.required(events.size()-1),"effectiveAt")))
          && hash.equals(str(answer,"grantHash")));
    }
    var now=clock.instant();
    for(var answer:answers.values())require(now.isBefore(Instant.parse(str(answer,"expiresAt")))
        && !now.isBefore(Instant.parse(str(answer,"effectiveAt"))));
    require(journal.control(scope,s->!s.has("revoked")));
    return Instant.parse(str(grant,"expiresAt"));
  }

  static final class ConsentExpired extends RuntimeException {}
  private Instant reissued(JsonNode grant,Map<String,JsonNode> answers){
    Instant end=Instant.MAX;
    Instant limit=Instant.MAX;
    for(var entry:answers.entrySet()){
      var answer=entry.getValue();
      var events=grant.required("events").required(entry.getKey());
      require(h(grant).equals(str(answer,"grantHash"))
          && LotFeed.position(answer.required("sequence"))==events.size()
          && LotFeed.position(answer.required("version"))==LotFeed.position(events.required(events.size()-1).required("version")));
      var at=Instant.parse(str(answer,"effectiveAt"));
      var until=Instant.parse(str(answer,"expiresAt"));
      if(!answer.has("consentExpiresAt") || at.isBefore(Instant.parse(str(grant,"expiresAt")))
          || at.isAfter(clock.instant()) || until.isAfter(at.plusSeconds(86400)) || !clock.instant().isBefore(until))
        throw new LotRuntime.Transient(null);
      if(!answer.get("consentExpiresAt").isNull()){
        var consent=Instant.parse(str(answer,"consentExpiresAt"));
        if(!clock.instant().isBefore(consent))throw new ConsentExpired();
        if(consent.isBefore(limit))limit=consent;
      }
      if(until.isBefore(end))end=until;
    }
    // Never let a later answer remove or postpone an observed human deadline.
    var observed=limit;
    var bound=journal.control(grant.required("scope"),state->{
      require(!state.has("revoked") && h(grant).equals(str(state,"grantHash")));
      var pin=(ObjectNode)state.required("lotGrants").required(h(grant.required("lot")));
      require(h(grant).equals(str(pin,"grant")));
      var saved=pin.has("consentExpiresAt")?Instant.parse(str(pin,"consentExpiresAt")):Instant.MAX;
      if(!observed.isBefore(saved))return saved;
      pin.put("consentExpiresAt",observed.toString());
      return observed;
    });
    if(!clock.instant().isBefore(bound))throw new ConsentExpired();
    if(bound.isBefore(end))end=bound;
    if(!clock.instant().isBefore(end))throw new LotRuntime.Transient(null);
    return end;
  }
}
