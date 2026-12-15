package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;

/** Live owner attestations. A local projection (including a command) is only a proposal. */
final class MappingDecisions {
  // The HTTP reader does not own the admission or lot token. Carry only the
  // digest to the caller that can still prove ownership under the journal lock.
  static final class CsvDenial extends IllegalArgumentException {
    final String digest;
    CsvDenial(String digest){super("ING_CSV_OWNER_DENIED");this.digest=digest;}
    void record(LotJournal journal,JsonNode scope){
      journal.control(scope,s->{s.put("revoked",true).put("denial",digest);return null;});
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
    require("/api/internal/v1/onboarding/ingestion-decision".equals(onboardingPath)
        && "/api/internal/v1/authorization/ingestion-decision".equals(authorizationPath));
    return (owner,scope)->{
      boolean onboarding="ONBOARDING".equals(owner);
      String path=onboarding?onboardingPath:authorizationPath;
      String capability=onboarding?"ouf.onboarding.ingestion-decision.read":"ouf.authorization.ingestion-decision.read";
      return gateway.mappingDocument(path+"?scopeHash="+h(scope).substring(7),credentials.apply(scope),capability);
    };
  }

  void check(JsonNode grant){
    var scope=grant.required("scope");
    String hash=h(grant);
    boolean csv=grant.has("base") && grant.has("fileProof");
    var selected=csv?csvReader:reader;
    var answers=new LinkedHashMap<String,JsonNode>();
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      JsonNode answer;
      try{answer=selected.read(owner,scope);}
      catch(RuntimePorts.GatewayFailure failure){
        if(csv && failure.errorClass()==AdapterSpi.ErrorClass.AUTH_ROUTE
            && failure.safeCode().endsWith("_403")){
          throw new CsvDenial(h(arr().add(owner).add(hash).add(403)));
        }
        throw failure;
      }
      require(answer.isObject() && answer.size()==9 && owner.equals(str(answer,"producer"))
          && "INGESTION_RUNTIME".equals(str(answer,"recipient")) && scope.equals(answer.required("scope"))
          && answer.path("allowed").isBoolean());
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
  }
}
