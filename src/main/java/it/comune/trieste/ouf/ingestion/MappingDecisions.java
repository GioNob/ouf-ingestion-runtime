package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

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
  // One block of effects, for the same grant and committed head, within the received
  // validity and a few seconds. Any worker sharing this installation may take it once by remove.
  private record Positive(String generation,String hash,boolean renewal,Instant until,Instant fresh){}
  private final Map<String,Positive> pending=Collections.synchronizedMap(new LinkedHashMap<>(){
    protected boolean removeEldestEntry(Map.Entry<String,Positive> entry){return size()>8;}
  });
  private final ThreadLocal<Round> current=new ThreadLocal<>();
  final class Round implements AutoCloseable {
    private Positive positive;
    private Round(String head){
      require(current.get()==null);
      if(head!=null)positive=pending.remove(head);
      current.set(this);
    }
    void consumed(){positive=null;}
    void advance(String head){
      if(positive!=null){
        pending.put(head,positive);
        positive=null;
      }
    }
    @Override public void close(){current.remove();}
  }
  Round begin(String head){return new Round(head);}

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
    String hash=h(grant);
    var round=current.get();
    if(round!=null){
      var saved=round.positive;
      if(saved!=null && Objects.equals(saved.generation,PeriodicAttempt.generation())
          && saved.hash.equals(hash) && saved.renewal==renew && clock.instant().isBefore(saved.until)
          && clock.instant().isBefore(saved.fresh))
        return saved.until;
      round.consumed();
    }
    var until=readPair(grant,hash,renew);
    if(round!=null)round.positive=new Positive(PeriodicAttempt.generation(),hash,renew,until,clock.instant().plus(LotBlock.STANDARD.age()));
    return until;
  }

  private record Reply(JsonNode answer,RuntimeException failure){
    static Reply fetch(Reader reader,String owner,JsonNode scope){
      try{return new Reply(reader.read(owner,scope),null);}
      catch(RuntimeException failure){return new Reply(null,failure);}
    }
    JsonNode validated(String owner,JsonNode scope,boolean renew,boolean v2){
      // Service 401/403 do not establish anything about the mandate.
      if(v2 && failure instanceof CodelistExchange.Refusal r && !CodelistV2Exchange.terminal(r.status))
        throw new LotRuntime.Transient(r.after);
      if(failure!=null)throw failure;
      if(!(answer.isObject() && answer.size()==(renew && answer.has("consentExpiresAt")?10:9)
          && answer.has("grantHash") && answer.has("effectiveAt") && answer.has("expiresAt")
          && owner.equals(answer.path("producer").textValue())
          && "INGESTION_RUNTIME".equals(answer.path("recipient").textValue()) && scope.equals(answer.path("scope"))
          && answer.path("allowed").isBoolean()))
        throw new RuntimePorts.GatewayFailure("ING_DECISION_REPLY_INVALID",AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
      try{
        require(LotFeed.position(answer.required("sequence"))>0 && LotFeed.position(answer.required("version"))>0);
        if(v2){
          Instant.parse(str(answer,"effectiveAt"));
          Instant.parse(str(answer,"expiresAt"));
          if(answer.hasNonNull("consentExpiresAt"))Instant.parse(str(answer,"consentExpiresAt"));
        }
      }catch(IllegalArgumentException | DateTimeException malformed){
        if(!v2)throw malformed;
        throw new LotRuntime.Transient(null);
      }
      return answer;
    }
  }

  private Instant readPair(JsonNode grant,String hash,boolean renew){
    var scope=grant.required("scope");
    boolean csv=grant.has("base") && grant.has("fileProof");
    var selected=csv?csvReader:reader;
    // Exactly one call to each dependency. Keep Onboarding (notice and
    // credentials) on the caller. Only the caller touches durable state.
    boolean exchange=ExchangeScope.active();
    boolean v2=exchange && CodelistV2Exchange.selected(grant);
    var authorization=CompletableFuture.supplyAsync(
        ExchangeDeadline.capture(()->ExchangeScope.run(exchange,()->Reply.fetch(selected,"AUTHORIZATION",scope))),Thread::startVirtualThread);
    var onboarding=Reply.fetch(selected,"ONBOARDING",scope);
    var replies=Map.of("ONBOARDING",onboarding,"AUTHORIZATION",authorization.join());
    var answers=new LinkedHashMap<String,JsonNode>();
    Instant end=Instant.MAX;
    RuntimeException immediate=null,insufficient=null;
    Duration longest=null;
    String denial=null;
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      try{
        var answer=replies.get(owner).validated(owner,scope,renew,v2);
        if(!answer.path("allowed").booleanValue()){
          if(denial==null)denial=h(answer);
        }else if(renew){
          // Record a tighter consent even if the other GET failed.
          try{
            var until=reissued(grant,owner,answer);
            if(until.isBefore(end))end=until;
          }catch(LotRuntime.Transient | IllegalArgumentException failure){
            // Sequential renewal deferred only these errors until both reads.
            if(insufficient==null || failure instanceof IllegalArgumentException)insufficient=failure;
          }
        }else answers.put(owner,answer);
      }catch(RuntimeException failure){
        // Preserve sequential owner order. Only an explicit veto overrides it.
        if(immediate==null || failure instanceof CodelistExchange.Refusal)immediate=failure;
        var after=LotFailure.of(failure).after();
        if(after!=null && (longest==null || after.compareTo(longest)>0))longest=after;
      }
    }
    if(denial!=null){
      if(csv)throw new CsvDenial(denial);
      String digest=denial;
      journal.control(scope,s->{s.put("revoked",true).put("denial",digest);return null;});
      throw invalid();
    }
    if(immediate!=null)throw waiting(immediate,longest);
    if(insufficient!=null)throw insufficient;
    if(renew){
      if(!clock.instant().isBefore(end))throw new LotRuntime.Transient(null);
      return end;
    }
    // A changed positive from the first producer must not mask a veto from the second.
    for(var entry:answers.entrySet()){
      String owner=entry.getKey();
      var answer=entry.getValue();
      long seq=LotFeed.position(answer.required("sequence"));
      long version=LotFeed.position(answer.required("version"));
      var at=Instant.parse(str(answer,"effectiveAt"));
      var until=Instant.parse(str(answer,"expiresAt"));
      // The veto was read above. An expired yes is neither a refusal nor a permission.
      if(!clock.instant().isBefore(until))throw new LotRuntime.Transient(null);
      require(!at.isAfter(clock.instant()) && !until.isAfter(at.plusSeconds(86400)) && !Instant.parse(str(grant,"expiresAt")).isAfter(until));
      var events=grant.required("events").required(owner);
      if(grant.has("base"))require(str(grant,"expiresAt").equals(str(answer,"expiresAt"))
          && str(events.required(events.size()-1),"effectiveAt").equals(str(answer,"effectiveAt")));
      require(seq==events.size() && version==LotFeed.position(events.required(events.size()-1).required("version"))
          && at.equals(Instant.parse(str(events.required(events.size()-1),"effectiveAt")))
          && hash.equals(str(answer,"grantHash")));
    }
    var now=clock.instant();
    for(var answer:answers.values()){
      require(!now.isBefore(Instant.parse(str(answer,"effectiveAt"))));
      if(!now.isBefore(Instant.parse(str(answer,"expiresAt"))))throw new LotRuntime.Transient(null);
    }
    require(journal.control(scope,s->!s.has("revoked")));
    return Instant.parse(str(grant,"expiresAt"));
  }

  // The first error decides the reason, the longest wait asked by either owner decides the time.
  private static RuntimeException waiting(RuntimeException failure,Duration longest){
    var first=LotFailure.of(failure);
    if(first.definitive() || longest==null || first.after()!=null && first.after().compareTo(longest)>=0)return failure;
    if(failure instanceof RuntimePorts.GatewayFailure)return new LotRuntime.Transient(longest,failure);
    if(failure instanceof LotRuntime.Transient wait)
      return new LotRuntime.Transient(longest,wait.getCause() instanceof RuntimeException cause?cause:null,wait.status);
    return failure;
  }

  static final class ConsentExpired extends RuntimeException {}
  private Instant reissued(JsonNode grant,String owner,JsonNode answer){
    var events=grant.required("events").required(owner);
    var last=events.required(events.size()-1);
    require(h(grant).equals(str(answer,"grantHash")) && LotFeed.position(last.required("sequence"))==events.size()
        && LotFeed.position(answer.required("sequence"))==LotFeed.position(last.required("sequence"))
        && LotFeed.position(answer.required("version"))==LotFeed.position(last.required("version")));
    var at=Instant.parse(str(answer,"effectiveAt"));
    var end=Instant.parse(str(answer,"expiresAt"));
    if(!answer.has("consentExpiresAt") || at.isBefore(Instant.parse(str(grant,"expiresAt")))
        || at.isAfter(clock.instant()) || !end.isAfter(at) || end.isAfter(at.plusSeconds(86400)))
      throw new LotRuntime.Transient(null);
    var value=answer.required("consentExpiresAt");
    require(value.isNull() || value.isTextual() && value.textValue().endsWith("Z"));
    var observed=value.isNull()?Instant.MAX:Instant.parse(value.textValue());
    // The peer GET can outlive both deadlines. Commit restrictions before
    // rejecting a stale decision, even when a previous pin has expired.
    var bound=journal.control(grant.required("scope"),state->{
      require(!state.has("revoked") && h(grant).equals(str(state,"grantHash")));
      var pin=(ObjectNode)state.required("lotGrants").required(h(grant.required("lot")));
      require(h(grant).equals(str(pin,"grant")));
      var saved=pin.has("consentExpiresAt")?Instant.parse(str(pin,"consentExpiresAt")):Instant.MAX;
      // The owners can have different deadlines. Legacy pins have only the minimum.
      var limits=pin.withObject("/consentByOwner");
      // With an older aggregate pin, at least one of the two answers must
      // still account for that deadline. Never guess which owner set it.
      if(limits.isEmpty() && observed.isAfter(saved)){
        require("ONBOARDING".equals(owner));
        return saved;
      }
      if(limits.hasNonNull(owner) && observed.isAfter(Instant.parse(str(limits,owner)))){
        if(!clock.instant().isBefore(saved))return saved;
        throw invalid();
      }
      limits.set(owner,value);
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
