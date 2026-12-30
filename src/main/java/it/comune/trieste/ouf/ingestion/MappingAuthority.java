package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.*;

/** Read-only, atomically projected owner decisions. Local watermarks cannot grant authority. */
final class MappingAuthority {
  private static final java.util.regex.Pattern SHA256=java.util.regex.Pattern.compile("sha256:[0-9a-f]{64}");
  static final String CHECK="ouf.ingestion.mapping.check", DISTINCT="ouf.ingestion.lot-distinct.read";
  static final String PREFLIGHT="ouf.ingestion.lot-preflight.write";
  static final String EVIDENCE="ouf.onboarding.mapping-evidence.read";
  private final Path directory;
  private final LotJournal journal;
  private final Clock clock;
  private final String tenant;
  private final MappingDecisions decisions;
  final MappingWithdrawals withdrawals;
  MappingDecisions.Round begin(String head){return decisions.begin(head);}
  MappingAuthority(Path directory,LotJournal journal,Clock clock,String tenant,String ingestionReader,String udpReader,MappingDecisions.Reader reader){
    this(directory,journal,clock,tenant,ingestionReader,udpReader,reader,reader);
  }
  MappingAuthority(Path directory,LotJournal journal,Clock clock,String tenant,String ingestionReader,String udpReader,
                   MappingDecisions.Reader reader,MappingDecisions.Reader csvReader){
    decisions=new MappingDecisions(reader,csvReader,clock,journal);
    withdrawals=new MappingWithdrawals(journal,clock,tenant,ingestionReader,udpReader);
    require(directory.isAbsolute() && Files.isDirectory(directory) && !tenant.isBlank());
    this.directory=directory;this.journal=journal;this.clock=clock;this.tenant=tenant;
  }
  private static JsonNode load(Path path){
    try(var in=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)){
      var bytes=in.readNBytes(2097153);
      require(bytes.length<=2097152);
      return parse(bytes);
    }
    // A projection not yet mounted or not readable says nothing about its content.
    catch(IOException unavailable){throw new LotRuntime.Transient(null);}
  }
  // Owner projections are atomically replaced. The durable pin selects the
  // content, the file stamp only invalidates a hit on removal or replacement.
  private record Stamp(Object key,FileTime created,FileTime modified,long size){
    static Stamp read(Path path){
      try{
        var a=Files.readAttributes(path,BasicFileAttributes.class,LinkOption.NOFOLLOW_LINKS);
        if(!a.isRegularFile())throw new LotRuntime.Transient(null);
        return new Stamp(a.fileKey(),a.creationTime(),a.lastModifiedTime(),a.size());
      }catch(IOException unavailable){throw new LotRuntime.Transient(null);}
    }
  }
  private record Projection(Stamp stamp,String hash,JsonNode document){}
  private final Map<Path,Projection> projections=Collections.synchronizedMap(new LinkedHashMap<>(32,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<Path,Projection> entry){return size()>32;}
  });
  private JsonNode pinnedFile(Path path,String expected){
    var stamp=Stamp.read(path);
    var hit=projections.get(path);
    if(hit!=null && expected.equals(hit.hash) && stamp.equals(hit.stamp))return hit.document.deepCopy();
    var document=load(path);
    if(!stamp.equals(Stamp.read(path)))throw new LotRuntime.Transient(null);
    require(expected.equals(h(document)));
    projections.put(path,new Projection(stamp,expected,document.deepCopy()));
    return document;
  }
  List<Path> commands() throws IOException{
    try(var files=Files.list(directory)){
      return files.filter(p->p.getFileName().toString().matches("[0-9a-f]{64}\\.activation")).sorted().toList();
    }
  }
  JsonNode command(Path path){
    return command(path,load(path));
  }
  private static JsonNode command(Path path,JsonNode command){
    require(path.getFileName().toString().equals(h(command.required("lot")).substring(7)+".activation"));
    if(command.has("renewal"))exactFields(command,"lot","operation","renewal");
    else exactFields(command,"lot");
    return command;
  }
  void confirmCommand(JsonNode command){
    var lot=command.required("lot");
    var grant=run(lot,LotRuntime.READ);
    require(h(command).equals(str(grant,"commandHash")));
    if(!command.has("renewal") && LotFeed.position(lot.required("sequenceNo"))==1){
      journal.control(lot.required("scope"),s->{
        require(!s.has("revoked") && (!s.has("initialLot") || str(s,"initialLot").equals(h(lot))));
        s.put("initialLot",h(lot));
        return null;
      });
    }
  }
  JsonNode preventive(JsonNode scope){
    require(tenant.equals(str(scope,"tenant")));
    var file=directory.resolve(h(scope).substring(7)+".preflight");
    require(Files.exists(file,LinkOption.NOFOLLOW_LINKS));
    var proof=load(file);
    exactFields(without(proof,"extensions"),"scope","withdrawalSequence","expiresAt","attestationExpiresAt","bundleHash","generation",
        "reserved","policyVerified","historyVerified","newPractice","candidateHash","evidenceHash",
        "onboardingClient","gatewayCertificateSha256");
    var until=Instant.parse(str(proof,"expiresAt"));
    require(scope.equals(proof.required("scope")) && proof.path("reserved").booleanValue()
        && proof.path("policyVerified").booleanValue() && proof.path("historyVerified").booleanValue()
        && proof.path("newPractice").booleanValue() && clock.instant().isBefore(until)
        && !until.isAfter(clock.instant().plusSeconds(86400))
        && !Instant.parse(str(proof,"attestationExpiresAt")).isAfter(until)
        && journal.control(scope,s->!s.has("revoked")));
    withdrawals.check(scope,LotFeed.position(proof.required("withdrawalSequence")));
    return proof;
  }
  void preventive(PeriodicPreflight preflight){
    preventive(preflight,()->{});
  }
  void preventive(PeriodicPreflight preflight,Runnable submit){
    var scope=preflight.scope();
    long expected=LotFeed.position(preflight.body().required("withdrawalSequence"));
    journal.control(scope,state->{
      require(tenant.equals(str(scope,"tenant")) && !state.has("revoked"));
      withdrawals.fencedPreflight(scope,expected,()->{
        Instant now=clock.instant();
        if(!now.isBefore(preflight.expiresAt()))throw new LotRuntime.Transient(null);
        require(!preflight.expiresAt().isAfter(now.plusSeconds(86400)));
        submit.run();
      });
      return null;
    });
  }
  Optional<JsonNode> pinned(JsonNode request){
    var lot=request.required("lot");
    var scope=lot.required("scope");
    return journal.control(scope,state->{
      require(!state.has("revoked"));
      var pin=state.path("lotGrants").path(h(lot));
      if(pin.isMissingNode())return Optional.empty();
      require(h(request).equals(str(pin,"request")) && h(lot).equals(str(state,"activeLot")));
      var archive=directory.resolve(h(lot).substring(7)+".grant");
      if(Files.notExists(archive))return Optional.empty();
      var grant=pinnedFile(archive,str(pin,"grant"));
      var pair=obj();
      pair.set("grant",grant);
      pair.putObject("command").set("lot",lot);
      return Optional.of(pair);
    });
  }

  /** The grant fixed for this lot, when its day is over and only the live decisions can give it a validity. */
  Optional<JsonNode> overdue(JsonNode lot){
    var issued=journal.control(lot.required("scope"),state->{
      require(!state.has("revoked"));
      var pin=state.path("lotGrants").path(h(lot));
      var archive=directory.resolve(h(lot).substring(7)+".grant");
      return pin.isMissingNode() || Files.notExists(archive)?null:pinnedFile(archive,str(pin,"grant"));
    });
    return Optional.ofNullable(issued).filter(grant->expired(Instant.parse(str(grant,"expiresAt"))));
  }
  /** Asks both owners. It needs neither the reservation nor the files of the start, which may still be missing. */
  void confirm(JsonNode grant){verified(grant.required("scope"),grant,null);}

  // Pin H durably before either file. Recovery can only finish this same pair.
  JsonNode project(PeriodicPreflight preflight,JsonNode request,JsonNode pair,String fetchScope){
    return project(preflight,request,pair,fetchScope,Runnable::run);
  }
  JsonNode project(PeriodicPreflight preflight,JsonNode request,JsonNode pair,String fetchScope,
                   java.util.function.Consumer<Runnable> fence){
    return project(preflight,preflight,request,pair,fetchScope,fence);
  }
  JsonNode project(PeriodicPreflight preflight,PeriodicPreflight issuer,JsonNode request,JsonNode pair,String fetchScope,
                   java.util.function.Consumer<Runnable> fence){
    preventive(preflight);
    var issued=pair.required("grant");
    var admission=PeriodicAssent.received(preflight,issuer,request,pair,fetchScope,clock.instant());
    var lot=request.required("lot");
    var scope=preflight.scope();
    var previous=journal.read(LotJournal.partition(lot));
    require(!previous.has("lot") || !h(lot).equals(h(previous.required("lot"))));
    if(LotFeed.position(lot.required("sequenceNo"))>1){
      var base=request.required("base");
      require(previous.path("finished").booleanValue() && !previous.has("revoked")
          && checkpointMatches(previous,base));
    }else require(previous.isEmpty());
    var grant=switch(admission){
      case CONFIRM_THEN_PIN -> verified(scope,issued,request,fence);
      case PIN_THEN_RENEW -> {
        // A crash before the archive repeats the same POST. After it, overdue() can ask
        // the owners even if the reservation has expired again. Do not publish the command here.
        fence.accept(()->{
          pin(scope,issued,request,LotFeed.position(issued.required("withdrawalSequence")),MappingWithdrawals.Evidence.HISTORY);
          journal.control(scope,state->{
            require(!state.has("revoked") && h(issued).equals(str(state,"grantHash")));
            archiveGrant(lot,issued);
            return null;
          });
        });
        yield verified(scope,issued,request,fence);
      }
    };
    // Never hold the attempt lock over a GET. A superseded worker cannot activate.
    fence.accept(()->{
      live(grant);
      publish(preflight,preflight,request,pair,grant);
    });
    return grant;
  }

  JsonNode projectCsv(CsvPublication csv,JsonNode request,JsonNode pair,java.util.function.Consumer<Runnable> fence){
    return projectCsv(csv,csv.proof(),request,pair,fence);
  }
  /** @param live the proof valid now, csv.proof() or a renewal of it */
  JsonNode projectCsv(CsvPublication csv,PeriodicPreflight live,JsonNode request,JsonNode pair,
                      java.util.function.Consumer<Runnable> fence){
    var proof=csv.proof();
    preventive(live);
    var grant=csv.received(live,request,pair,clock.instant());
    // The owners confirm an expired grant only once it is pinned. Here it only fixes the lot: run() asks them.
    boolean late=expired(Instant.parse(str(grant,"expiresAt")));
    if(!late)decisions.check(grant);
    // A worker returning from either GET after its lease cannot pin or publish.
    fence.accept(()->{
      preventive(live);
      if(!late && expired(Instant.parse(str(grant,"expiresAt"))))throw new LotRuntime.Transient(null);
      pin(proof.scope(),grant,request,LotFeed.position(grant.required("withdrawalSequence")));
      publish(proof,live,request,pair,pair.required("grant"));
    });
    return grant;
  }

  void preflightFile(PeriodicPreflight proof){preflightFile(proof,()->{});}
  void preflightFile(PeriodicPreflight proof,Runnable authorize){
    journal.control(proof.scope(),state->{
      authorize.run();
      require(!state.has("revoked"));
      var file=directory.resolve(PeriodicPreflight.name(proof.scope()));
      try{
        if(state.has("csvPreflight") && !proof.hash().equals(str(state,"csvPreflight"))){
          var original=PeriodicPreflight.of(load(file));
          require(original.hash().equals(str(state,"csvPreflight")) && original.sameCsvMandate(proof)
              && proof.expiresAt().isAfter(original.expiresAt()));
          // A technical CHECK cannot rewrite the command's original projection.
          return null;
        }
        if(Files.notExists(file))LotJournal.publish(file,canonical(proof.body()));
        require(h(load(file)).equals(proof.hash()));
      }catch(IOException unavailable){throw new IllegalStateException("ING_CSV_PREFLIGHT_UNAVAILABLE");}
      state.put("csvPreflight",proof.hash());
      return null;
    });
  }

  private void archiveGrant(JsonNode lot,JsonNode grant){
    var archive=directory.resolve(h(lot).substring(7)+".grant");
    try{
      if(Files.notExists(archive))LotJournal.publish(archive,canonical(grant));
      pinnedFile(archive,h(grant));
    }catch(IOException unavailable){throw new IllegalStateException("ING_PERIODIC_PROJECTION_UNAVAILABLE");}
  }

  /** @param grant the one of the pair, with the validity that the owners give it now if its own has ended */
  private void publish(PeriodicPreflight preflight,PeriodicPreflight live,JsonNode request,JsonNode pair,JsonNode grant){
    var scope=preflight.scope();
    var lot=request.required("lot");
    require(h(grant).equals(h(pair.required("grant"))));
    journal.control(scope,state->{
      require(!state.has("revoked") && h(grant).equals(str(state,"grantHash")));
      if(expired(live.expiresAt()))throw new LotRuntime.Transient(null);
      withdrawals.fenced(grant,()->{
        var target=directory.resolve(h(scope).substring(7)+".json");
        var activation=directory.resolve(h(lot).substring(7)+".activation");
        try{
          if(grant.has("fileProof")){
            var file=directory.resolve(PeriodicPreflight.name(scope));
            require(preflight.hash().equals(str(state,"csvPreflight")));
            pinnedFile(file,preflight.hash());
          }
          archiveGrant(lot,grant);
          if(!Files.notExists(target)){
            String existing=h(load(target));
            require(existing.equals(h(grant)) || existing.equals(state.path("priorGrant").textValue()));
          }
          if(!Files.notExists(activation))require(h(load(activation)).equals(str(request,"commandHash")));
          LotJournal.publish(target,canonical(grant));
          pinnedFile(target,h(grant));
          if(Files.notExists(activation))LotJournal.publish(activation,canonical(pair.required("command")));
          require(h(command(activation)).equals(str(request,"commandHash")));
        }catch(IOException unavailable){throw new IllegalStateException("ING_PERIODIC_PROJECTION_UNAVAILABLE");}
      });
      return null;
    });
  }

  private static boolean checkpointMatches(JsonNode previous,JsonNode base){
    return h(PeriodicAssent.result(previous.required("lot"),str(previous.required("outcome"),"outcomeHash"))).equals(h(base))
        && LotRuntime.checkpointProof(previous).equals(str(previous.at("/jobs/checkpoint"),"receipt"));
  }

  JsonNode current(JsonNode scope){return current(scope,null);}
  private JsonNode current(JsonNode scope,JsonNode expectedLot){
    require(tenant.equals(str(scope,"tenant")));
    var path=directory.resolve(h(scope).substring(7)+".json");
    var pin=expectedLot==null?null:journal.control(scope,s->
        h(expectedLot).equals(s.path("activeLot").textValue())?str(s,"grantHash"):null);
    var grant=pin==null?load(path):pinnedFile(path,pin);
    if(grant.has("dueAt") || grant.has("base")){
      if(grant.has("fileProof")){
        var lot=grant.required("lot");
        require(scope.equals(grant.required("scope")) && (expectedLot==null || expectedLot.equals(lot))
            && journal.control(scope,s->{
              pinnedFile(directory.resolve(PeriodicPreflight.name(scope)),str(s,"csvPreflight"));
              return h(lot).equals(str(s,"activeLot")) && h(grant).equals(str(s,"grantHash"))
                  && grant.required("publicationId").equals(s.required("expectedPublicationId"));
            }));
      }
      String stem=h(grant.required("lot")).substring(7);
      pinnedFile(directory.resolve(stem+".grant"),h(grant));
      var activation=directory.resolve(stem+".activation");
      command(activation,pinnedFile(activation,str(grant,"commandHash")));
    }
    return verified(scope,grant,null);
  }
  private JsonNode verified(JsonNode scope,JsonNode grant,JsonNode request){
    return verified(scope,grant,request,Runnable::run);
  }
  private JsonNode verified(JsonNode scope,JsonNode grant,JsonNode request,java.util.function.Consumer<Runnable> fence){
    require(scope.equals(grant.required("scope")));
    exactFields(grant.required("events"),"ONBOARDING","AUTHORIZATION");
    var keys=Set.of("scope","expiresAt","newPractice","policyVerified","historyVerified","reserved","generation",
        "bundleHash","candidateHash","evidenceHash","attestationExpiresAt","onboardingClient","gatewayCertificateSha256",
        "events","withdrawalSequence","publicationId","attestationRefs","udpInstalled","lot","capabilities","sourceCapability",
        "lakeCapability","listChanges","scopeId","snapshotGeneration","reviewLots","reviewFields","recovery","fileProof",
        "commandHash","receiptId","base","dueAt","extensions");
    grant.fieldNames().forEachRemaining(k->require(keys.contains(k)));
    long sourceSequence=LotFeed.position(grant.required("withdrawalSequence"));
    withdrawals.check(scope,sourceSequence);
    require(journal.control(scope,state->!state.has("revoked")));
    // A CSV asks here only for a lot already admitted: its first file has its own way in.
    boolean renew=(grant.has("dueAt") || request==null && grant.has("base") && grant.has("fileProof"))
        && expired(Instant.parse(str(grant,"expiresAt")));
    var until=decisions.check(grant,renew);
    var confirmed=renew?new Reissued(grant,until):grant;
    fence.accept(()->pin(scope,confirmed,request,sourceSequence));
    return confirmed;
  }
  private JsonNode pin(JsonNode scope,JsonNode grant,JsonNode request,long sourceSequence){
    return pin(scope,grant,request,sourceSequence,MappingWithdrawals.Evidence.LIVE);
  }
  private JsonNode pin(JsonNode scope,JsonNode grant,JsonNode request,long sourceSequence,MappingWithdrawals.Evidence evidence){
    // Keep an authenticated denial even when its positive predecessor is missing.
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      for(var e:grant.required("events").required(owner)){
        if(e.path("revoked").booleanValue() && scope.equals(e.path("scope"))){
          journal.control(scope,state->{
            new MappingDecisions.CsvDenial(h(e)).record(state);
            return null;
          });
          throw invalid();
        }
      }
    }
    withdrawals.check(scope,sourceSequence,grant,evidence);
    var result=journal.control(scope,state->{
      var history=state.withObject("/events");
      boolean progressed=false;
      for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
        var events=grant.required("events").required(owner);
        require(events.isArray() && !events.isEmpty());
        var saved=history.withArray(owner);
        require(events.size()>=saved.size());
        var ids=new HashSet<String>();
        long version=0;
        for(int i=0;i<events.size();i++){
          var e=events.get(i);
          exactFields(e,"eventId","scope","tenant","sourceId","sequence","version","effectiveAt","revoked");
          require(ids.add(str(e,"eventId")) && scope.equals(e.required("scope"))
              && tenant.equals(str(e,"tenant")) && str(scope,"sourceId").equals(str(e,"sourceId"))
              && LotFeed.position(e.required("sequence"))==i+1
              && LotFeed.position(e.required("version"))>version
              && !Instant.parse(str(e,"effectiveAt")).isAfter(clock.instant())
              && e.path("revoked").isBoolean());
          version=e.path("version").longValue();
          if(i<saved.size())require(h(e).equals(saved.get(i).textValue()));
          else {saved.add(h(e));progressed=true;}
        }
      }
      String hash=h(grant);
      if(grant.has("base") && grant.has("fileProof")){
        var lot=grant.required("lot");
        String lotHash=h(lot);
        if(!state.has("activeLot")){
          require(request!=null && !state.has("grantHash") && !state.has("installed")
              && ("ingestion:"+str(grant,"candidateHash").substring(7)).equals(str(state.required("attestation"),"attestationRef")));
          state.put("activeLot",lotHash).put("expectedPublicationId",uuid(grant,"publicationId"));
          state.withObject("/lotGrants").putObject(lotHash).put("grant",hash).put("request",h(request));
        }
        var pin=state.required("lotGrants").required(lotHash);
        require(lotHash.equals(str(state,"activeLot")) && hash.equals(str(pin,"grant"))
            && (request==null || h(request).equals(str(pin,"request"))));
      }else if(grant.has("dueAt")){
        var lot=grant.required("lot");
        String lotHash=h(lot);
        if(!lotHash.equals(state.path("activeLot").textValue())){
          require(request!=null && !state.withObject("/lotGrants").has(lotHash));
          long sequence=LotFeed.position(lot.required("sequenceNo"));
          require(sequence==state.path("activeSequence").asLong()+1);
          if(sequence>1){
            require(str(request.required("base"),"lotId").equals(str(state,"activeLotId")));
            state.put("priorGrant",str(state,"grantHash"));
          }else require(!state.has("grantHash"));
          state.put("activeLot",lotHash).put("activeSequence",sequence).put("activeLotId",str(lot,"lotId"));
          state.withObject("/lotGrants").putObject(lotHash).put("grant",hash).put("request",h(request));
        }
        var pin=state.required("lotGrants").required(lotHash);
        require(hash.equals(str(pin,"grant")) && (request==null || h(request).equals(str(pin,"request"))));
      }else require(!state.has("activeLot") && !grant.has("receiptId") && !grant.has("base")
          && (progressed || !state.has("grantHash") || hash.equals(str(state,"grantHash"))));
      state.put("grantHash",hash);
      return state.has("revoked")?null:grant;
    });
    require(result!=null);
    withdrawals.check(scope,sourceSequence,grant,evidence);
    return result;
  }
  // Direct scope reads have no worker claim. Lot reads defer the veto to its owner.
  JsonNode valid(JsonNode scope){
    try{return valid(scope,null);}
    catch(MappingDecisions.CsvDenial denial){denial.record(journal,scope);throw denial;}
  }
  private JsonNode valid(JsonNode scope,JsonNode expectedLot){
    var g=current(scope,expectedLot);
    live(g);
    require(g!=null
        && g.path("policyVerified").booleanValue() && g.path("historyVerified").booleanValue()
        && g.path("newPractice").booleanValue() && g.path("reserved").booleanValue());
    return g;
  }
  JsonNode run(JsonNode lot,String capability){
    var g=valid(lot.required("scope"),lot);
    // Both live producers attest H(grant), including U's installation state and these exact bindings.
    require(g.path("udpInstalled").booleanValue() && h(lot).equals(h(g.required("lot")))
        && !uuid(g,"publicationId").equals(new UUID(0,0).toString())
        && str(g.required("attestationRefs"),"INGESTION_RUNTIME").equals("ingestion:"+str(g,"candidateHash").substring(7))
        && !str(g.required("attestationRefs"),"UDP").equals(str(g.required("attestationRefs"),"INGESTION_RUNTIME"))
        && str(lot,"bundleHash").equals(str(g,"bundleHash")));
    capability(g,capability);
    return g;
  }
  static void capability(JsonNode grant,String capability){
    require(has(grant.required("capabilities"),TextNode.valueOf(capability)));
  }
  // Only a live dual decision creates this proof. The deadline is deliberately
  // outside JSON: neither disk nor a replay can mint one or change effect keys.
  static final class Reissued extends ObjectNode {
    final Instant until;
    private Reissued(JsonNode original,Instant until){
      super(JsonNodeFactory.instance);
      original.properties().forEach(e->set(e.getKey(),e.getValue()));
      this.until=until;
    }
  }
  /** The proofs last until the first attestation expires, or as long as the live owners have extended them. */
  static Instant until(JsonNode grant,JsonNode evidence){
    if(grant instanceof Reissued proof)return proof.until;
    return evidence.required("attestations").valueStream().map(a->Instant.parse(str(a,"expiresAt")))
        .min(Comparator.naturalOrder()).orElseThrow();
  }
  boolean expired(Instant until){return !clock.instant().isBefore(until);}
  // Time alone never closes a lot: without a live proof nothing is written, and only the owners can refuse.
  private void unexpired(Instant until){
    if(expired(until))throw new LotRuntime.Transient(null);
  }
  private void live(JsonNode grant){
    if(grant instanceof Reissued proof){
      if(expired(proof.until))throw new LotRuntime.Transient(null);
    }else unexpired(Instant.parse(str(grant,"expiresAt")));
  }

  // The archived pair proves identity only. Recheck before reconciliation,
  // then run() checks again for each capability.
  JsonNode resume(CsvPublication csv,JsonNode request,JsonNode pair,Instant now){
    var original=pair.required("grant");
    if(now.isBefore(Instant.parse(str(original,"expiresAt"))))return csv.validate(request,pair,now);
    require(pair.size()==2 && pair.required("command").size()==1
        && request.required("lot").equals(pair.at("/command/lot"))
        && h(pair.required("command")).equals(str(request,"commandHash"))
        && request.required("commandHash").equals(original.required("commandHash"))
        && request.required("publicationId").equals(original.required("publicationId"))
        && request.required("base").equals(original.required("base")));
    csv.proof().checkCsvGrant(original);
    require(request.equals(csv.request(PeriodicAssent.id(request,"publicationId"),request.required("base"),
        PeriodicAssent.id(request.required("lot"),"lotId"),PeriodicAssent.id(request.required("lot"),"ingestionRunId"))));
    var grant=run(request.required("lot"),LotRuntime.READ);
    require(original.equals(grant) && grant.required("fileProof").equals(csv.binding().required("fileProof")));
    if(!(grant instanceof Reissued))throw new LotRuntime.Transient(null);
    return grant;
  }
  boolean revoked(JsonNode scope){
    return journal.control(scope,state->state.has("revoked")) || withdrawals.withdrawn(scope);
  }
  LotFailure.Reason closure(JsonNode lot,Instant now){
    var scope=lot.required("scope");
    if(revoked(scope))return LotFailure.Reason.REVOKED;
    return journal.control(scope,state->{
      var pin=state.path("lotGrants").path(h(lot));
      return pin.has("consentExpiresAt") && !now.isBefore(Instant.parse(str(pin,"consentExpiresAt")))
          ?LotFailure.Reason.EXPIRED:null;
    });
  }
  /** Before the lot exists only the owners end the mandate. An expired technical proof waits for its renewal. */
  LotFailure.Reason admissionClosure(JsonNode scope){return revoked(scope)?LotFailure.Reason.REVOKED:null;}
  /** The background reads of a CHECK end with its preflight. The next CHECK starts them again. */
  LotFailure.Reason preflightClosure(JsonNode scope,Instant now){
    if(revoked(scope))return LotFailure.Reason.REVOKED;
    var preflight=load(directory.resolve(PeriodicPreflight.name(scope)));
    return now.isBefore(Instant.parse(str(preflight,"expiresAt")))?null:LotFailure.Reason.EXPIRED;
  }
  Instant now(){return clock.instant();}
  void announce(JsonNode scope){decisions.announce(scope);}
  void commit(JsonNode grant,Runnable publish){
    var scope=grant.required("scope");
    journal.control(scope,state->{
      require(!state.has("revoked") && h(grant).equals(str(state,"grantHash")));
      if(!(grant instanceof Reissued))unexpired(Instant.parse(str(state.required("installed"),"expiresAt")));
      withdrawals.fenced(grant,()->{
        live(grant);
        if(grant instanceof Reissued){
          var pin=state.required("lotGrants").required(h(grant.required("lot")));
          if(pin.has("consentExpiresAt") && expired(Instant.parse(str(pin,"consentExpiresAt"))))
            throw new MappingDecisions.ConsentExpired();
        }
        publish.run();
      });
      return null;
    });
  }
  void installed(JsonNode lot,JsonNode g){
    var installed=journal.control(lot.required("scope"),state->{
      require(!state.has("revoked") && h(g).equals(str(state,"grantHash")));
      return state.required("installed");
    });
    String id=uuid(installed,"publicationId");
    live(g);
    if(!(g instanceof Reissued))unexpired(Instant.parse(str(installed,"expiresAt")));
    require((!g.has("publicationId") || id.equals(str(g,"publicationId")))
        && installed.required("attestationRefs").equals(g.required("attestationRefs"))
        && str(installed,"candidateHash").equals(str(g,"candidateHash")));
  }
  static void service(JsonNode scope,JsonNode grant,String tenant,String client,Set<String> scopes,
                      String certificate,String expected){
    if(!scope.equals(grant.path("scope")) || !tenant.equals(str(scope,"tenant"))
        || !str(grant,"onboardingClient").equals(client) || !scopes.equals(Set.of(expected))
        || !str(grant,"gatewayCertificateSha256").equals(certificate))throw new SecurityException();
  }
  private static void exactFields(JsonNode node,String... names){
    require(node.isObject() && node.size()==names.length);
    for(String name:names)require(node.hasNonNull(name));
  }
  private static String uuid(JsonNode node,String key){
    String id=str(node,key);
    require(UUID.fromString(id).toString().equals(id));
    return id;
  }
  static MappingPlan.Archive candidateArchive(JsonNode candidate,JsonNode grant){
    return candidateArchive(candidate,grant,false);
  }
  static MappingPlan.Archive candidateArchive(JsonNode candidate,JsonNode grant,boolean versions){
    if("CSV".equals(candidate.at("/mapping/source/mode").textValue())){
      exactFields(candidate,"publication","mapping","evidence","asset");
      if(versions && candidate.path("asset").has("version"))CsvVersion.verify(candidate,grant);
      else verifyAsset(candidate);
    }else exactFields(candidate,"publication","mapping","evidence");
    var doc=candidate.required("evidence");
    require(!doc.has("attestations"));
    if(candidate.path("mapping").has("openLinksV1") || doc.path("thsApproval").has("openLinksV1")){
      try{
        var archive=archive(doc,grant);
        require(archive.openLinks() && candidate.at("/mapping/openLinksV1").booleanValue());
        return archive;
      }catch(IllegalArgumentException invalid){
        throw new MappingAccess.InvalidChoice();
      }
    }
    return archive(doc,grant);
  }
  private static final Set<String> CSV_CODES=Set.of("!COLUMN_COUNT","!HEADER_REPEATED","!NOT_A_RECORD",
      "!NO_GROUP","!KEY_MISSING","!KEY_REPEATED","!NODE_KEY_MISSING","!IDENTICAL_COPY");
  static boolean csvCode(String value){return CSV_CODES.contains(value);}
  static boolean unreadable(String value){return "!COLUMN_COUNT".equals(value) || "!HEADER_REPEATED".equals(value);}

  private static void verifyAsset(JsonNode candidate){
    var asset=candidate.required("asset");
    exactFields(asset,"fileHash","unitProfileRef","rowHashes","rowGroups");
    var source=candidate.at("/evidence/model/source");
    var hashes=asset.required("rowHashes");
    var groups=asset.required("rowGroups");
    var count=source.at("/observed/rowCount");
    // The number admitted here is a setting, applied by the CHECK. This is the end of what a lot can carry.
    require("CSV".equals(str(source,"mode")) && hashes.isArray() && hashes.size()<=LotBulkSettings.MAX_ROWS
        && count.isIntegralNumber() && hashes.size()==count.longValue()
        && groups.isArray() && groups.size()==hashes.size()
        && asset.required("unitProfileRef").equals(source.required("unitProfileRef"))
        && asset.required("unitProfileRef").equals(candidate.at("/mapping/source/unitProfileRef"))
        && asset.required("fileHash").equals(source.at("/observed/fileHash"))
        && SHA256.matcher(str(asset,"fileHash")).matches());
    var ids=new HashSet<String>();
    for(var group:candidate.at("/mapping/groups")){
      String id=str(group,"id");
      require(!id.startsWith("!") && !group.path("reason").asText().startsWith("!") && ids.add(id));
    }
    for(var id:groups)require(id.isTextual() && (ids.contains(id.textValue()) || csvCode(id.textValue())));
    for(var hash:hashes)require(hash.isTextual() && SHA256.matcher(hash.textValue()).matches());
  }
  // Runtime evidence does not repeat the owner's row proof. Keep it out of the
  // frequently read scope record and bind it to the full CHECK digest.
  private static JsonNode assetKey(String hash){return arr().add("csv-asset").add(hash);}
  // After owner.verify, the installed publication pins the CHECK for this file, also on restart.
  static JsonNode installedAsset(LotJournal journal,JsonNode lotState){
    String hash=journal.control(lotState.at("/lot/scope"),state->{
      require(!state.has("revoked") && (!lotState.has("csvGrantHash")
          || lotState.required("csvGrantHash").equals(state.required("grantHash"))));
      return str(state.required("installed"),"candidateHash");
    });
    return journal.control(assetKey(hash),CsvLists::expand);
  }
  JsonNode deliveryAsset(String hash){return journal.control(assetKey(hash),CsvLists::expand);}
  JsonNode checkedAsset(String hash){
    return journal.control(assetKey(hash),state->state.required("asset"));
  }
  /** What was derived from the local CHECK copy holds only while nobody writes that copy again. */
  LotLog.Stamp assetStamp(JsonNode grant){return journal.stamp(assetKey(str(grant,"candidateHash")));}
  // Reassemble the exact CHECK locally. Resuming a delivery must not fetch a new plan.
  JsonNode checkedLocalCsv(JsonNode grant,JsonNode bundle){
    String hash=str(grant,"candidateHash");
    var candidate=journal.control(assetKey(hash),state->{
      var c=obj();
      c.set("asset",state.required("asset"));
      c.set("evidence",state.required("evidence"));
      c.set("publication",state.required("publication"));
      return c;
    });
    candidate.set("mapping",bundle);
    CsvLocalKey.matches(hash.equals(h(candidate)));
    return candidate;
  }
  static MappingPlan.Archive archive(JsonNode doc,JsonNode grant){
    require(doc.isObject() && (!doc.has("attestations") || doc.path("attestations").isArray()));
    var original=without(doc,"attestations");
    if(CodelistIndexCache.present(doc.at("/model/plan/leaves"))){
      String profile=CodelistV2Exchange.profile(doc.at("/model/plan/leaves"));
      require(arr().add(profile).equals(grant.path("extensions"))
          && grant.required("extensions").equals(doc.required("extensions")));
    }else require(!doc.has("extensions"));
    exactFields(without(original,"extensions"),"contracts","scope","bundleHash","onboardingVersionId","configRevision","configurationHash",
        "generation","authorityPolicyRef","changeRepresentationProfile","sourceSchemaRef","model","manifest",
        "receiptRef","thsApproval","nativeDecision");
    require(JSON.valueToTree(MappingPlan.PROFILE).equals(doc.path("contracts"))
        && grant.required("scope").equals(doc.required("scope"))
        && str(grant,"bundleHash").equals(str(doc,"bundleHash"))
        && str(grant,"generation").equals(str(doc,"generation"))
        && str(grant,"evidenceHash").equals(h(original)));
    var ths=doc.required("thsApproval");
    var decision=doc.required("nativeDecision");
    exactFields(decision,"decisionId","decision","challengeId","onboardingVersionId","configRevision","configurationHash");
    String nativeId=uuid(decision,"decisionId");
    uuid(decision,"challengeId");
    require("APPROVE".equals(str(decision,"decision")));
    for(String k:List.of("configurationHash","configRevision","onboardingVersionId"))
      require(doc.required(k).equals(decision.required(k)));
    String receipt=str(doc,"receiptRef");
    String thsId=uuid(ths,"decisionId");
    require("THS".equals(str(ths,"channel")) && receipt.equals("ths:row-model:"+thsId)
        && receipt.equals(str(ths,"receiptRef")) && receipt.equals(doc.at("/model/result/approval/receiptRef").textValue()));
    switch(str(doc.at("/model/source"),"mode")){
      case "CSV" -> {
        require(ths.isObject());
        exactFields(without(ths,"openLinksV1"),"channel","decisionId","configurationHash","receiptRef");
        require(!ths.has("openLinksV1") || ths.path("openLinksV1").booleanValue());
        require(thsId.equals(nativeId) && str(ths,"configurationHash").equals(str(doc,"configurationHash")));
      }
      case "SCHEMA" -> {
        // Onboarding approves the row model separately, before the native publication.
        exactFields(ths,"channel","decisionId","version","configurationHash","receiptRef");
        var version=ths.required("version");
        require(version.canConvertToInt() && LotFeed.position(version)>0
            && str(ths,"configurationHash").matches("sha256:[0-9a-f]{64}"));
      }
      default -> throw invalid();
    }
    return new MappingPlan.Archive(MappingPlan.PROFILE,doc.required("model"),doc.required("manifest"),
        doc.required("scope"),str(doc,"bundleHash"),receipt,str(doc,"generation"),
        str(doc,"onboardingVersionId"),LotFeed.position(doc.required("configRevision")),str(doc,"configurationHash"),
        str(doc,"sourceSchemaRef"),str(doc,"authorityPolicyRef"),str(doc,"changeRepresentationProfile"),
        ths.has("openLinksV1"));
  }
  JsonNode attest(JsonNode candidate,JsonNode grant){
    return attest(candidate,grant,false);
  }
  JsonNode attest(JsonNode candidate,JsonNode grant,boolean csv){return attest(candidate,grant,csv,()->{});}
  JsonNode attestPeriodic(JsonNode candidate,PeriodicPreflight proof){
    return attest(candidate,proof.body(),false,()->{},true);
  }
  JsonNode attest(JsonNode candidate,JsonNode grant,boolean csv,Runnable authorize){
    return attest(candidate,grant,csv,authorize,false);
  }
  private JsonNode attest(JsonNode candidate,JsonNode grant,boolean csv,Runnable authorize,boolean periodic){
    return attest(candidate,grant,csv,authorize,periodic,null);
  }
  JsonNode attestVersion(JsonNode candidate,JsonNode grant,Runnable authorize,JsonNode lists){
    CsvLists.counts(candidate,lists);
    return attest(candidate,grant,true,authorize,false,lists);
  }
  private JsonNode attest(JsonNode candidate,JsonNode grant,boolean csv,Runnable authorize,boolean periodic,JsonNode lists){
    String hash=h(candidate);
    require(hash.equals(str(grant,"candidateHash")));
    var doc=candidate.required("evidence");
    boolean exchange=ExchangeScope.active() && doc.has("extensions");
    var a=obj().put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+hash.substring(7))
        .put("compatible",true).put("expiresAt",str(grant,"attestationExpiresAt"));
    if(exchange)a.set("extensions",doc.required("extensions"));
    require(clock.instant().isBefore(Instant.parse(str(a,"expiresAt"))));
    for(String k:List.of("configurationHash","configRevision","bundleHash"))a.set(k,doc.required(k));
    if(CodelistV2Exchange.selected(doc))CodelistV2Exchange.validate("checkINGESTION_RUNTIME",a);
    else if(exchange)CodelistExchange.response("CHECK_I",200,a);
    return journal.control(doc.required("scope"),s->{
      authorize.run();
      require(!s.has("revoked"));
      if(s.has("attestation") && !a.equals(s.required("attestation"))){
        var prior=s.has("csvRenewal")?s.required("csvRenewal"):s.required("attestation");
        // An authenticated periodic replacement already holds the SQL generation lock.
        require(without(a,"expiresAt").equals(without(prior,"expiresAt"))
            && (periodic || (csv || !clock.instant().isBefore(Instant.parse(str(prior,"expiresAt"))))
                && !Instant.parse(str(a,"expiresAt")).isBefore(Instant.parse(str(prior,"expiresAt")))));
        if(!csv){
          s.withArray("previousAttestations").add(prior);
          s.set("attestation",a);
        }else s.set("csvRenewal",a);
      }
      if(grant.has("publicationId")){
        String id=uuid(grant,"publicationId");
        require(!s.has("expectedPublicationId") || id.equals(str(s,"expectedPublicationId")));
        require(!s.has("installed") || id.equals(str(s.required("installed"),"publicationId")));
        s.put("expectedPublicationId",id);
      }
      if(candidate.has("asset"))journal.control(assetKey(hash),state->{
        authorize.run();
        var asset=candidate.required("asset");
        require(!state.has("asset") || asset.equals(state.required("asset")));
        require(asset.has("version")==(lists!=null));
        state.set("asset",asset);
        if(lists!=null){
          require(!state.has("lists") || lists.equals(state.required("lists")));
          state.set("lists",lists);
          CsvLists.expand(state);
        }
        if(lists!=null || CsvLocalKey.present(candidate.at("/mapping/include"))){
          state.set("evidence",doc);
          state.set("publication",candidate.required("publication"));
        }
        return null;
      });
      if(!s.has("attestation"))s.set("attestation",a);
      return a;
    });
  }
  void verify(JsonNode doc,JsonNode grant,UUID publicationId){
    require(!grant.has("publicationId") || publicationId.toString().equals(str(grant,"publicationId")));
    boolean reissued=grant instanceof Reissued;
    if(reissued && journal.control(grant.required("scope"),s->s.has("installed"))){
      // resolve() already rehashed the complete candidate and checked active publication.
      installed(grant.required("lot"),grant);
      return;
    }
    var until=verifyAttestations(doc,str(grant,"candidateHash"),grant.required("attestationRefs"),publicationId,null,reissued);
    if(grant.has("base") && !reissued && !PeriodicAttempt.historical(grant))
      require(!Instant.parse(str(grant,"expiresAt")).isAfter(until));
  }
  Instant verifyPeriodicAttestations(JsonNode doc,PeriodicPreflight preflight){
    var refs=obj();
    var list=doc.required("attestations");
    require(list.isArray() && list.size()==2);
    for(var attestation:list)refs.set(str(attestation,"consumer"),attestation.required("attestationRef"));
    String udp=uuid(refs,"UDP");
    require(!new UUID(0,0).toString().equals(udp));
    return verifyAttestations(doc,str(preflight.body(),"candidateHash"),refs,null,preflight.expiresAt(),false);
  }
  /**
   * The published evidence keeps the attestations of the approval. A repeated CHECK on
   * the same candidate supplies the current validity even during an early replacement.
   */
  private Optional<Instant> extended(JsonNode doc){
    return journal.control(doc.required("scope"),s->{
      if(!s.has("previousAttestations"))return Optional.empty();
      var local=s.required("attestation");
      var list=doc.required("attestations");
      return !has(list,local) && s.required("previousAttestations").valueStream().anyMatch(a->has(list,a)
          && without(a,"expiresAt").equals(without(local,"expiresAt")))
          ?Optional.of(Instant.parse(str(local,"expiresAt"))):Optional.empty();
    });
  }
  // A renewed CHECK gives the same attestation with a later expiry.
  private static boolean renewed(JsonNode list,JsonNode first,JsonNode renewal,boolean reissued){
    if(!reissued)return renewal!=null && has(list,renewal);
    return list.valueStream().anyMatch(a->without(a,"expiresAt").equals(without(first,"expiresAt")));
  }
  /** @param reissued the live decisions replace the validity of the attestations, not their content */
  private Instant verifyAttestations(JsonNode doc,String candidateHash,JsonNode refs,UUID publicationId,Instant expiryLimit,
                                     boolean reissued){
    boolean exchange=ExchangeScope.active() && doc.has("extensions");
    if(CodelistV2Exchange.selected(doc))require(exchange);
    boolean csv="CSV".equals(doc.at("/model/source/mode").textValue());
    var list=doc.required("attestations");
    exactFields(refs,"INGESTION_RUNTIME","UDP");
    require(list.isArray() && list.size()==2);
    var consumers=new HashSet<String>();
    Instant until=Instant.MAX;
    var extended=csv?Optional.<Instant>empty():extended(doc);
    for(var a:list){
      var expiry=Instant.parse(str(a,"expiresAt"));
      expiry=extended.orElse(expiry);
      require(a.size()==(exchange?8:7) && (!exchange || a.path("extensions").equals(doc.path("extensions"))) && a.path("compatible").booleanValue() && consumers.add(str(a,"consumer"))
          && str(a,"attestationRef").equals(str(refs,str(a,"consumer")))
          && (expiryLimit==null || !expiry.isAfter(expiryLimit)));
      if(expiry.isBefore(until))until=expiry;
      for(String k:List.of("configurationHash","configRevision","bundleHash"))require(doc.required(k).equals(a.required(k)));
    }
    require(consumers.equals(Set.of("INGESTION_RUNTIME","UDP")));
    if(!reissued && expired(until))throw new LotRuntime.Transient(null);
    var record=obj().put("expiresAt",until.toString()).put("candidateHash",candidateHash);
    if(publicationId!=null)record.put("publicationId",publicationId.toString());
    record.set("attestationRefs",refs);
    journal.control(doc.required("scope"),s->{
      // The publication UUID is outside H(candidate). Bind it once under the
      // same lock as the local attestation check, including across restarts.
      var local=s.required("attestation");
      require(!s.has("revoked") && (has(list,local) || extended.isPresent() || csv && renewed(list,local,s.get("csvRenewal"),reissued))
          && str(local,"attestationRef").equals("ingestion:"+candidateHash.substring(7))
          && !str(local,"attestationRef").equals(str(refs,"UDP")));
      // Slot preparation precedes the grant. A renewed CHECK may extend the validity
      // of the installed pair, never replace either consumer's identity.
      if(expiryLimit!=null && s.has("installed")){
        var prior=s.required("installed");
        require(prior.required("attestationRefs").equals(refs) && str(prior,"candidateHash").equals(candidateHash));
      }
      if(publicationId!=null){
        if("SCHEMA".equals(doc.at("/model/source/mode").textValue()) && s.has("installed")
            && !record.equals(s.required("installed"))){
          var prior=s.required("installed");
          require((extended.isPresent() || PeriodicAttempt.generation()!=null
              || !clock.instant().isBefore(Instant.parse(str(prior,"expiresAt"))))
              && without(record,"expiresAt").equals(without(prior,"expiresAt"))
              && s.has("previousAttestations"));
          s.withArray("previousInstallations").add(prior);
          s.remove("installed");
        }
        require((!s.has("expectedPublicationId") || publicationId.toString().equals(str(s,"expectedPublicationId")))
            && (!s.has("installed") || record.equals(s.required("installed"))));
        s.set("installed",record);
      }
      return null;
    });
    return until;
  }
}
