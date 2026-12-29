package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;
import static it.comune.trieste.ouf.ingestion.PeriodicAssentTest.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;

/** Synthetic owners. The PostgreSQL fixture supplies transactional repositories instead of file stand-ins. */
final class PeriodicWorkerFixture {
  static final class Crash extends Error {}
  final Path dir;
  final LotJournal store;
  final JsonNode first=data("assent").required("first");
  final JsonNode request,lot,scope,dbKey;
  final UUID run;
  final String key,tenant;
  final ObjectNode grant=first.required("grant").deepCopy();
  final PeriodicPreflight proof;
  final MappingPlan plan;
  boolean crashAfterFiles, loseStart, loseCheckpoint, loseAck, drift, offline, veto, unreadable;
  boolean databaseDown, staleDiscovery, rollbackCheckpoint, loseClose;
  long startLatency,checkpointLatency,elapsed;
  final Clock clock=new Clock(){
    public ZoneId getZone(){return ZoneOffset.UTC;}
    public Clock withZone(ZoneId zone){return Clock.offset(Clock.system(zone),Duration.ofSeconds(elapsed));}
    public Instant instant(){return Instant.now().plusSeconds(elapsed);}
  };
  int reads, grants, receipts, selections, slotReads, grantStatus;
  boolean excludedItem;

  static void excludeSecond(MappingPlan plan){
    var groups=((ObjectNode)plan.bundle).withArray("groups");
    ((ObjectNode)groups.get(0)).putArray("when").addObject().put("field","/sigla").putArray("in").add("M01");
    groups.addObject().put("id","skip").put("action","EXCLUDE").put("reason","out of scope")
        .putArray("when").addObject().put("field","/sigla").putArray("in").add("M02");
  }

  PeriodicWorkerFixture(Path dir){
    this(dir,((ObjectNode)data("assent").at("/first/request")).put("dueAt",
        Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS).minusSeconds(60).toString()),freshProof(),null);
  }
  private static PeriodicPreflight freshProof(){
    var body=(ObjectNode)data("preflight").required("P");
    String until=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS).plusSeconds(21600).toString();
    return PeriodicPreflight.of(body.put("expiresAt",until).put("attestationExpiresAt",until));
  }
  PeriodicWorkerFixture(Path dir,JsonNode request,PeriodicPreflight proof,ExecutionBundle execution){
    this.dir=dir;
    this.request=request;
    this.proof=proof;
    lot=request.required("lot");
    scope=lot.required("scope");
    run=id(lot,"ingestionRunId");
    key=LotJournal.partition(lot);
    tenant=str(scope,"tenant");
    dbKey=arr().add("synthetic-db").add(h(request));
    store=new LotJournal(dir,2000000);
    var now=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    request.properties().forEach(e->grant.set(e.getKey(),e.getValue()));
    proof.body().properties().forEach(e->grant.set(e.getKey(),e.getValue()));
    grant.put("expiresAt",proof.expiresAt().minusSeconds(60).toString());
    for(var stream:grant.required("events")){
      var event=(ObjectNode)stream.get(0);
      event.put("effectiveAt",now.minusSeconds(1).toString()).put("sourceId",str(scope,"sourceId")).set("scope",scope);
    }
    var sample=fixture("esempi/bundle-attesa");
    plan=new MappingPlan(sample,archive("attesa",sample),execution);
    var bundle=(ObjectNode)plan.bundle;
    bundle.set("scope",scope);
    bundle.set("bundleHash",lot.required("bundleHash"));
    bundle.withObject("/model").set("revision",lot.required("revision"));
    store.control(dbKey,s->s.put("state","PREFLIGHT"));
  }
  ObjectNode db(){return store.control(dbKey,ObjectNode::deepCopy);}
  ObjectNode journal(){return store.read(key);}
  JsonNode control(String stage){return arr().add(stage).add(h(request));}
  // All restarted workers share the simulated timeline. Leave persisted budgets intact.
  private void advanceToDue(JsonNode job){
    elapsed+=Math.max(0,job.required("due").asLong()-clock.instant().getEpochSecond());
  }
  void elapse(String stage){
    advanceToDue(store.control(control(stage),ObjectNode::deepCopy));
  }
  void retryJob(String job){
    advanceToDue(journal().at("/jobs/"+job));
  }
  static RuntimeException disconnected(){
    return new IllegalStateException(new java.sql.SQLTransientConnectionException("synthetic","08006",new java.net.SocketTimeoutException()));
  }
  final class Runs extends PeriodicRunRepository {
    Runs(){super(null);}
    @Override Optional<JsonNode> next(PeriodicProfile.Source source,boolean closeOnly){
      check(source.matches(scope));
      selections++;
      if(databaseDown)throw disconnected();
      return db().has("reconciled") || closeOnly && !db().has("checkpoint")?Optional.empty():Optional.of(request);
    }
    @Override boolean reconciled(JsonNode req,String digest,String outcome){
      if(databaseDown)throw disconnected();
      check(request.equals(req) && digest.equals(str(db(),"proof")) && outcome.equals(str(db(),"outcome")));
      return db().has("reconciled");
    }
    @Override Slot read(UUID id){
      slotReads++;
      if(databaseDown)throw disconnected();
      check(run.equals(id));
      PeriodicRunRepository.requireReady(!offline,!staleDiscovery,offline?OffsetDateTime.now().plusHours(2):null);
      var state=db();
      return new Slot(request,str(state,"state"),proof,state.path("outcome").textValue(),
          state.path("checkpoint").textValue(),0,null);
    }
    @Override public void requesting(Slot expected){check(expected.equals(read(run)));}
    @Override public void current(Slot expected,Runnable action){
      check(expected.preflightHash().equals(read(run).preflightHash()));
      action.run();
    }
    @Override public void start(JsonNode g){
      check(grant.equals(g));
      store.control(dbKey,s->{
        if("PREFLIGHT".equals(str(s,"state")))s.put("state","RUNNING").put("starts",s.path("starts").asInt()+1);
        return null;
      });
      elapsed+=startLatency;
      if(loseStart){loseStart=false;throw PeriodicWorkerFixture.disconnected();}
    }
    @Override void active(JsonNode g,boolean replay){
      check(grant.equals(g));
      var slot=read(run);
      require("RUNNING".equals(slot.state()) || replay && slot.complete());
    }
    @Override void prove(Slot slot,JsonNode g,String digest){
      if(unreadable)throw PeriodicWorkerFixture.disconnected();
      require(grant.equals(g) && slot.equals(read(run)) && slot.complete() && digest.equals(str(db(),"proof")));
    }
    @Override public void reconcile(JsonNode g,String digest,String outcome,JsonNode receipt){
      prove(read(run),g,digest);
      check(outcome.equals(str(db(),"outcome")) && receipt.equals(db().required("accepted")));
      store.control(dbKey,s->s.put("reconciled",true));
      if(loseClose){loseClose=false;throw disconnected();}
    }
  }
  final class Cursors extends VerticalCursorRepository {
    boolean previousLeaseLive;
    Cursors(){super(null,null,null,JSON,null);}
    @Override public Lease claimLot(JsonNode l,JsonNode g,ExecutionBundle b,String w,Lease prior){
      check(lot.equals(l) && grant.equals(g) && !db().has("checkpoint"));
      if(prior==null && previousLeaseLive)throw new LotRuntime.Transient(null);
      return new Lease(id(g,"scopeId"),tenant,1,new RunExecutionRepository.Claim(run,"default",Map.of(),1,w));
    }
    @Override boolean liveLot(Lease l){return true;}
    @Override void requireNewSnapshot(Lease l,String id){check("snapshot-1".equals(id) && !db().has("checkpoint"));}
    @Override public State state(Lease l){return new State(0,0,null,null,null,null,null,null,false);}
    @Override boolean recordedLot(JsonNode l){check(lot.equals(l));return db().has("checkpoint");}
    @Override public void commitLot(JsonNode state,JsonNode g,ExecutionBundle b,String digest,Lease lease){
      check(grant.equals(g) && digest.equals(LotRuntime.checkpointProof(state)));
      if(rollbackCheckpoint){rollbackCheckpoint=false;throw disconnected();}
      store.control(dbKey,s->{
        if(s.has("checkpoint")){
          require(lease==null && digest.equals(str(s,"proof")));
        }else{
          check(lease!=null && run.equals(lease.claim().runId()));
          s.put("state","SUCCEEDED").put("proof",digest).put("outcome",str(state.required("outcome"),"outcomeHash"))
              .put("checkpoint","api-position:"+id(g,"scopeId")+"/1").put("commits",s.path("commits").asInt()+1);
        }
        return null;
      });
      elapsed+=checkpointLatency;
      if(loseCheckpoint){loseCheckpoint=false;throw PeriodicWorkerFixture.disconnected();}
    }
  }

  void poll(boolean enabled)throws Exception{
    worker(enabled,new Runs(),new Cursors()).poll();
  }

  MappingWorker worker(boolean enabled,PeriodicRunRepository runs,VerticalCursorRepository cursors)throws Exception{
    var gateway=new PublicationGatewayClient(JSON,"https://gateway.invalid",dir.toString(),tenant){
      @Override JsonNode grant(JsonNode req,LotCredentials c){
        check(enabled && request.equals(req));
        grants++;
        if(grantStatus!=0){
          check(ExchangeScope.active());
          throw CodelistExchange.failure(grantStatus,List.of(),"ING_ACTIVATION_GATEWAY_"+grantStatus);
        }
        var pair=obj();
        pair.set("grant",grant);
        pair.putObject("command").set("lot",lot);
        return pair;
      }
      @Override JsonNode mappingDocument(String path,LotCredentials c,String capability,String lotState){
        boolean onboarding=path.contains("/onboarding/");
        var answer=(ObjectNode)first.required(onboarding?"O":"A").deepCopy();
        answer.set("scope",scope);
        return answer.put("grantHash",h(grant)).put("allowed",!veto).put("expiresAt",str(grant,"expiresAt"))
            .put("effectiveAt",str(grant.at("/events/ONBOARDING/0"),"effectiveAt"));
      }
      @Override JsonNode lotHead(JsonNode s,LotCredentials c){
        return PeriodicAssent.result(lot,str(journal().required("outcome"),"outcomeHash"));
      }
      @Override void receipt(String source,JsonNode receipt,LotCredentials c){
        check(source.equals(str(scope,"sourceId")) && id(receipt,"runId").equals(run));
        receipts++;
        store.control(dbKey,s->{
          if(s.has("accepted"))check(s.required("accepted").equals(receipt));
          else s.set("accepted",receipt);
          return null;
        });
        if(loseAck){loseAck=false;throw new LotRuntime.Transient(null);}
      }
    };
    var execution=new ExecutionGatewayClient(JSON,null,"https://gateway.invalid",dir.toString()){
      @Override JsonNode postLot(String route,JsonNode doc,String hash,LotCredentials c,String file){
        check(enabled && doc.required("lot").equals(lot) && str(doc,"outcomeHash").equals(hash));
        return obj().put("outcomeHash",hash).put("receiptRef","receipt:"+route).put("duplicate",false);
      }
    };
    var installation=new MappingInstallation(gateway,execution,dir.toString(),2000000,dir.toString(),dir.toString(),
        digest(new byte[]{1}),"",tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",true){
      @Override public MappingPlan verify(JsonNode l){
        check(lot.equals(l) && enabled);
        if(crashAfterFiles){crashAfterFiles=false;throw new Crash();}
        store.control(scope,s->{
          var installed=s.putObject("installed");
          for(String field:List.of("publicationId","attestationRefs","candidateHash","expiresAt"))
            installed.set(field,grant.required(field));
          return null;
        });
        return plan;
      }
      @Override public LotRuntime.Page page(JsonNode l,MappingPlan p,String cursor,LotRuntime.Dispatch dispatch){
        check(enabled && lot.equals(l));
        reads++;
        var pos=MappingExchange.position(p,l);
        var header=pos.withObject("/snapshot");
        header.set("generation",request.required("snapshotGeneration"));
        header.put("snapshotId","snapshot-"+request.path("snapshotGeneration").asLong()).set("scopeId",request.required("scopeId"));
        if(p.execution!=null){
          var profile=VerticalSourceAdapter.profile(p.execution);
          pos.withObject("/snapshot").put("epoch",profile.epoch()).put("collection",profile.collection())
              .put("schemaVersion",profile.version()).put("fieldsSha256",profile.fields()).put("revisionFromTime",profile.revisionFromTime());
          pos.putObject("resume").set("snapshotAt",pos.at("/snapshot/snapshotAt"));
        }
        if(excludedItem){
          byte[] raw=MappingExchange.item(fixture("lotto-sintetico").at("/records/1"),1);
          return new LotRuntime.Page(List.of(new LotRuntime.Input(raw,str(p.source,"schemaHash"),true,Map.of())),null,true,pos);
        }
        return new LotRuntime.Page(drift?List.of(new LotRuntime.Input(new byte[0],"changed",true,Map.of())):
            List.of(),null,true,pos);
      }
    };
    if(proof.body().has("extensions"))installation.codelists=new CodelistIndexCache(null,true);
    var profile=new PeriodicProfile(tenant,obj().set(str(scope,"sourceId"),obj().put("typeCode",str(scope,"typeCode"))
        .put("collection","synthetic").put("bindingRef","gateway://sources/synthetic")).toString());
    var reservations=new PeriodicReservationRepository(null){
      @Override PeriodicPreflight read(JsonNode s,boolean checked){check(scope.equals(s));return proof;}
    };
    var identity=new MappingServiceIdentity(null,str(grant,"onboardingClient"),"synthetic-auth",
        str(grant,"gatewayCertificateSha256"),tenant);
    installation.configurePeriodic(profile,reservations,identity,runs,"test.fetch",enabled,true,true);
    if(!store.control(scope,s->s.has("activeLot")))controls(installation.authority,grant,proof.expiresAt());
    return new MappingWorker(installation,execution,cursors,true,clock);
  }

  void throughCheckpoint()throws Exception{
    for(int i=0;i<10 && !db().has("checkpoint");i++)poll(true);
    check(db().has("checkpoint") && reads==1 && grants==1);
  }
}
