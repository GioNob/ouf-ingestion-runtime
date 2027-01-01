package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.lang.ref.SoftReference;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.enabled","ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
class MappingInstallation implements MappingWorker.Installation,org.springframework.web.context.ServletContextAware {
  private static final UUID UNPUBLISHED=new UUID(0,0);
  private final PublicationGatewayClient publications;
  // Share the fetch and what derives from its content alone, never the caller's validation.
  private static final class Documents {
    final JsonNode evidence,publication,mapping;
    final PublishedActivation frozen;
    private volatile Compiled compiled;
    Documents(JsonNode evidence,JsonNode publication,JsonNode mapping,PublishedActivation frozen){
      this.evidence=evidence;this.publication=publication;this.mapping=mapping;this.frozen=frozen;
    }
  }
  // The approved version is immutable: its candidate is digested and compiled once for each approval and option,
  // and again if the local CHECK copy of a CSV is written again.
  // A plan holds the resolvers of its codelists: it leaves when memory is needed, and is compiled again.
  private record Compiled(String approval,LotLog.Stamp asset,MappingPlan.Archive archive,SoftReference<MappingPlan> plan){}
  private String approval(JsonNode grant){
    return h(arr().add(h(grant)).add(csvLocalKeyEnabled).add(linksChoice));
  }
  private final Map<String,CompletableFuture<Documents>> documents=Collections.synchronizedMap(new LinkedHashMap<>(8,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<String,CompletableFuture<Documents>> entry){return size()>8;}
  });
  /**
   * The proofs of a CSV run, asked once for each approved version and until their attestation expires.
   * They are no permission: before every block the owners confirm again, and Onboarding resolves again the
   * publication that a withdrawal, a disabled source or a revoked reader takes away. A refusal drops them.
   */
  private record Proofs(String document,Instant until){}
  private final Map<String,Proofs> proofs=Collections.synchronizedMap(new LinkedHashMap<>(8,.75f,true){
    protected boolean removeEldestEntry(Map.Entry<String,Proofs> entry){return size()>8;}
  });
  private final ExecutionGatewayClient gateway;
  final LotJournal journal;
  final MappingAuthority authority;
  final LotCredentials credentials;
  private final boolean vertical;
  private final String checksums;
  private PeriodicProfile periodicProfile=PeriodicProfile.empty();
  private List<PeriodicProfile.Source> periodicSources=List.of();
  private PeriodicReservationRepository reservations;
  private MappingServiceIdentity periodicIdentity;
  private boolean periodicEnabled;
  private boolean periodicConfigured;
  private String fetchScope="";
  private PeriodicRunRepository periodicRuns;
  private String csvPartition;
  private LotCredentials csvCredentials;
  private final String tenant;
  private jakarta.servlet.ServletContext context;
  @Override public void setServletContext(jakarta.servlet.ServletContext context){this.context=context;}
  Runnable csvReader(){return csvCredentials.reader();}
  PeriodicReservationRepository reservations(){return reservations;}
  private boolean executionReady;
  @Value("${ouf.ingestion.mapping-bundle.csv-local-key-enabled:false}")
  boolean csvLocalKeyEnabled;
  @Value("${ouf.ingestion.mapping-bundle.csv-version-enabled:false}")
  boolean csvVersionEnabled;
  @Value("${ouf.ingestion.mapping-bundle.links-choice:false}")
  boolean linksChoice;
  @Autowired(required=false) CodelistIndexCache codelists;
  @Autowired(required=false) LotBulkSettings bulk=LotBulkSettings.OFF;
  private CsvFiles files=new CsvFiles(CSV_BUFFER,System::nanoTime);
  private static final long CSV_BUFFER=67108864;

  @Autowired
  void configureCsvBuffer(@Value("${ouf.ingestion.mapping-bundle.csv-buffer-bytes:"+CSV_BUFFER+"}") long bytes){
    files.close();
    files=new CsvFiles(bytes,System::nanoTime);
  }
  /** Only a new commit can move this lot again. */
  void release(String partition){files.close(partition);}
  void releaseIdle(){files.expire();}
  @PreDestroy void releaseAll(){files.close();}

  @Autowired
  void configureCsv(@Value("${ouf.ingestion.mapping-bundle.csv-partition-key:part-0}") String partition,
      @Value("${ouf.ingestion.mapping-bundle.csv-token-directory:}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.exchange-gateway-url:}") String exchange){
    if(!exchange.isBlank())gateway.configureExchange(exchange);
    if(directory.isBlank())return;
    require(!exchange.isBlank() && gateway!=null);
    csvCredentials=LotCredentials.csv(Path.of(directory),credentials,tenant,()->CsvServicePolicy.engine(context));
    require(!partition.isBlank());
    csvPartition=partition;
  }

  boolean csvEnabled(){return executionReady && csvPartition!=null;}

  boolean periodicSource(JsonNode scope){
    return periodicProfile.contains(str(scope,"tenant"),str(scope,"sourceId"));
  }

  List<JsonNode> waitingCsv(String after,int size){
    return csvEnabled()?reservations.waitingCsv(periodicIdentity.tenant,after,size):List.of();
  }

  boolean csvScope(JsonNode scope){return reservations!=null && reservations.csvReserved(scope);}

  private CsvPublication reserved(JsonNode scope){
    require(csvEnabled() && !periodicSource(scope));
    var csv=reservations.csv(scope,csvPartition);
    if(csv.versioned() && !csvVersionEnabled)throw new LotRuntime.Transient(null);
    require(csvLocalKeyEnabled || !csv.binding().has("localKeyLabels"));
    require(linksChoice || !csv.binding().has("openLinksV1"));
    return csv;
  }
  /** For an admission in progress, also under its control: it always needs a proof that is valid now. */
  CsvPublication admitting(JsonNode scope){
    var csv=reserved(scope);
    checkCsvAuthority(live(csv));
    return csv;
  }
  /** For a lot. Once admitted, it goes on after the end of its technical proof. */
  CsvPublication csv(JsonNode scope){
    var csv=reserved(scope);
    var lot=journal.control(CsvPublication.commandKey(scope),s->s.at("/request/lot"));
    if(authority.expired(csv.proof().expiresAt()) && !lot.isMissingNode() && CsvAdmission.completed(journal,lot)){
      periodicIdentity.csvProof(scope,csv.proof().body());
      require(journal.control(scope,s->!s.has("revoked") && csv.proof().hash().equals(str(s,"csvPreflight"))));
    }else checkCsvAuthority(live(csv));
    return csv;
  }
  /** The proof that is valid now. The first one stays the identity of the file, a renewal only gives it time. */
  PeriodicPreflight live(CsvPublication csv){
    if(!authority.expired(csv.proof().expiresAt()))return csv.proof();
    var renewal=reservations.read(csv.proof().scope(),true);
    require(csv.proof().sameCsvMandate(renewal));
    return renewal;
  }

  JsonNode csvHead(CsvPublication csv){
    var head=publications.lotHead(csv.proof().scope(),csv.partition(),csvCredentials);
    if(!CsvSuccession.readable(head,csv.proof().scope(),csv.partition()))throw new LotRuntime.Transient(null);
    return head;
  }
  JsonNode csvLists(JsonNode query){return publications.csvLists(query,csvCredentials);}

  JsonNode csvPair(JsonNode request,LotRuntime.Dispatch dispatch){
    return authority.pinned(request).orElseGet(()->publications.grant(request,csvCredentials.fenced(dispatch)));
  }

  void activated(CsvPublication csv){
    var reader=csvReader();
    reader.run();
    reservations.activateCsv(csv,reader);
  }

  List<PeriodicProfile.Source> periodicSources(){
    return periodicSources;
  }

  Optional<JsonNode> next(PeriodicProfile.Source source){
    if(!periodicConfigured)return Optional.empty();
    return periodicRuns.next(source,!periodicEnabled);
  }

  boolean reconciled(JsonNode request,String proof,String outcome){
    return periodicRuns.reconciled(request,proof,outcome);
  }

  boolean verifyDiscovery(PublishedActivation activation){
    return periodicEnabled || periodicConfigured && periodicRuns.closing(activation);
  }

  PeriodicRunRepository.Slot slot(UUID run){
    var slot=periodicRuns.read(run);
    if(!local(slot.preflight()))throw new LotRuntime.Transient(null);
    PeriodicAttempt.observe(slot);
    return slot;
  }

  boolean local(PeriodicPreflight proof){
    return periodicIdentity.certificate.equals(proof.certificate());
  }

  void current(Runnable write){periodicRuns.current(PeriodicAttempt.slot(),write);}

  private LotCredentials periodicCredentials(PeriodicRunRepository.Slot slot,JsonNode grant){
    return credentials.fenced(submit->{
      Runnable start=()->periodicRuns.current(slot,submit);
      if(grant==null)authority.preventive(slot.preflight(),start);
      else authority.commit(grant,start);
    });
  }

  PeriodicPreflight periodicProof(JsonNode scope){
    require(periodicEnabled && periodicProfile.assigned(scope));
    var proof=reservations.read(scope,true);
    checkPeriodicAuthority(proof);
    return proof;
  }

  JsonNode install(PeriodicRunRepository.Slot slot,Consumer<Runnable> fence){
    var lot=slot.lot();
    var proof=periodicProof(lot.required("scope"));
    if(!proof.hash().equals(slot.preflightHash()))throw new LotRuntime.Transient(null);
    require(slot.equals(slot(PeriodicAssent.id(lot,"ingestionRunId"))));
    var previous=journal.read(LotJournal.partition(lot));
    PeriodicGeneration.next(slot.request(),previous);
    if(!slot.first())periodicRuns.provePrevious(previous);
    var pair=authority.pinned(slot.request()).orElseGet(()->{
      require("PREFLIGHT".equals(slot.state()));
      periodicRuns.requesting(slot);
      return publications.grant(slot.request(),periodicCredentials(slot,null));
    });
    require(slot.equals(slot(PeriodicAssent.id(lot,"ingestionRunId"))));
    var grant=authority.project(proof,slot.issuer(pair.required("grant")),slot.request(),pair,fetchScope,
        write->fence.accept(()->periodicRuns.current(slot,write)));
    var plan=verify(lot);
    require(!plan.csv && plan.bundle.at("/model/revision").equals(lot.required("revision")));
    authority.installed(lot,grant);
    require(grant.equals(authority.run(lot,LotRuntime.READ)));
    return grant;
  }

  void start(PeriodicRunRepository.Slot slot,JsonNode grant,Runnable checkDeadline){
    var lot=slot.lot();
    // Validate the predecessor under the partition lock before consuming the command.
    // Publication rechecks the same generation after the SQL result is known.
    journal.update(LotJournal.partition(lot),previous->{
      PeriodicGeneration.next(grant,previous);
      journal.requireUnused(lot);
      if(previous.has("lot"))journal.archive(previous,lot);
      authority.commit(grant,()->{
        checkDeadline.run();
        if("RUNNING".equals(slot.state()))periodicRuns.active(grant,false);
        else periodicRuns.start(grant);
      });
      return null;
    });
  }

  // Only for the immutable result of a committed run. Never authorizes source reads or a new grant.
  JsonNode closingGrant(PeriodicRunRepository.Slot slot,String proof,JsonNode state){
    require(slot.complete() && periodicConfigured && periodicProfile.assigned(slot.lot().required("scope")));
    var lot=slot.lot();
    var assigned=PeriodicGeneration.journal(state);
    slot.checkJournal(state,assigned);
    var grant=authority.run(lot,LotRuntime.READ);
    assigned.bind(state,grant);
    var p=slot.preflight();
    checkPeriodicAuthority(p);
    require(fetchScope.equals(str(grant,"sourceCapability")));
    authority.installed(lot,grant);
    periodicRuns.prove(slot,grant,proof);
    return grant;
  }

  JsonNode head(JsonNode lot){return publications.lotHead(lot.required("scope"),credentials);}

  JsonNode receipt(PeriodicRunRepository.Slot slot,JsonNode grant){
    if(!slot.first())return null;
    var receipt=PeriodicAssent.receipt(slot.request(),slot.checkpoint());
    publications.receipt(str(slot.lot().required("scope"),"sourceId"),receipt,periodicCredentials(slot,grant));
    return receipt;
  }

  void reconcile(JsonNode grant,String proof,String outcome,JsonNode receipt){
    authority.commit(grant,()->periodicRuns.reconcile(grant,proof,outcome,receipt));
  }

  private void periodicGrant(JsonNode lot,JsonNode grant,boolean reconciliation){
    var scope=lot.required("scope");
    var slot=slot(PeriodicAssent.id(lot,"ingestionRunId"));
    var p=periodicProof(scope);
    require(grant.has("dueAt") && str(grant,"sourceCapability").equals(fetchScope));
    if(!p.hash().equals(slot.preflightHash()))throw new LotRuntime.Transient(null);
    authority.installed(lot,grant);
    periodicRuns.active(grant,reconciliation);
  }

  MappingInstallation(PublicationGatewayClient publications,ExecutionGatewayClient gateway,
      @Value("${ouf.ingestion.mapping-bundle.directory}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.max-partition-bytes:33554432}") long limit,
      @Value("${ouf.ingestion.mapping-bundle.authority-directory}") String grants,
      @Value("${ouf.ingestion.mapping-bundle.token-directory}") String tokens,
      @Value("${ouf.ingestion.mapping-bundle.client-certificate-sha256}") String cert,
      @Value("${ouf.ingestion.mapping-bundle.publication-checksums:}") String checksums,
      @Value("${ouf.ingestion.activation.tenant-id}") String tenant,
      @Value("${ouf.ingestion.mapping-bundle.ingestion-reader}") String ingestionReader,
      @Value("${ouf.ingestion.mapping-bundle.udp-reader}") String udpReader,
      @Value("${ouf.ingestion.mapping-bundle.onboarding-decision-path}") String onboardingPath,
      @Value("${ouf.ingestion.mapping-bundle.authorization-decision-path}") String authorizationPath,
      @Value("${ouf.ingestion.vertical.enabled:false}") boolean vertical){
    this.publications=publications;this.gateway=gateway;this.vertical=vertical;this.checksums=checksums;
    journal=new LotJournal(Path.of(directory),limit);
    this.tenant=tenant;
    credentials=new LotCredentials(Path.of(tokens),cert);
    apiReader=MappingDecisions.gateway(publications,scope->credentials,onboardingPath,authorizationPath,
        scope->periodicSource(scope)?LotNotice.header(journal,scope):Optional.empty());
    authority=new MappingAuthority(Path.of(grants),journal,Clock.systemUTC(),tenant,ingestionReader,udpReader,
        apiReader,
        MappingDecisions.gateway(publications,this::csvCredentialsFor,onboardingPath,authorizationPath,
            scope->LotNotice.header(journal,scope)));
  }

  @Autowired
  void configurePeriodic(PeriodicProfile profile,PeriodicReservationRepository repository,MappingServiceIdentity identity,
      PeriodicRunRepository runs,@Value("${ouf.ingestion.mapping-bundle.fetch-scope:}") String fetchScope,
      @Value("${ouf.ingestion.mapping-bundle.periodic-enabled:false}") boolean enabled,
      @Value("${ouf.ingestion.activation.enabled:false}") boolean activationEnabled,
      @Value("${ouf.ingestion.execution.enabled:false}") boolean executionEnabled){
    periodicProfile=profile;
    periodicRuns=runs;
    this.fetchScope=fetchScope;
    reservations=repository;
    periodicIdentity=identity;
    executionReady=activationEnabled && executionEnabled && repository!=null && identity!=null;
    periodicConfigured=vertical && executionEnabled && profile.configured() && repository!=null && identity!=null && runs!=null
        && fetchScope.matches("[a-z][a-z0-9.-]+");
    periodicEnabled=enabled && activationEnabled && periodicConfigured;
    periodicSources=periodicConfigured?profile.sources():List.of();
  }

  boolean periodicEnabled(){return periodicEnabled;}

  private void checkCsvAuthority(PeriodicPreflight proof){
    periodicIdentity.csvProof(proof.scope(),proof.body());
    authority.preventive(proof);
  }
  boolean receiveCsv(PeriodicPreflight preflight){return receiveCsv(preflight,()->{});}
  boolean receiveCsv(PeriodicPreflight preflight,Runnable authorize){
    require(csvEnabled() && !periodicSource(preflight.scope())
        && !MappingReservation.reserved(checksums,preflight.checksum()));
    checkCsvAuthority(preflight);
    long until=CsvPublication.confirm(preflight,publications,csvCredentials);
    checkCsvAuthority(preflight);
    authorize.run();
    return reservations.receiveCsv(preflight,csvPartition,until,exchange(preflight.body()),authorize);
  }

  boolean v3Enabled(){return exchangesEnabled() && codelists.v3;}
  boolean v2Enabled(){return exchangesEnabled() && codelists.v2;}
  boolean exchangesEnabled(){return codelists!=null && codelists.enabled;}
  boolean exchange(JsonNode grant){return exchangesEnabled() && grant.has("extensions");}

  boolean receive(PeriodicPreflight preflight){
    require(periodicEnabled && periodicProfile.assigned(preflight.scope()));
    if(reservations.replay(preflight,periodicIdentity.certificate))return true;
    checkPeriodicAuthority(preflight);
    if(exchange(preflight.body()))return reservations.exchange(preflight,null,0);
    return reservations.receive(preflight);
  }

  private void checkPeriodicAuthority(PeriodicPreflight proof){
    MappingAuthority.service(proof.scope(),proof.body(),periodicIdentity.tenant,periodicIdentity.onboarding,
        Set.of(MappingAuthority.PREFLIGHT),periodicIdentity.certificate,MappingAuthority.PREFLIGHT);
    authority.preventive(proof);
  }

  private final MappingDecisions.Reader apiReader;
  void announce(JsonNode scope){
    if(periodicSource(scope)){
      if(periodicEnabled())apiReader.read("ONBOARDING",scope);
    }else authority.announce(scope);
  }

  boolean periodicScope(JsonNode scope){
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId");
    return periodicProfile.contains(tenant,source)
        || reservations!=null && reservations.reserved(tenant,source,PeriodicPreflight.nativeChecksum(scope))
            && !csvScope(scope);
  }

  JsonNode preventive(JsonNode scope){
    if(csvScope(scope)){
      require(csvEnabled() && !periodicScope(scope) && reservations.confirmed(scope));
      var proof=reservations.read(scope,false);
      checkCsvAuthority(proof);
      return proof.body();
    }
    if(!periodicScope(scope))return authority.preventive(scope);
    require(periodicEnabled && periodicProfile.assigned(scope));
    var proof=reservations.read(scope,false);
    checkPeriodicAuthority(proof);
    return proof.body();
  }

  @Override public void authorize(JsonNode lot,String capability){
    boolean periodic=periodicScope(lot.required("scope"));
    if(periodic)require(periodicEnabled);
    var grant=authority.run(lot,capability);
    require(periodic==grant.has("dueAt"));
    if(periodic)periodicGrant(lot,grant,true);
    else {
      var scope=lot.required("scope");
      boolean dynamic=csvScope(scope);
      require(dynamic==grant.has("base"));
      if(dynamic)requireCsvGrant(csv(scope),grant);
      if(dynamic || !LotRuntime.READ.equals(capability))authority.installed(lot,grant);
      if(dynamic)csvReader().run();
    }
  }
  private static void requireCsvGrant(CsvPublication csv,JsonNode grant){
    require(csv.partition().equals(str(grant.required("lot"),"partitionKey"))
        && csv.binding().required("fileProof").equals(grant.required("fileProof"))
        && csv.binding().required("revision").equals(grant.at("/lot/revision")));
    // The grant can follow a renewal sent by the client that replaced the first one.
    csv.proof().checkCsvGrant(grant);
  }
  @Override public void verifyHumanGrant(JsonNode lot,String operation,LotRuntime.Renewal renewal){
    var grant=authority.run(lot,LotRuntime.READ).required("recovery");
    require("HUMAN".equals(str(grant,"actorType")) && grant.path("csrfVerified").booleanValue()
        && grant.path("authorized").booleanValue() && operation.equals(str(grant,"operation"))
        && JSON.valueToTree(renewal).equals(grant.required("renewal"))
        && Instant.now().isBefore(Instant.parse(str(grant,"expiresAt"))));
  }
  /** Beyond a number of rows only the delivery in groups is possible, and it has its own size. */
  private int maxFileBytes(int rows){
    int most=(gateway==null || gateway.files==null?FileReadSettings.DEFAULT:gateway.files).maxBytes();
    return rows>LotBulkSettings.SINGLE_ROWS?Math.min(most,bulk.maxOriginalBytes()):most;
  }
  JsonNode compatibility(JsonNode candidate,JsonNode grant){return compatibility(candidate,grant,()->{});}
  JsonNode compatibility(JsonNode candidate,JsonNode grant,Runnable authorize){
    boolean v2=CodelistV2Exchange.check(candidate,v2Enabled(),v3Enabled());
    if(v2 || CodelistV2Exchange.selected(grant))CodelistV2Exchange.supported(v2 && grant.path("extensions").equals(candidate.at("/evidence/extensions")));
    var scope=candidate.at("/mapping/scope");
    require(grant.equals(preventive(scope)));
    if(CodelistIndexCache.present(candidate.at("/mapping/include")))require(codelists!=null && codelists.enabled);
    boolean versioned=csvVersionEnabled && candidate.path("asset").has("version");
    int rows=versioned?candidate.at("/asset/rows").intValue():candidate.at("/asset/rowHashes").size();
    var declared=candidate.at("/publication/extractionProfile/runtime/execution/maxRows");
    require(rows<=bulk.rows() && (rows==0 || declared.isMissingNode() || rows<=declared.intValue()));
    var archive=MappingAuthority.candidateArchive(candidate,grant,versioned);
    var nativeDoc=candidate.required("publication");
    require(nativeDoc.isObject() && !nativeDoc.has("bundle") && h(candidate).equals(str(grant,"candidateHash")));
    boolean dynamic=csvScope(scope);
    require(!versioned || dynamic);
    if(dynamic)require("CSV".equals(candidate.at("/mapping/source/mode").textValue()));
    long until=dynamic && !versioned?CsvPublication.confirm(PeriodicPreflight.of(grant),publications,csvCredentials):0;
    // Reuse the native checksum/profile validation only. This disabled view has no
    // published identity and is never persisted, scheduled or included in H.
    var view=obj().put("sourceStatus","DISABLED").put("publicationId",UNPUBLISHED.toString())
        .put("publicationSequence",1).put("tenantId",str(archive.scope(),"tenant"))
        .put("sourceId",str(archive.scope(),"sourceId")).put("onboardingVersionId",archive.onboardingVersionId())
        .put("checksum",str(nativeDoc,"checksum"));
    view.set("bundle",nativeDoc);
    var activation=publications.mappingPublication(view);
    var periodic=periodicScope(scope)?PeriodicPreflight.of(grant):null;
    boolean controlled=CodelistIndexCache.present(candidate.at("/mapping/include"));
    if(controlled){
      if(versioned)CsvVersion.exchange(candidate,v2);
      else if(v2)CodelistV2Exchange.validate("check",candidate);
      else CodelistExchange.validate("check",candidate);
      codelists.stage(candidate.required("mapping"));
    }
    var plan=publications.answering(()->check(activation,candidate.required("mapping"),archive,periodic));
    // Before the approval is attested: afterwards nobody could correct it in the file.
    if(plan.csv && rows>LotBulkSettings.SINGLE_ROWS)require(LotBulkRuntime.supportsGroups(plan));
    if(plan.csv && plan.execution.configuration().get("expectedSize") instanceof Number size)
      FileReadSettings.check(size.longValue(),maxFileBytes(rows));
    if(controlled)codelists.together(plan.v2Resolvers.values());
    JsonNode lists=null;
    var proof=dynamic?PeriodicPreflight.of(grant):null;
    if(versioned){
      checkBase(candidate);
      CsvPublication.confirm(proof,publications,csvCredentials);
      lists=CsvLists.collect(journal,str(grant,"candidateHash"),candidate.required("asset"),
          query->{
            checkCsvAuthority(proof);
            return csvLists(query);
          },authorize,new CsvLists.Watch(save->{
            periodicIdentity.csvProof(scope,proof.body());
            authority.preventive(proof,save);
          },open->LotNotice.csvIncident(journal,scope,open,Instant.now().getEpochSecond())));
      // Reading a large comparison can outlive the short confirmation, never extend it locally.
      until=CsvPublication.confirm(proof,publications,csvCredentials);
    }
    require(preventive(scope).equals(grant));
    var attestation=versioned?authority.attestVersion(candidate,grant,authorize,lists)
        :periodic==null?authority.attest(candidate,grant,dynamic,authorize)
        :reservations.attest(periodic,exchange(grant),()->authority.attestPeriodic(candidate,periodic));
    if(dynamic){
      var csv=CsvPublication.checked(PeriodicPreflight.of(grant),csvPartition,plan,candidate.required("asset"));
      authority.preflightFile(csv.proof(),authorize);
      authorize.run();
      for(int turn=1;;turn++){
        // The confirmation lasts seconds, and writing the lists of a large file or waiting for the database may last longer.
        if(System.currentTimeMillis()>=until)until=CsvPublication.confirm(proof,publications,csvCredentials);
        try{
          reservations.checkedCsv(csv,until,exchange(grant),authorize);
          break;
        }catch(PeriodicReservationRepository.ConfirmationExpired late){
          if(turn==CONFIRMATIONS)throw new LotRuntime.Transient(null,late);
          until=0;
        }
      }
      checkCsvAuthority(csv.proof());
      if(System.currentTimeMillis()>=until)CsvPublication.confirm(proof,publications,csvCredentials);
    }
    if(controlled)codelists.remember(plan.bundle);
    authorize.run();
    return attestation;
  }
  private static final int CONFIRMATIONS=3;
  /** Before anybody approves it, when the lot that it replaces is in this journal. The admission checks it in every case. */
  private void checkBase(JsonNode candidate){
    var version=candidate.at("/asset/version");
    if(!"REPLACE".equals(str(version,"mode")))return;
    var lot=obj().put("partitionKey",csvPartition);
    lot.set("scope",candidate.at("/mapping/scope"));
    var known=journal.read(LotJournal.partition(lot));
    if(known.path("finished").asBoolean() && known.has("csvVersion")
        && version.required("baseOutcomeHash").equals(known.at("/outcome/outcomeHash")))CsvVersion.balance(version,known);
  }
  private LotCredentials csvCredentialsFor(JsonNode scope){
    require(csvEnabled() && !periodicSource(scope) && csvScope(scope));
    return csvCredentials;
  }
  private JsonNode runtimeEnvelope(String path){return runtimeEnvelope(path,credentials);}
  private JsonNode runtimeEnvelope(String path,LotCredentials selected){
    var document=publications.mappingDocument(path,selected,LotRuntime.READ);
    require(document.isObject());
    var bundle=document.required("bundle");
    // Onboarding can already have decoded the stored JSON in RuntimePublicationEnvelope.body.
    if(bundle.isObject())return document;
    bundle=parse(str(document,"bundle").getBytes(StandardCharsets.UTF_8));
    require(bundle.isObject());
    ObjectNode envelope=document.deepCopy();
    envelope.set("bundle",bundle);
    return envelope;
  }
  private static String escape(String text){return URLEncoder.encode(text,StandardCharsets.UTF_8);}
  private static String identity(JsonNode grant,String publicationId){
    return h(arr().add(grant.required("scope")).add(publicationId).add(grant.required("candidateHash"))
        .add(grant.required("evidenceHash")).add(grant.required("bundleHash")).add(grant.required("attestationExpiresAt")));
  }
  private static final String PUBLICATIONS="/api/onboarding/v1/runtime/publications/";
  /**
   * The current publication is read at every check. A check that must also fetch the documents reads them together:
   * neither answer is needed to ask for the other, and both follow the evidence.
   */
  private <T> T verifiedDocuments(String identity,JsonNode scope,LotCredentials selected,Supplier<JsonNode> current,
      BiFunction<Documents,JsonNode,T> verify){
    // evidenceHash excludes CHECK attestations. Read and bind the complete
    // document, including changes within one period.
    String ref=escape(str(scope,"bundleRef"));
    JsonNode doc=publications.mappingDocument("/api/internal/v1/onboarding/mapping-evidence/resolve?bundleRef="+ref,
        selected,MappingAuthority.EVIDENCE).deepCopy();
    String key=identity+":"+h(doc);
    // Discovery and execution can miss together. Fetch on the winning caller,
    // outside the map lock. Both paths check all pins and live state themselves.
    var pending=new CompletableFuture<Documents>();
    var known=documents.putIfAbsent(key,pending);
    if(known!=null){
      Documents inputs;
      try{inputs=known.get();}
      catch(InterruptedException stopped){
        Thread.currentThread().interrupt();
        throw new LotRuntime.Transient(null);
      }catch(ExecutionException failed){
        if(failed.getCause() instanceof RuntimeException error)throw error;
        throw new LotRuntime.Transient(null);
      }
      return verify.apply(inputs,current.get());
    }
    try{
      var active=beside(current);
      var inputs=fetch(ref,selected,doc);
      // Whoever waits for the documents reads its own current publication, not this one.
      pending.complete(inputs);
      return verify.apply(inputs,active.get());
    }catch(RuntimeException | Error failure){
      documents.remove(key,pending);
      pending.completeExceptionally(failure);
      throw failure;
    }
  }
  /** Starts a read beside those of the caller. Its failure belongs to whoever asks for the answer. */
  private <T> Supplier<T> beside(Supplier<T> read){
    if(publications.renewing()){
      var answer=read.get();
      return ()->answer;
    }
    boolean exchange=ExchangeScope.active();
    var pending=CompletableFuture.supplyAsync(ExchangeDeadline.capture(()->ExchangeScope.run(exchange,read)),Thread::startVirtualThread);
    return ()->{
      try{return pending.join();}
      catch(CompletionException failed){
        if(failed.getCause() instanceof RuntimeException error)throw error;
        if(failed.getCause() instanceof Error error)throw error;
        throw failed;
      }
    };
  }
  private <T> T heldDocuments(String identity,Function<Documents,Instant> until,JsonNode scope,LotCredentials selected,
      Supplier<JsonNode> current,BiFunction<Documents,JsonNode,T> verify){
    var held=proofs.get(identity);
    var known=held==null || authority.expired(held.until)?null:documents.get(held.document);
    if(known!=null && known.isDone() && !known.isCompletedExceptionally()){
      try{return verify.apply(known.join(),current.get());}
      catch(RuntimeException | Error refused){
        proofs.remove(identity,held);
        throw refused;
      }
    }
    return verifiedDocuments(identity,scope,selected,current,(inputs,active)->{
      var result=verify.apply(inputs,active);
      proofs.put(identity,new Proofs(identity+":"+h(inputs.evidence),until.apply(inputs)));
      return result;
    });
  }
  private Documents fetch(String ref,LotCredentials selected,JsonNode doc){
    var resolved=beside(()->runtimeEnvelope(PUBLICATIONS+"resolve?bundleRef="+ref,selected));
    var mapping=publications.mappingDocument("/api/internal/v1/onboarding/mapping-bundles/resolve?bundleRef="+ref,
        selected,LotRuntime.READ);
    var publication=resolved.get();
    return new Documents(doc,publication.deepCopy(),mapping.deepCopy(),publications.mappingPublication(publication));
  }
  private MappingPlan resolve(JsonNode lot){
    PeriodicPreflight periodic;
    if(periodicScope(lot.required("scope"))){
      require(periodicEnabled && periodicProfile.assigned(lot.required("scope")));
      var current=slot(PeriodicAssent.id(lot,"ingestionRunId"));
      require(lot.equals(current.lot()));
      periodic=current.preflight();
      checkPeriodicAuthority(periodic);
    }else periodic=null;
    var grant=authority.run(lot,MappingAuthority.EVIDENCE);
    require(grant.has("dueAt")==(periodic!=null));
    var scope=lot.required("scope");
    boolean dynamic=periodic==null && csvScope(scope);
    if(periodic==null)require(dynamic==grant.has("base"));
    var reservation=dynamic?csv(scope):null;
    if(dynamic)requireCsvGrant(reservation,grant);
    var version=dynamic?reservation.binding().get("csvVersion"):null;
    var selected=grant.has("base") && grant.has("fileProof")?csvCredentialsFor(scope):credentials;
    MappingAuthority.capability(grant,LotRuntime.READ);
    String key=identity(grant,str(grant,"publicationId"));
    Supplier<JsonNode> current=()->{
      var active=runtimeEnvelope(PUBLICATIONS+escape(str(scope,"sourceId"))+"/active",selected);
      if(version==null)return active;
      require(str(scope,"sourceId").equals(str(active,"sourceId")) && str(scope,"tenant").equals(str(active,"tenantId")));
      if("DISABLED".equals(str(active,"sourceStatus")))throw new CsvVersion.Refused(410,"CSV_WITHDRAWN");
      if(str(active,"publicationId").equals(str(grant,"publicationId")))return active;
      // Only the approved predecessor may still be visible. Never reuse a previous permission
      // to read the replacement, even when heldDocuments already has its immutable inputs.
      var prior=publications.mappingPublication(active);
      if(!"REPLACE".equals(str(version,"mode"))
          || !CanonicalRecordPipeline.bundleRef(prior.execution()).equals(str(version,"basePublicationRef"))
          || !active.required("onboardingVersionId").equals(version.required("basePracticeRef")))
        throw new CsvVersion.BaseChanged();
      return runtimeEnvelope(PUBLICATIONS+"resolve?bundleRef="+escape(str(scope,"bundleRef")),selected);
    };
    BiFunction<Documents,JsonNode,MappingPlan> verify=(inputs,active)->resolve(lot,grant,periodic,inputs,active);
    if(selected!=csvCredentials)return verifiedDocuments(key,scope,selected,current,verify);
    return heldDocuments(key,inputs->MappingAuthority.until(grant,inputs.evidence),scope,selected,current,verify);
  }
  private MappingPlan resolve(JsonNode lot,JsonNode grant,PeriodicPreflight periodic,Documents inputs,JsonNode current){
    var scope=lot.required("scope");
    var doc=inputs.evidence;
    String approval=approval(grant);
    var compiled=inputs.compiled;
    boolean csv="CSV".equals(inputs.mapping.at("/source/mode").textValue());
    var asset=csv?authority.assetStamp(grant):null;
    var plan=compiled!=null && compiled.approval.equals(approval) && Objects.equals(asset,compiled.asset)?compiled.plan.get():null;
    var archive=plan!=null?compiled.archive:MappingAuthority.archive(doc,grant);
    var active=publications.mappingPublication(current);
    if(csv && grant.has("base") && !active.enabled())throw new CsvVersion.Refused(410,"CSV_WITHDRAWN");
    var publication=inputs.publication;
    var published=inputs.frozen;
    require(active.enabled() && active.equals(published)
        && published.publicationId().toString().equals(str(publication,"publicationId"))
        && !UNPUBLISHED.equals(published.publicationId()));
    var mapping=inputs.mapping;
    if(plan==null){
      var candidate=obj();
      candidate.set("publication",publication.required("bundle"));
      candidate.set("mapping",mapping);
      candidate.set("evidence",without(doc,"attestations"));
      if(csv){
        var wire=authority.checkedAsset(str(grant,"candidateHash"));
        candidate.set("asset",wire);
        if(wire.has("version")){
          require(csvVersionEnabled && grant.has("base"));
          CsvVersion.verify(candidate,grant);
        }
      }
      require(h(candidate).equals(str(grant,"candidateHash")));
    }
    require("datalake.write".equals(str(grant,"lakeCapability")));
    authority.withdrawals.binding(scope,doc);
    if(periodic!=null)require(published.timeZeroReceipt()!=null && published.timeZeroReceipt().toString().equals(str(grant,"receiptId"))
        && fetchScope.equals(str(grant,"sourceCapability")) && "ENABLED".equals(str(publication,"sourceStatus")));
    var verified=check(published,mapping,archive,periodic,plan);
    if(periodic!=null)grant.required("listChanges").fieldNames().forEachRemaining(k->require(verified.fields.containsKey(k)));
    MappingAuthority.capability(grant,str(grant,"sourceCapability"));
    MappingAuthority.capability(grant,str(grant,"lakeCapability"));
    require(grant.path("listChanges").isObject());
    if(verified.csv){
      fileProof(verified,grant);
    }else{
      UUID.fromString(str(grant,"scopeId"));
      long generation=LotFeed.position(grant.required("snapshotGeneration"));
      long sequence=LotFeed.position(lot.required("sequenceNo"));
      if(periodic==null)require(generation==1 && sequence==1 && lot.required("baseVisibleHash").isNull());
      else {
        require(generation>0 && sequence>0 && grant.required("lot").equals(lot));
        if(sequence==1)PeriodicGeneration.successor(grant,
            new PeriodicSlot.Checkpoint(PeriodicAssent.id(grant,"scopeId"),0,0,null,null,null));
        else require(generation>1 && LotFeed.position(grant.at("/base/sequenceNo"))==sequence-1
            && str(grant.required("base"),"visibleHash").equals(str(lot,"baseVisibleHash")));
      }
    }
    if(grant.has("base") && grant.has("fileProof"))requireCsvGrant(csv(scope),grant);
    if(periodic!=null){
      Runnable install=()->{
        var until=authority.verifyPeriodicAttestations(doc,periodic);
        require(PeriodicAttempt.historical(grant) || !Instant.parse(str(grant,"expiresAt")).isAfter(until));
        authority.verify(doc,grant,published.publicationId());
      };
      if(PeriodicAttempt.generation()!=null)current(install);
      else install.run();
    }else authority.verify(doc,grant,published.publicationId());
    if(plan==null)inputs.compiled=new Compiled(approval,asset,archive,new SoftReference<>(verified));
    return verified;
  }
  static JsonNode fileProof(MappingPlan plan,JsonNode grant){
    var proof=grant.required("fileProof");
    require(proof.size()==3 && str(proof,"fileHash").equals(str(plan.source.required("observed"),"fileHash"))
        && proof.required("unitProfileRef").equals(plan.source.required("unitProfileRef"))
        && str(proof,"onboardingVersionId").equals(str(plan.bundle,"onboardingVersionId")));
    return proof;
  }
  Instant verifyPeriodicPublication(PublishedActivation discovery,PeriodicPreflight proof){
    require(verifyDiscovery(discovery) && periodicProfile.matches(discovery,proof.scope()));
    checkPeriodicAuthority(proof);
    var scope=proof.scope();
    String key=identity(proof.body(),discovery.publicationId().toString());
    var active=runtimeEnvelope(PUBLICATIONS+escape(discovery.sourceId())+"/active");
    return verifiedDocuments(key,scope,credentials,()->active,(inputs,current)->verifyPeriodic(discovery,proof,current,inputs));
  }
  private Instant verifyPeriodic(PublishedActivation discovery,PeriodicPreflight proof,JsonNode active,Documents inputs){
    var scope=proof.scope();
    var historical=inputs.publication;
    require("ENABLED".equals(str(active,"sourceStatus")) && discovery.timeZeroReceipt()!=null
        && discovery.equals(publications.mappingPublication(active))
        && discovery.equals(publications.mappingPublication(historical)));
    var doc=inputs.evidence;
    var archive=MappingAuthority.archive(doc,proof.body());
    var mapping=inputs.mapping;
    var candidate=obj();
    candidate.set("publication",historical.required("bundle"));
    candidate.set("mapping",mapping);
    candidate.set("evidence",without(doc,"attestations"));
    require(proof.hash().equals(reservations.read(scope,true).hash()) && h(candidate).equals(str(proof.body(),"candidateHash")));
    check(discovery,mapping,archive,proof);
    authority.withdrawals.binding(scope,doc);
    var validity=authority.verifyPeriodicAttestations(doc,proof);
    checkPeriodicAuthority(proof);
    publications.verifiedRevision(mapping);
    return validity;
  }

  private MappingPlan check(PublishedActivation activation,JsonNode mapping,MappingPlan.Archive archive,
      PeriodicPreflight periodic){
    return check(activation,mapping,archive,periodic,null);
  }
  // A plan already compiled from the same content skips only what depends on that content.
  private MappingPlan check(PublishedActivation activation,JsonNode mapping,MappingPlan.Archive archive,
      PeriodicPreflight periodic,MappingPlan compiled){
    var plan=compiled!=null?compiled:new MappingPlan(mapping,archive,PublishedExecutionMapper.map(activation.execution()),
        csvLocalKeyEnabled,codelists,linksChoice);
    var bundle=plan.execution;
    var scope=archive.scope();
    var nativeBundle=activation.execution();
    boolean dynamic=periodic==null && csvScope(scope);
    // Only the owner-confirmed CSV route binds RAW to the run classified by UDP.
    require((!plan.access.csvV1 || dynamic) && (plan.csv || vertical) && plan.csv==activation.once()
        && activation.tenantId().equals(str(scope,"tenant")) && nativeBundle.sourceId().equals(str(scope,"sourceId"))
        && (dynamic?csvEnabled() && plan.csv && PeriodicPreflight.checksum(scope).equals(nativeBundle.checksum())
            :periodic==null?MappingReservation.reserved(checksums,nativeBundle.checksum())
            :verifyDiscovery(activation) && !plan.csv && periodicProfile.matches(activation,scope)
                && periodic.checksum().equals(nativeBundle.checksum()))
        && CanonicalRecordPipeline.bundleRef(nativeBundle).equals(str(scope,"bundleRef"))
        && nativeBundle.bundleVersion().equals(str(scope,"bundleVersion")));
    if(compiled==null)checkNative(JSON.valueToTree(nativeBundle.configuration().get("publishedBundle")),plan);
    if(plan.csv){
      require(bundle.configuration().get("identityFields") instanceof List<?> keys && plan.fields.keySet().containsAll(keys)
          && "INTERNAL_MANAGED_CSV".equals(bundle.acquisitionMode())
          && str(plan.source.path("observed"),"fileHash").equals(bundle.configuration().get("expectedHash")));
    }else{
      var profile=VerticalSourceAdapter.profile(bundle);
      require(VerticalSourceAdapter.MODE.equals(bundle.acquisitionMode()) && profile.snapshot() && profile.snapshotBootstrap()
          && profile.version().equals(str(plan.source,"schemaVersion")));
    }
    // Both Semantic routes use the workload token, independent of the reserved CSV scope.
    try{publications.mappingPins(nativeBundle);}
    catch(RuntimePorts.GatewayFailure failure){
      throw dynamic?failure.forCsvOwner():failure;
    }
    return plan;
  }
  static void checkNative(JsonNode b,MappingPlan plan){
    if(!plan.sharedLabels.isEmpty())CsvPropertyConflict.checkPublication(b,plan);
    var udp=b.at("/extractionProfile/runtime/udp");
    if(plan.localKey || plan.numbered)CsvLocalKey.sourceResolution(udp,plan);
    else if(plan.csv && udp.has("resolution")){
      var resolution=udp.required("resolution");
      require(resolution.hasNonNull("canonicalKeyProperty") && resolution.hasNonNull("matchProperty"));
    }
    if(plan.localKey)CsvLocalKey.publication(b,plan);
    if(plan.controlled){
      require(arr().add(CodelistV2Exchange.profile(plan.bundle.path("include"))).equals(b.path("extensions")));
      for(var leaf:plan.bundle.required("include")){
        if(!leaf.at("/codelist/rule").isObject())continue;
        var rule=leaf.at("/codelist/rule");
        var matches=b.at("/semanticMapping/propertyMappings").valueStream().filter(field->{
          var name=str(field,"sourceField");
          if(!plan.csv && !name.startsWith("/"))name="/"+name.replace("~","~0").replace("/","~1");
          return name.equals(str(rule,"field"));
        }).toList();
        require(matches.size()==1);
        var field=matches.getFirst();
        require((plan.v2?rule.required("target"):rule).required("propertyIri").equals(field.required("targetPropertyIri"))
            && (!plan.csv || "VALUE_MAP_V2".equals(str(field,"transform")))
            // A local key closes the native mapping to three fields. The plan has already tied the map to the rule.
            && ((!plan.csv || plan.localKey) && !field.has("valueMapRef")
                || rule.required("valueMapRef").equals(field.required("valueMapRef"))));
      }
    }
    var mapping=plan.bundle;
    String type=str(mapping.path("scope"),"typeCode"),schema=str(mapping.path("source"),"sourceSchemaRef");
    String policy=str(mapping,"authorityPolicyRef");
    var execution=b.at("/extractionProfile/runtime/execution");
    var object=b.at("/objectTypes/0");
    var projection=b.at("/extractionProfile/projection");
    var change=b.required("changeRepresentationProfile");
    require(str(mapping,"onboardingVersionId").equals(str(b,"createdFromOnboardingVersion"))
        && str(mapping,"configurationHash").equals(str(b,"configurationHash"))
        && type.equals(b.at("/semanticMapping/sourceType/typeCode").textValue())
        && type.equals(str(object,"typeCode")) && schema.equals(str(object,"schemaRef"))
        && schema.equals(str(execution,"sourceSchemaRef")) && policy.equals(str(execution,"authorityPolicyRef"))
        && policy.equals(b.at("/extractionProfile/runtime/udp/materialization/policyRef").textValue())
        && (!b.has("authorityProfile") || policy.equals(str(b.required("authorityProfile"),"authorityPolicyRef")))
        && "FULL_SNAPSHOT".equals(change.isTextual()?change.textValue():str(change,"mode"))
        && projection.size()==1 && projection.required(type).equals(JSON.valueToTree(plan.fields.keySet())));
    for(var rule:b.path("authorityProfile").path("rules")){
      if(rule.has("authorityPolicyRef"))require(policy.equals(str(rule,"authorityPolicyRef")));
      if(rule.has("schemaRef"))require(schema.equals(str(rule,"schemaRef")));
    }
    str(execution,"adapterProfileRef");
    str(execution,"semanticPublicationSetRef");
    try{plan.access.publication(plan,udp,b.required("dataAccessPolicies"));}
    catch(IllegalArgumentException invalid){
      if(plan.localKey)throw new CsvLocalKey.Refusal("ROW_EXECUTION_PINS");
      throw invalid;
    }
  }
  @Override public MappingPlan verify(JsonNode lot){return resolve(lot);}
  LotCredentials executionCredentials(JsonNode grant,LotRuntime.Dispatch dispatch){
    boolean dynamic=grant.has("base") && grant.has("fileProof");
    if(dynamic)require(csvEnabled() && dispatch!=LotRuntime.Dispatch.DIRECT);
    if(grant.has("dueAt")){
      var slot=PeriodicAttempt.slot();
      require(slot.lot().equals(grant.required("lot")));
      return credentials.fenced(submit->authority.commit(grant,()->periodicRuns.current(slot,()->dispatch.start(submit))));
    }
    if(dispatch==LotRuntime.Dispatch.DIRECT)return credentials;
    var selected=dynamic?csvCredentials:credentials;
    return selected.fenced(submit->authority.commit(grant,()->dispatch.start(submit)));
  }
  boolean checked(CsvPublication csv,MappingPlan plan){
    var asset=csv.versioned()?authority.checkedAsset(str(csv.proof().body(),"candidateHash")):null;
    return csv.equals(CsvPublication.checked(csv.proof(),csv.partition(),plan,asset));
  }

  // Resolve all inputs locally before querying the owners. Equal bytes may have a different staging reference.
  private JsonNode original(CsvPublication csv,JsonNode lot,MappingPlan plan,boolean acquired){
    var scope=csv.proof().scope();
    var state=journal.read(LotJournal.partition(lot));
    require(lot.equals(state.required("lot")) && !state.has("revoked") && state.has("outcome")==acquired
        && plan.bundle.equals(state.required("bundle")) && plan.csv);
    var request=journal.control(CsvPublication.commandKey(scope),s->{
      require("ACTIVE".equals(str(s,"stage")) && h(s.required("request")).equals(str(s,"requestHash"))
          && csv.proof().hash().equals(str(s.required("intent"),"preflightHash"))
          && lot.equals(s.at("/request/lot")) && s.at("/request/publicationId").equals(s.at("/intent/publicationId")));
      return s.required("request");
    });
    var pair=authority.pinned(request).orElseThrow(LotJson::invalid);
    var grant=authority.resume(csv,request,pair,authority.now());
    var b=plan.execution;
    var published=JSON.<JsonNode>valueToTree(b.configuration().get("publishedBundle"));
    var runtime=published.at("/extractionProfile/runtime");
    require(h(grant).equals(str(state,"csvGrantHash")) && checked(csv,plan)
        && str(scope,"sourceId").equals(b.sourceId()) && str(scope,"bundleRef").equals(CanonicalRecordPipeline.bundleRef(b))
        && str(grant,"publicationId").equals(b.configuration().get("publicationId"))
        && str(runtime,"stagingRef").equals(b.bindingRef())
        && str(fileProof(plan,grant),"fileHash").equals(str(runtime,"contentHash"))
        && str(grant.required("fileProof"),"onboardingVersionId").equals(str(published,"createdFromOnboardingVersion")));
    authority.installed(lot,grant);
    return grant;
  }

  @Override public LotRuntime.Page page(JsonNode lot,MappingPlan plan,String cursor,LotRuntime.Dispatch dispatch){
    require(plan.execution!=null);
    var scope=lot.required("scope");
    var pinned=csvScope(scope)?original(csv(scope),lot,plan,false):null;
    var grant=authority.run(lot,LotRuntime.READ);
    require((pinned!=null)==(grant.has("base") && grant.has("fileProof")));
    if(pinned!=null)require(pinned.equals(grant) && dispatch!=LotRuntime.Dispatch.DIRECT);
    authority.installed(lot,grant);
    // Only the read phase expects the predecessor. Checkpoint reconciliation expects the promoted lot.
    if(grant.has("dueAt"))require(h(head(lot)).equals(h(grant.required("base"))));
    else if(grant.has("base"))require(grant.required("base").equals(csvHead(csv(lot.required("scope")))));
    MappingAuthority.capability(grant,str(grant,"sourceCapability"));
    if(periodicScope(lot.required("scope")))periodicGrant(lot,grant,false);
    return MappingInput.page(lot,plan,plan.execution,grant,cursor,gateway,executionCredentials(grant,dispatch),files);
  }
  /** The whole approved file, for a lot delivered in groups. It is read again after a restart, also once the outcome is known. */
  byte[] file(JsonNode state,MappingPlan plan,LotRuntime.Dispatch dispatch){
    var lot=state.required("lot");
    var csv=csv(lot.required("scope"));
    require(plan.execution!=null && dispatch!=LotRuntime.Dispatch.DIRECT);
    var pinned=original(csv,lot,plan,state.has("outcome"));
    var grant=authority.run(lot,LotRuntime.READ);
    require(pinned.equals(grant));
    authority.installed(lot,grant);
    var head=csvHead(csv);
    if(!grant.required("base").equals(head)){
      require(state.has("outcome"));
      PeriodicAssent.promoted(grant,state.required("outcome"),head);
    }
    MappingAuthority.capability(grant,str(grant,"sourceCapability"));
    return gateway.lotCsv(plan.execution,executionCredentials(grant,dispatch),CsvPublication.CONTENT_SCOPE);
  }
  @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,LotRuntime.Dispatch dispatch){
    return raw(lot).start(ordinal,row,contribution,dispatch).get();
  }
  // One grant for the writes of a block. Every write still passes authority.commit under the journal locks.
  LotRuntime.Raw raw(JsonNode lot){
    var grant=authority.run(lot,LotRuntime.WRITE);
    authority.installed(lot,grant);
    String scope=str(grant,"lakeCapability");
    MappingAuthority.capability(grant,scope);
    if(grant.has("dueAt"))periodicGrant(lot,grant,false);
    return (ordinal,row,contribution,dispatch)->{
      require(row.required("ordinal").intValue()==ordinal);
      var pos=row.required("position");
      if(!pos.has("snapshot")){
        require(grant.required("fileProof").equals(pos.required("fileProof"))
            && pos.at("/fileProof/unitProfileRef").equals(pos.required("unitProfileRef"))
            && ordinal==Math.addExact(LotFeed.position(pos.required("firstOrdinal")),LotFeed.position(row.required("offset"))));
      }
      return LotSource.start(lot,row,contribution,(type,object,bytes,key)->
          gateway.startRaw(lot,type,object,bytes,key,executionCredentials(grant,dispatch),scope));
    };
  }
  @Override public LotQuality.Evidence evidence(JsonNode lot){
    String base="ingestion:"+h(lot).substring(7)+":";
    return new LotQuality.Evidence(base+"trace",base+"measure",base+"duplicate",base+"original",base+"distinct");
  }
}
