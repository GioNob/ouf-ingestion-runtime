package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name={"ouf.ingestion.mapping-bundle.enabled","ouf.ingestion.mapping-bundle.controls-enabled","ouf.ingestion.iam.enabled"},havingValue="true")
class MappingInstallation implements MappingWorker.Installation {
  private static final UUID UNPUBLISHED=new UUID(0,0);
  private final PublicationGatewayClient publications;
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
  private boolean executionReady;

  @Autowired
  void configureCsv(@Value("${ouf.ingestion.mapping-bundle.csv-partition-key:part-0}") String partition){
    require(!partition.isBlank());
    csvPartition=partition;
  }

  boolean csvEnabled(){return executionReady && csvPartition!=null;}

  boolean periodicSource(JsonNode scope){
    return periodicProfile.contains(str(scope,"tenant"),str(scope,"sourceId"));
  }

  Optional<JsonNode> nextCsv(String after){
    return csvEnabled()?reservations.nextCsv(periodicIdentity.tenant,after):Optional.empty();
  }

  boolean csvScope(JsonNode scope){return reservations!=null && reservations.csvReserved(scope);}

  CsvPublication csv(JsonNode scope){
    require(csvEnabled() && !periodicSource(scope));
    var csv=reservations.csv(scope,csvPartition);
    checkPeriodicAuthority(csv.proof());
    return csv;
  }

  JsonNode csvHead(CsvPublication csv){
    return publications.lotHead(csv.proof().scope(),csv.partition(),credentials);
  }

  JsonNode csvPair(JsonNode request,LotRuntime.Dispatch dispatch){
    return authority.pinned(request).orElseGet(()->publications.grant(request,credentials.fenced(dispatch)));
  }

  void activated(CsvPublication csv){reservations.activated(csv);}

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

  PeriodicRunRepository.Slot slot(UUID run){return periodicRuns.read(run);}

  PeriodicPreflight periodicProof(JsonNode scope){
    require(periodicEnabled && periodicProfile.assigned(scope));
    var proof=reservations.read(scope,true);
    checkPeriodicAuthority(proof);
    return proof;
  }

  JsonNode install(PeriodicRunRepository.Slot slot){
    var lot=slot.lot();
    var proof=periodicProof(lot.required("scope"));
    require(proof.hash().equals(slot.preflightHash()) && slot.equals(slot(PeriodicAssent.id(lot,"ingestionRunId"))));
    var previous=journal.read(LotJournal.partition(lot));
    PeriodicGeneration.next(slot.request(),previous);
    if(!slot.first())periodicRuns.provePrevious(previous);
    var pair=authority.pinned(slot.request()).orElseGet(()->{
      require("PREFLIGHT".equals(slot.state()));
      return publications.grant(slot.request(),credentials);
    });
    require(slot.equals(slot(PeriodicAssent.id(lot,"ingestionRunId"))));
    var grant=authority.project(proof,slot.request(),pair,fetchScope);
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

  JsonNode receipt(PeriodicRunRepository.Slot slot){
    if(!slot.first())return null;
    var receipt=PeriodicAssent.receipt(slot.request(),slot.checkpoint());
    publications.receipt(str(slot.lot().required("scope"),"sourceId"),receipt,credentials);
    return receipt;
  }

  void reconcile(JsonNode grant,String proof,String outcome,JsonNode receipt){
    authority.commit(grant,()->periodicRuns.reconcile(grant,proof,outcome,receipt));
  }

  private void periodicGrant(JsonNode lot,JsonNode grant,boolean reconciliation){
    var scope=lot.required("scope");
    var slot=slot(PeriodicAssent.id(lot,"ingestionRunId"));
    var p=periodicProof(scope);
    require(grant.has("dueAt") && str(grant,"sourceCapability").equals(fetchScope)
        && p.hash().equals(slot.preflightHash()));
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
    credentials=new LotCredentials(Path.of(tokens),cert);
    authority=new MappingAuthority(Path.of(grants),journal,Clock.systemUTC(),tenant,ingestionReader,udpReader,
        MappingDecisions.gateway(publications,credentials,onboardingPath,authorizationPath));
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

  boolean receive(PeriodicPreflight preflight){
    var scope=preflight.scope();
    if(!periodicSource(scope)){
      require(csvEnabled() && !MappingReservation.reserved(checksums,preflight.checksum()));
      checkPeriodicAuthority(preflight);
      return reservations.receive(preflight,csvPartition);
    }
    require(periodicEnabled && periodicProfile.assigned(preflight.scope()));
    checkPeriodicAuthority(preflight);
    return reservations.receive(preflight);
  }

  private void checkPeriodicAuthority(PeriodicPreflight proof){
    MappingAuthority.service(proof.scope(),proof.body(),periodicIdentity.tenant,periodicIdentity.onboarding,
        Set.of(MappingAuthority.PREFLIGHT),periodicIdentity.certificate,MappingAuthority.PREFLIGHT);
    authority.preventive(proof);
  }

  boolean periodicScope(JsonNode scope){
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId");
    return periodicProfile.contains(tenant,source)
        || reservations!=null && reservations.reserved(tenant,source,PeriodicPreflight.nativeChecksum(scope))
            && !csvScope(scope);
  }

  JsonNode preventive(JsonNode scope){
    if(csvScope(scope)){
      require(csvEnabled() && !periodicScope(scope));
      var proof=reservations.read(scope,false);
      checkPeriodicAuthority(proof);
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
    }
  }
  private static void requireCsvGrant(CsvPublication csv,JsonNode grant){
    require(csv.partition().equals(str(grant.required("lot"),"partitionKey"))
        && csv.binding().required("fileProof").equals(grant.required("fileProof"))
        && csv.binding().required("revision").equals(grant.at("/lot/revision")));
    for(var e:csv.proof().body().properties())
      if(!"expiresAt".equals(e.getKey()))require(e.getValue().equals(grant.required(e.getKey())));
  }
  @Override public void verifyHumanGrant(JsonNode lot,String operation,LotRuntime.Renewal renewal){
    var grant=authority.run(lot,LotRuntime.READ).required("recovery");
    require("HUMAN".equals(str(grant,"actorType")) && grant.path("csrfVerified").booleanValue()
        && grant.path("authorized").booleanValue() && operation.equals(str(grant,"operation"))
        && JSON.valueToTree(renewal).equals(grant.required("renewal"))
        && Instant.now().isBefore(Instant.parse(str(grant,"expiresAt"))));
  }
  JsonNode compatibility(JsonNode candidate,JsonNode grant){
    var scope=candidate.at("/mapping/scope");
    require(grant.equals(preventive(scope)));
    var archive=MappingAuthority.candidateArchive(candidate,grant);
    var nativeDoc=candidate.required("publication");
    require(nativeDoc.isObject() && !nativeDoc.has("bundle") && h(candidate).equals(str(grant,"candidateHash")));
    // Reuse the native checksum/profile validation only. This disabled view has no
    // published identity and is never persisted, scheduled or included in H.
    var view=obj().put("sourceStatus","DISABLED").put("publicationId",UNPUBLISHED.toString())
        .put("publicationSequence",1).put("tenantId",str(archive.scope(),"tenant"))
        .put("sourceId",str(archive.scope(),"sourceId")).put("onboardingVersionId",archive.onboardingVersionId())
        .put("checksum",str(nativeDoc,"checksum"));
    view.set("bundle",nativeDoc);
    var activation=publications.mappingPublication(view);
    var periodic=periodicScope(scope)?PeriodicPreflight.of(grant):null;
    var plan=check(activation,candidate.required("mapping"),archive,periodic);
    require(preventive(scope).equals(grant));
    var attestation=authority.attest(candidate,grant);
    if(periodic!=null)reservations.checked(periodic);
    else if(csvScope(scope)){
      var csv=CsvPublication.checked(PeriodicPreflight.of(grant),csvPartition,plan);
      authority.preflightFile(csv.proof());
      reservations.checked(csv);
    }
    return attestation;
  }
  private JsonNode runtimeEnvelope(String path){
    var document=get(path);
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
  private JsonNode get(String path){return publications.mappingDocument(path,credentials,LotRuntime.READ);}
  private void beforeRead(JsonNode lot,JsonNode grant){
    if(grant.has("base") && grant.has("fileProof")){
      requireCsvGrant(csv(lot.required("scope")),grant);
      require(grant.equals(authority.run(lot,LotRuntime.READ)));
    }
  }
  private MappingPlan resolve(JsonNode lot){
    PeriodicPreflight periodic=null;
    if(periodicScope(lot.required("scope"))){
      require(periodicEnabled && periodicProfile.assigned(lot.required("scope")));
      var current=slot(PeriodicAssent.id(lot,"ingestionRunId"));
      require(lot.equals(current.lot()));
      periodic=current.preflight();
      checkPeriodicAuthority(periodic);
    }
    var grant=authority.run(lot,MappingAuthority.EVIDENCE);
    require(grant.has("dueAt")==(periodic!=null));
    var scope=lot.required("scope");
    if(periodic==null){
      boolean dynamic=csvScope(scope);
      require(dynamic==grant.has("base"));
      if(dynamic)requireCsvGrant(csv(scope),grant);
    }
    String ref=escape(str(scope,"bundleRef"));
    var doc=publications.mappingDocument("/api/internal/v1/onboarding/mapping-evidence/resolve?bundleRef="+ref,
        credentials,MappingAuthority.EVIDENCE);
    var archive=MappingAuthority.archive(doc,grant);
    String base="/api/onboarding/v1/runtime/publications/";
    beforeRead(lot,grant);
    var active=publications.mappingPublication(runtimeEnvelope(base+escape(str(scope,"sourceId"))+"/active"));
    beforeRead(lot,grant);
    var publication=runtimeEnvelope(base+"resolve?bundleRef="+ref);
    var published=publications.mappingPublication(publication);
    require(active.enabled() && active.equals(published)
        && published.publicationId().toString().equals(str(publication,"publicationId"))
        && !UNPUBLISHED.equals(published.publicationId()));
    beforeRead(lot,grant);
    var mapping=get("/api/internal/v1/onboarding/mapping-bundles/resolve?bundleRef="+ref);
    var candidate=obj();
    candidate.set("publication",publication.required("bundle"));
    candidate.set("mapping",mapping);
    candidate.set("evidence",without(doc,"attestations"));
    if("CSV".equals(mapping.at("/source/mode").textValue()))
      candidate.set("asset",authority.checkedAsset(str(grant,"candidateHash")));
    require(h(candidate).equals(str(grant,"candidateHash")));
    require("datalake.write".equals(str(grant,"lakeCapability")));
    authority.withdrawals.binding(scope,doc);
    if(periodic!=null){
      require(published.timeZeroReceipt()!=null && published.timeZeroReceipt().toString().equals(str(grant,"receiptId"))
          && fetchScope.equals(str(grant,"sourceCapability")) && "ENABLED".equals(str(publication,"sourceStatus")));
      require(!Instant.parse(str(grant,"expiresAt")).isAfter(authority.verifyPeriodicAttestations(doc,periodic)));
    }
    beforeRead(lot,grant);
    var verified=check(published,mapping,archive,periodic);
    if(periodic!=null)grant.required("listChanges").fieldNames().forEachRemaining(k->require(verified.fields.containsKey(k)));
    require(grant.equals(authority.run(lot,str(grant,"sourceCapability"))));
    require(grant.equals(authority.run(lot,str(grant,"lakeCapability"))));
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
    require(grant.equals(authority.run(lot,LotRuntime.READ)));
    authority.verify(doc,grant,published.publicationId());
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
    String ref=escape(str(scope,"bundleRef"));
    String base="/api/onboarding/v1/runtime/publications/";
    var active=runtimeEnvelope(base+escape(discovery.sourceId())+"/active");
    var historical=runtimeEnvelope(base+"resolve?bundleRef="+ref);
    require("ENABLED".equals(str(active,"sourceStatus")) && discovery.timeZeroReceipt()!=null
        && discovery.equals(publications.mappingPublication(active))
        && discovery.equals(publications.mappingPublication(historical)));
    var doc=publications.mappingDocument("/api/internal/v1/onboarding/mapping-evidence/resolve?bundleRef="+ref,
        credentials,MappingAuthority.EVIDENCE);
    var archive=MappingAuthority.archive(doc,proof.body());
    var mapping=get("/api/internal/v1/onboarding/mapping-bundles/resolve?bundleRef="+ref);
    var candidate=obj();
    candidate.set("publication",historical.required("bundle"));
    candidate.set("mapping",mapping);
    candidate.set("evidence",without(doc,"attestations"));
    require(proof.hash().equals(reservations.read(scope,true).hash()) && h(candidate).equals(str(proof.body(),"candidateHash")));
    check(discovery,mapping,archive,proof);
    authority.withdrawals.binding(scope,doc);
    var validity=authority.verifyPeriodicAttestations(doc,proof);
    checkPeriodicAuthority(proof);
    return validity;
  }

  private MappingPlan check(PublishedActivation activation,JsonNode mapping,MappingPlan.Archive archive,
      PeriodicPreflight periodic){
    var bundle=PublishedExecutionMapper.map(activation.execution());
    var plan=new MappingPlan(mapping,archive,bundle);
    var scope=archive.scope();
    var nativeBundle=activation.execution();
    boolean dynamic=periodic==null && csvScope(scope);
    require((plan.csv || vertical) && plan.csv==activation.once()
        && activation.tenantId().equals(str(scope,"tenant")) && nativeBundle.sourceId().equals(str(scope,"sourceId"))
        && (dynamic?csvEnabled() && plan.csv && PeriodicPreflight.checksum(scope).equals(nativeBundle.checksum())
            :periodic==null?MappingReservation.reserved(checksums,nativeBundle.checksum())
            :verifyDiscovery(activation) && !plan.csv && periodicProfile.matches(activation,scope)
                && periodic.checksum().equals(nativeBundle.checksum()))
        && CanonicalRecordPipeline.bundleRef(nativeBundle).equals(str(scope,"bundleRef"))
        && nativeBundle.bundleVersion().equals(str(scope,"bundleVersion")));
    var published=JSON.<JsonNode>valueToTree(nativeBundle.configuration().get("publishedBundle"));
    checkNative(published,plan);
    if(plan.csv){
      require(bundle.configuration().get("identityFields") instanceof List<?> keys && plan.fields.keySet().containsAll(keys)
          && "INTERNAL_MANAGED_CSV".equals(bundle.acquisitionMode())
          && str(plan.source.path("observed"),"fileHash").equals(bundle.configuration().get("expectedHash")));
    }else{
      var profile=VerticalSourceAdapter.profile(bundle);
      require(VerticalSourceAdapter.MODE.equals(bundle.acquisitionMode()) && profile.snapshot() && profile.snapshotBootstrap()
          && profile.version().equals(str(plan.source,"schemaVersion")));
    }
    publications.mappingPins(nativeBundle);
    return plan;
  }
  static void checkNative(JsonNode b,MappingPlan plan){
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
    var materialization=b.at("/extractionProfile/runtime/udp/materialization");
    var properties=new HashSet<>(materialization.findValuesAsText("propertyIri"));
    for(var leaf:plan.fields.values())require(properties.contains(str(leaf.required("target"),"propertyIri")));
    var relationships=new HashSet<String>();
    var labels=new HashSet<String>();
    for(var rule:b.required("dataAccessPolicies")){
      String label=str(rule,"label");
      require(Set.of("OPEN","ANONYMOUS").contains(label));
      labels.add(label);
      if("RELATIONSHIP".equals(rule.path("scope").textValue()))relationships.add(str(rule,"target"));
    }
    for(var node:mapping.required("nodes"))for(var edge:node.required("path"))
      require(relationships.contains(str(edge,"propertyIri")));
    for(var leaf:plan.fields.values())require(labels.contains(str(leaf,"dataAccessLabel")));
  }
  @Override public MappingPlan verify(JsonNode lot){return resolve(lot);}
  LotCredentials executionCredentials(JsonNode grant,LotRuntime.Dispatch dispatch){
    if(dispatch==LotRuntime.Dispatch.DIRECT)return credentials;
    return credentials.fenced(submit->authority.commit(grant,()->dispatch.start(submit)));
  }
  @Override public LotRuntime.Page page(JsonNode lot,MappingPlan plan,String cursor,LotRuntime.Dispatch dispatch){
    require(plan.execution!=null);
    var grant=authority.run(lot,LotRuntime.READ);
    authority.installed(lot,grant);
    // Only the read phase expects the predecessor. Checkpoint reconciliation expects the promoted lot.
    if(grant.has("dueAt"))require(h(head(lot)).equals(h(grant.required("base"))));
    else if(grant.has("base"))require(grant.required("base").equals(csvHead(csv(lot.required("scope")))));
    require(grant.equals(authority.run(lot,str(grant,"sourceCapability"))));
    if(periodicScope(lot.required("scope")))periodicGrant(lot,grant,false);
    return MappingInput.page(lot,plan,plan.execution,grant,cursor,gateway,executionCredentials(grant,dispatch));
  }
  @Override public LotHandoff.Native metadata(JsonNode lot,int ordinal,ObjectNode row,JsonNode contribution,LotRuntime.Dispatch dispatch){
    require(row.required("ordinal").intValue()==ordinal);
    return LotSource.metadata(lot,row,contribution,(type,object,bytes,key)->{
      var grant=authority.run(lot,LotRuntime.WRITE);
      authority.installed(lot,grant);
      var pos=row.required("position");
      if(!pos.has("snapshot")){
        require(grant.required("fileProof").equals(pos.required("fileProof"))
            && pos.at("/fileProof/unitProfileRef").equals(pos.required("unitProfileRef"))
            && ordinal==Math.addExact(LotFeed.position(pos.required("firstOrdinal")),LotFeed.position(row.required("offset"))));
      }
      String scope=str(grant,"lakeCapability");
      require(grant.equals(authority.run(lot,scope)));
      if(grant.has("dueAt"))periodicGrant(lot,grant,false);
      return gateway.lotRaw(lot,type,object,bytes,key,executionCredentials(grant,dispatch),scope);
    });
  }
  @Override public LotQuality.Evidence evidence(JsonNode lot){
    String base="ingestion:"+h(lot).substring(7)+":";
    return new LotQuality.Evidence(base+"trace",base+"measure",base+"duplicate",base+"original",base+"distinct");
  }
}
