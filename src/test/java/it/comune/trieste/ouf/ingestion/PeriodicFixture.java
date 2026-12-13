package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** Synthetic Onboarding responses. Decode, CHECK, journal and discovery use the runtime code. */
final class PeriodicFixture extends PublicationGatewayClient {
  final ObjectNode candidate,active,historical,evidence;
  final PeriodicPreflight proof;
  final PeriodicProfile profile;
  final String tenant,source;

  PeriodicFixture() {
    this(MappingExchange.candidate("attesa"),3600);
  }

  static PeriodicFixture slot() {
    var candidate=MappingExchange.candidate("attesa");
    String source="slot-"+UUID.randomUUID();
    candidate.withObject("/publication/source").put("sourceId",source);
    candidate.withObject("/mapping/scope").put("sourceId",source);
    var model=candidate.withObject("/evidence/model");
    var profile=model.withObject("/source").put("sourceId",source);
    String basis=h(without(model,"result"));
    for(var ref:java.util.List.of(model.withObject("/result"),candidate.withObject("/mapping/model"))){
      ref.withObject("/binding").put("profileHash",h(profile)).put("basisHash",basis);
      ref.withObject("/approval").put("basisHash",basis);
    }
    return new PeriodicFixture(candidate,21600);
  }

  private PeriodicFixture(ObjectNode candidate,long validitySeconds) {
    super(JSON,"https://test.invalid","unused",str(candidate.at("/mapping/scope"),"tenant"),
        (request,handler)->{throw new AssertionError("Unexpected transport");});
    this.candidate=candidate;
    var mapping=candidate.withObject("/mapping");
    var scope=mapping.withObject("/scope");
    tenant=str(scope,"tenant");
    source=str(scope,"sourceId");
    var b=candidate.withObject("/publication");
    b.put("bundleId","bundle-"+source).put("status","ACTIVE").put("bindingRef","gateway://sources/test");
    b.withObject("/source").put("acquisitionMode","PULL").put("sourceKind","EXTERNAL_API");
    b.putArray("semanticRefs").add("test@1");
    b.withObject("/semanticMapping/sourceType").put("sourceId",source);
    b.withObject("/semanticMapping").putArray("propertyMappings").addObject().put("sourceField","sigla");
    b.putObject("sourceObjectIdentityPolicy").putArray("sourceFields").add("id");
    var exec=b.withObject("/extractionProfile/runtime/execution");
    exec.put("adapterId",VerticalSourceAdapter.ID).put("adapterRuntimeVersion","1.0.0")
        .put("adapterProfileRef","adapter://vertical-source/1").put("acquisitionMode",VerticalSourceAdapter.MODE)
        .put("sourceSchemaId","test").put("sourceSchemaVersion","test").put("observationPolicy","test");
    exec.withObject("/readParameters/api").put("collection","test").put("pageSize",10)
        .put("deltaMode","SNAPSHOT").put("fieldsSha256","a".repeat(64))
        .set("schemaVersion",mapping.at("/source/schemaVersion"));
    b.withObject("/extractionProfile/sync").put("mode","SNAPSHOT").put("bootstrap","SNAPSHOT")
        .put("retention","PT1H").put("maxLateness","PT0S").put("deletions","SNAPSHOT_ABSENCE")
        .put("epoch","test").put("pageSize",10).putArray("deltaModes").add("SNAPSHOT");
    b.putObject("syncProfile").put("bootstrap","FULL_SNAPSHOT").put("incremental","SNAPSHOT_DIFF")
        .put("pageSize",10).put("pollInterval","PT2M").put("retryBackoffSeconds",5)
        .putObject("operationalPolicy").put("timeZone","Europe/Rome").put("misfireToleranceSeconds",60)
        .put("sourceTimeoutSeconds",30).put("maxRetryAttempts",3).put("maxRetryElapsedSeconds",300)
        .put("incidentDedupWindowSeconds",300).put("operationalVisibilityClass","TENANT_OPERATIONAL")
        .put("operationalRetentionDays",30);
    b.put("checksum",h(b));
    scope.put("bundleRef",str(b,"bundleId")+":"+str(b,"bundleVersion")+":"+str(b,"checksum"));
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    candidate.withObject("/evidence").set("bundleHash",mapping.required("bundleHash"));
    evidence=candidate.withObject("/evidence").deepCopy();
    var expiry=Instant.now().plusSeconds(validitySeconds).truncatedTo(ChronoUnit.MILLIS);
    var p=without(MappingExchange.grant(candidate,expiry.toString()),"events")
        .put("gatewayCertificateSha256",h(arr().add("synthetic")));
    proof=PeriodicPreflight.of(p);
    profile=new PeriodicProfile(tenant,obj().set(source,obj().put("typeCode","MOD")
        .put("collection","test").put("bindingRef","gateway://sources/test")).toString());
    active=obj().put("tenantId",tenant).put("sourceId",source).put("sourceStatus","ENABLED")
        .put("publicationId",UUID.randomUUID().toString()).put("publicationSequence",1)
        .put("onboardingVersionId",str(b,"createdFromOnboardingVersion")).put("checksum",proof.checksum());
    active.set("bundle",b.deepCopy());
    active.putObject("timeZeroConfirmation").put("tenantId",tenant).put("collection","test")
        .put("publicationRef",str(scope,"bundleRef")).put("receiptId",UUID.randomUUID().toString());
    historical=active.deepCopy().put("bundle",b.toString());
  }

  MappingInstallation replica(Path directory,PeriodicReservationRepository reservations) {
    return replica(directory,reservations,this);
  }

  MappingInstallation replica(Path directory,PeriodicReservationRepository reservations,PublicationGatewayClient client) {
    String dir=directory.toString();
    var installation=new MappingInstallation(client,null,dir,2000000,dir,dir,"unused","",tenant,"reader-i",
        "reader-u","/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    var identity=new MappingServiceIdentity(null,"owner","other",str(proof.body(),"gatewayCertificateSha256"),tenant);
    installation.configurePeriodic(profile,reservations,identity,true,true);
    return installation;
  }

  void attest(JsonNode local) {
    var udp=((ObjectNode)local.deepCopy()).put("consumer","UDP").put("attestationRef",UUID.randomUUID().toString());
    evidence.putArray("attestations").add(local).add(udp);
  }

  void veto(MappingInstallation recipient,boolean decision) {
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("sequence",1)
        .put("tenant",tenant).put("sourceId",source).put("bundleRef",str(proof.scope(),"bundleRef"))
        .put("version",str(evidence,"onboardingVersionId")).put("effectiveAt",Instant.now().toString());
    if(decision)event.put("producer","AUTHORIZATION").put("operation","MAPPING_READ")
        .put("scope",arr().add("MAPPING_READ").add(str(event,"bundleRef")).add("reader-i").toString())
        .put("decisionRef","test:deny").put("allowed",false).put("freshUntil",proof.expiresAt().toString())
        .put("withdrawalHead",0).put("authorityVersion",1).set("configRevision",evidence.required("configRevision"));
    recipient.authority.withdrawals.exchange(decision?"AUTHORIZATION":"ONBOARDING",decision,false,event,str(event,"eventId"));
  }

  @Override JsonNode mappingDocument(String path,LotCredentials credentials,String scope) {
    if(path.endsWith("/active"))return active;
    if(path.contains("/publications/resolve?"))return historical;
    if(path.contains("/mapping-evidence/"))return evidence;
    if(path.contains("/mapping-bundles/"))return candidate.required("mapping");
    throw new AssertionError(path);
  }

  @Override void mappingPins(ExecutionBundle bundle) {
    if(!bundle.configuration().containsKey("pinnedReferences"))throw new AssertionError();
  }
}
