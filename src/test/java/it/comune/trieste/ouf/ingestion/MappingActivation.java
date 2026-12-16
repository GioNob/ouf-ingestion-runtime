package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.Instant;
import java.util.UUID;

/** Exercise both installation entry points without a transport, tokens or source reads. */
final class MappingActivation {
  static ObjectNode candidate(boolean csv){
    var c=MappingExchange.candidate(csv?"liste":"attesa");
    var b=c.withObject("/publication");
    var mapping=c.withObject("/mapping");
    var scope=mapping.withObject("/scope");
    var source=str(scope,"sourceId");
    b.put("bundleId","bundle-"+source).put("status","ACTIVE").put("environment","qa");
    b.withObject("/source").put("acquisitionMode",csv?"MANAGED":"PULL");
    b.putArray("semanticRefs").add("test@1");
    b.withObject("/semanticMapping/sourceType").put("sourceId",source);
    b.withObject("/semanticMapping").putArray("propertyMappings").addObject().put("sourceField","sigla");
    b.putObject("sourceObjectIdentityPolicy").putArray("sourceFields").add(csv?"sigla":"id");
    var runtime=b.withObject("/extractionProfile/runtime");
    var exec=runtime.withObject("/execution");
    for(String k:new String[]{"sourceSchemaId","sourceSchemaVersion","semanticPublicationSetRef","observationPolicy"})
      exec.put(k,"test");
    exec.put("adapterRuntimeVersion","1.0.0");
    var sync=b.putObject("syncProfile").put("bootstrap","FULL_SNAPSHOT");
    if(csv){
      exec.put("adapterId","managed-tabular-v1").put("acquisitionMode","INTERNAL_MANAGED_CSV")
          .put("adapterProfileRef","adapter://managed-tabular/1");
      runtime.put("stagingRef","test:csv").set("contentHash",c.at("/evidence/model/source/observed/fileHash"));
    }else{
      b.put("bindingRef","gateway://sources/test");
      exec.put("adapterId",VerticalSourceAdapter.ID).put("acquisitionMode",VerticalSourceAdapter.MODE)
          .put("adapterProfileRef","adapter://vertical-source/1");
      exec.withObject("/readParameters/api").put("collection","test").put("pageSize",10)
          .put("deltaMode","SNAPSHOT").put("fieldsSha256","a".repeat(64))
          .set("schemaVersion",mapping.at("/source/schemaVersion"));
      b.withObject("/extractionProfile/sync").put("mode","SNAPSHOT").put("bootstrap","SNAPSHOT")
          .put("retention","PT1H").put("maxLateness","PT0S").put("deletions","SNAPSHOT_ABSENCE")
          .put("epoch","test").put("pageSize",10).putArray("deltaModes").add("SNAPSHOT");
      sync.put("incremental","SNAPSHOT_DIFF").put("pageSize",10).put("pollInterval","PT1M")
          .put("retryBackoffSeconds",5).putObject("operationalPolicy").put("timeZone","Europe/Rome")
          .put("misfireToleranceSeconds",60).put("sourceTimeoutSeconds",30).put("maxRetryAttempts",3)
          .put("maxRetryElapsedSeconds",300).put("incidentDedupWindowSeconds",300)
          .put("operationalVisibilityClass","TENANT_OPERATIONAL").put("operationalRetentionDays",30);
    }
    b.put("checksum",h(b));
    scope.put("bundleRef",str(b,"bundleId")+":"+str(b,"bundleVersion")+":"+str(b,"checksum"));
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    c.withObject("/evidence").set("bundleHash",mapping.required("bundleHash"));
    return c;
  }

  static class Gateway extends PublicationGatewayClient {
    final ObjectNode evidence,mapping,active,resolved;
    Gateway(ObjectNode c,String tenant){
      this(c,tenant,(request,handler)->{throw new AssertionError();});
    }
    Gateway(ObjectNode c,String tenant,Transport transport){
      super(JSON,"https://test.invalid","unused",tenant,transport);
      evidence=c.withObject("/evidence").deepCopy();
      mapping=c.withObject("/mapping").deepCopy();
      var b=c.required("publication");
      active=obj().put("tenantId",tenant).put("sourceId",str(b.path("source"),"sourceId"))
          .put("sourceStatus","ENABLED").put("onboardingVersionId",str(b,"createdFromOnboardingVersion"))
          .put("publicationId",UUID.randomUUID().toString()).put("publicationSequence",7)
          .put("checksum",str(b,"checksum"));
      active.set("bundle",b.deepCopy());
      resolved=active.deepCopy().put("bundle",b.toPrettyString());
    }
    JsonNode grant;
    @Override JsonNode mappingDocument(String path,LotCredentials credentials,String scope,String lotState){
      if(path.startsWith("/api/internal/v1/onboarding/ingestion-decision?"))return MappingExchange.answer("ONBOARDING",grant);
      if(path.startsWith("/api/internal/v1/authorization/ingestion-decision?"))return MappingExchange.answer("AUTHORIZATION",grant);
      if(path.contains("/mapping-evidence/"))return evidence;
      if(path.contains("/mapping-bundles/"))return mapping;
      if(path.endsWith("/active"))return active;
      if(path.contains("/publications/resolve?"))return resolved;
      throw new AssertionError(path);
    }
    @Override void mappingPins(ExecutionBundle bundle){check(bundle.configuration().containsKey("pinnedReferences"));}
  }

  static void run(Path dir)throws Exception{
    exercise(dir,true);
    exercise(dir,false);
  }
  private static void denied(Runnable action,String code){
    try{action.run();throw new AssertionError("Expected "+code);}
    catch(IllegalArgumentException refusal){check(code.equals(refusal.getMessage()));}
  }
  private static void exercise(Path dir,boolean csv)throws Exception{
    var c=candidate(csv);
    var grant=MappingExchange.grant(c,Instant.now().plusSeconds(3600).toString());
    var scope=grant.required("scope");
    String tenant=str(scope,"tenant"),checksum=str(c.path("publication"),"checksum");
    var gateway=new Gateway(c,tenant);
    gateway.grant=grant;
    String id=str(gateway.active,"publicationId"),other=UUID.randomUUID().toString();
    var preventive=without(grant,"events");
    Files.write(dir.resolve(h(scope).substring(7)+".preflight"),canonical(preventive));
    var path=dir.resolve(h(scope).substring(7)+".json");
    var installation=new MappingInstallation(gateway,null,dir.toString(),2000000,dir.toString(),
        dir.toString(),"unused",checksum,tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    // The v1 decoder still requires an envelope with an object-valued bundle.
    check(gateway.mappingPublication(gateway.active).enabled());
    denied(()->gateway.mappingPublication(gateway.resolved),"ING_PUBLICATION_INVALID");
    denied(()->gateway.mappingPublication(c.required("publication")),"ING_PUBLICATION_INVALID");
    var wrapped=c.deepCopy();
    wrapped.set("publication",gateway.active);
    rejects(()->installation.compatibility(wrapped,grant.deepCopy().put("candidateHash",h(wrapped))));
    rejects(()->installation.authority.valid(scope));
    var local=installation.compatibility(c,preventive);
    check(str(local,"attestationRef").equals("ingestion:"+h(c).substring(7)));
    check(local.equals(installation.compatibility(c,preventive)));
    grant.put("publicationId",id);
    var udp=((ObjectNode)local.deepCopy()).put("consumer","UDP").put("attestationRef","synthetic:udp");
    gateway.evidence.putArray("attestations").add(local.deepCopy()).add(udp);
    grant.putObject("attestationRefs").put("INGESTION_RUNTIME",str(local,"attestationRef")).put("UDP",str(udp,"attestationRef"));
    ObjectNode lot=fixture("esempi/esito").required("lot").deepCopy();
    lot.set("scope",scope);
    lot.set("bundleHash",grant.required("bundleHash"));
    grant.set("lot",lot);
    if(csv){
      var proof=grant.putObject("fileProof").put("fileHash",str(c.at("/evidence/model/source/observed"),"fileHash"))
          .put("onboardingVersionId",str(c.path("mapping"),"onboardingVersionId"));
      proof.set("unitProfileRef",c.at("/evidence/model/source/unitProfileRef"));
    }
    grant.put("udpInstalled",true).put("sourceCapability","source").put("lakeCapability","datalake.write")
        .put("snapshotGeneration",1).put("scopeId",UUID.randomUUID().toString()).putObject("listChanges");
    for(var stream:grant.required("events"))((ObjectNode)stream.get(0)).put("effectiveAt",Instant.now().minusSeconds(10).toString());
    MappingExchange.project(installation.authority,grant,c.required("evidence"));
    grant.putArray("capabilities").add(LotRuntime.READ).add(MappingAuthority.EVIDENCE).add("source").add("datalake.write");
    Files.write(path,canonical(grant));
    check(installation.authority.valid(scope).equals(grant));
    var command=obj();
    command.set("lot",lot);
    rejects(()->installation.authority.confirmCommand(command));
    var control=dir.resolve(h(scope).substring(7)+".control");
    var before=Files.readAllBytes(control);
    check(!parse(before).has("installed"));
    String original=str(gateway.resolved,"bundle");
    gateway.resolved.put("bundle",original.replace("\"qa\"","\"qb\""));
    denied(()->installation.verify(lot),"ING_PUBLICATION_HASH_MISMATCH");
    gateway.resolved.put("bundle",original+" {}");
    denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    gateway.resolved.put("bundle",original).put("publicationId",other);
    denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    if(!csv){
      // The current execution grant pins the publication UUID.
      gateway.active.put("publicationId",other);
      denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
      gateway.active.put("publicationId",id);
    }
    gateway.resolved.put("publicationId",id);
    // Both native checksums pass. H(candidate) must refuse before mapping schema validation.
    gateway.mapping.put("extra",true);
    denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    gateway.mapping.remove("extra");
    Files.write(path,canonical(grant.deepCopy().put("publicationId",other)));
    denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    // A replacement grant and matching evidence cannot forge the saved local attestation.
    var changed=grant.deepCopy();
    var decision=gateway.evidence.withObject("/nativeDecision");
    String challenge=str(decision,"challengeId");
    decision.put("challengeId",UUID.randomUUID().toString());
    var modified=c.deepCopy();
    modified.set("evidence",without(gateway.evidence,"attestations"));
    changed.put("candidateHash",h(modified)).put("evidenceHash",h(modified.required("evidence")));
    String forged="ingestion:"+h(modified).substring(7);
    changed.withObject("/attestationRefs").put("INGESTION_RUNTIME",forged);
    gateway.evidence.withObject("/attestations/0").put("attestationRef",forged);
    gateway.grant=changed;
    Files.write(path,canonical(changed));
    denied(()->installation.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    gateway.grant=grant;
    decision.put("challengeId",challenge);
    gateway.evidence.withObject("/attestations/0").put("attestationRef",str(local,"attestationRef"));
    Files.write(path,canonical(grant));
    check(java.util.Arrays.equals(before,Files.readAllBytes(control)));
    var plan=installation.verify(lot);
    check(plan.csv==csv && id.equals(plan.execution.configuration().get("publicationId")));
    installation.authority.installed(lot,grant);
    denied(()->installation.authority.installed(lot,grant.deepCopy().put("publicationId",other)),
        "ING_MAPPING_BUNDLE_INVALID");
    var installed=Files.readAllBytes(control);
    check(h(c).equals(parse(installed).at("/installed/candidateHash").textValue()));
    var restarted=new MappingInstallation(gateway,null,dir.toString(),2000000,dir.toString(),
        dir.toString(),"unused",checksum,tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",true);
    check(restarted.verify(lot).execution.equals(plan.execution));
    if(csv){
      // Even a well-formed proof with a fresh journal checksum must still match H(CHECK).
      var assetKey=arr().add("csv-asset").add(h(c));
      restarted.journal.control(assetKey,state->{
        var hashes=state.withArray("/asset/rowHashes");
        hashes.add(hashes.remove(0));
        return null;
      });
      denied(()->restarted.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
      restarted.journal.control(assetKey,state->state.set("asset",c.required("asset")));
      check(restarted.verify(lot).execution.equals(plan.execution));
    }
    // Even two consistent runtime reads cannot replace the first installation on replay.
    gateway.active.put("publicationId",other);
    gateway.resolved.put("publicationId",other);
    denied(()->restarted.verify(lot),"ING_MAPPING_BUNDLE_INVALID");
    check(java.util.Arrays.equals(installed,Files.readAllBytes(control)));
  }
  public static void main(String[] args)throws Exception{
    run(Files.createTempDirectory("mapping-activation"));
    System.out.println("OK native CSV and SCHEMA preflight, activation, mismatch, replay and v1 decoding");
  }
}
