package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import static it.comune.trieste.ouf.ingestion.LotVectors.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;

final class MappingExchange {
  static ObjectNode position(MappingPlan plan,JsonNode lot){
    var pos=obj().put("acquiredAt","2026-01-01T00:00:00Z");
    pos.set("unitProfileRef",plan.source.required("unitProfileRef"));
    pos.putObject("contractRefs").put("sourceSchemaRef",str(plan.bundle.path("source"),"sourceSchemaRef"))
        .put("bundleRef",str(lot.path("scope"),"bundleRef")).put("adapterProfileRef","synthetic:adapter")
        .put("authorityPolicyRef",str(plan.bundle,"authorityPolicyRef")).put("semanticPublicationSetRef","synthetic:catalog");
    pos.putArray("labels").addObject().put("labelId","OPEN");
    if(!plan.csv)pos.putObject("snapshot").put("generation",1).put("scopeId",str(lot,"ingestionRunId"))
        .put("epoch","synthetic").put("collection","synthetic").put("schemaVersion",str(plan.source,"schemaVersion"))
        .put("snapshotAt","2026-01-01T00:00:00Z");
    return pos;
  }
  static byte[] item(JsonNode properties,int ordinal){
    var item=obj().put("op","UPSERT").put("changedAt","2026-01-01T00:00:00Z")
        .put("revision",3).put("id","r"+ordinal);
    item.set("properties",properties);
    return canonical(item);
  }
  static LotHandoff.Native metadata(JsonNode lot,ObjectNode row,JsonNode c){
    return LotSource.metadata(lot,row,c,(type,object,bytes,key)->{
      check(digest(bytes).equals(str(row,"rawHash")));
      if(row.has("rootId"))check(str(LotSource.tree(bytes),"id").equals(str(row,"rootId")));
      return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(canonical(arr().add(key))))
          .put("contentHash",digest(bytes)).put("state","VERIFIED").put("durable",true).put("typeCode",type);
    });
  }
  static void pairs(){
    var p=plan("attesa");
    var lot=fixture("esempi/esito").required("lot");
    var state=obj();
    state.set("lot",lot);
    var bundle=(ObjectNode)p.bundle.deepCopy();
    bundle.withObject("/include/1/codelist").put("criterion","PAIR").put("descriptionField","/nome");
    state.set("bundle",bundle);
    var rows=state.putArray("rows");
    var handoffs=state.putArray("handoffs");
    for(String name:List.of(" Alfa ","Alfa","Beta")){
      int ordinal=rows.size();
      var raw=obj().put("sigla","M"+ordinal).put("tono"," Z ").put("codice","E"+ordinal).put("nome",name);
      var row=new LotCells(p,Map.of()).read(item(raw,ordinal),true)
          .put("ordinal",ordinal).put("page",0).put("offset",ordinal);
      row.set("position",position(p,lot));
      var items=row.putArray("items");
      for(var c:row.path("contributions")){
        items.add(handoffs.size());
        handoffs.add(LotHandoff.build(p,lot,row,c,metadata(lot,row,c)).message());
      }
      rows.add(row);
    }
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","synthetic:distinct");
    state.set("references",JSON.valueToTree(refs));
    var outcome=LotQuality.measure(bundle,lot,rows,handoffs,refs,state.putObject("evidence"));
    state.set("outcome",outcome);
    check(outcome.at("/measures/1/coverage/ambiguous").asInt()==1
        && outcome.at("/measures/1/coverage/ambiguousRows").asInt()==3);
    var command=obj().put("field","/tono").put("criterion","PAIR").put("period","atemporal")
        .put("outcomeHash",str(outcome,"outcomeHash")).put("distinctRef","synthetic:distinct")
        .put("distinctHash",fixture("esempi/esito").at("/reviews/0/distinctHash").asText());
    command.set("lot",lot);
    rejects(()->LotDistinct.resolve(command,state,Set.of("/tono")));
    var values=LotDistinct.resolve(command,state,Set.of("/tono","/nome")).required("values");
    check(values.size()==2 && "Alfa".equals(values.at("/0/description").asText())
        && values.at("/0/count").asInt()==2 && values.at("/1/count").asInt()==1);
    rows.remove(2);
    rejects(()->LotDistinct.resolve(command,state,Set.of("/tono","/nome")));
  }
  private static JsonNode vector(String name,String pin)throws Exception{
    String input=System.getenv("OUF_EXCHANGE_VECTORS");
    try(var in=input==null?MappingExchange.class.getResourceAsStream("/exchange42/"+name+".json"):
        Files.newInputStream(Path.of(input,name+".json"))){
      var value=parse(in.readAllBytes());
      check(h(value).equals("sha256:"+pin));
      return value;
    }
  }
  static void controls(Path dir)throws Exception{
    var w=vector("withdrawals","2d1b3d08e8be7723e24301f7aedde01ac3909989ce89cac43eef3be0cad9c38b");
    var g=vector("row-model-exchange","a2ecf2a3d124feec44e5a82a93064c2d65d825c3d8e460c7bc690584175c38ba");
    var b=vector("ths-api","7fd05c34cdbbe375b432066819929259581ceee7ad6c3368e6691ddde58acbe6");
    var l=vector("lot-control","edae37df0bc824bedebcb1478cc7983f3d3c16e5093015903e6abeee8178e9e1");
    var grant=w.at("/ingestionCheck/grant");
    var scope=grant.required("scope");
    var candidate=(ObjectNode)b.deepCopy();
    candidate.withObject("/evidence").remove("attestations");
    check(h(candidate).equals(g.at("/preflight/candidateHash").asText()));
    var archive=MappingAuthority.candidateArchive(candidate,grant);
    var plan=new MappingPlan(candidate.required("mapping"),archive);
    rejects(()->MappingInstallation.checkNative(candidate.required("publication"),plan));
    var store=new LotJournal(dir,2000000);
    var clock=java.time.Clock.fixed(java.time.Instant.parse(str(w,"clock")),java.time.ZoneOffset.UTC);
    MappingDecisions.Reader answers=(owner,key)->w.at("/ingestionCheck/answers/"+("ONBOARDING".equals(owner)?0:1));
    var authority=new MappingAuthority(dir,store,clock,str(scope,"tenant"),"synthetic-i","synthetic-u",answers);
    var inbox=authority.withdrawals;
    Files.write(dir.resolve(h(scope).substring(7)+".json"),canonical(grant));
    for(int i:List.of(0,2,1)){
      var event=w.at("/decisions/"+i+"/body");
      var ack=inbox.exchange(str(event,"producer"),true,false,event,str(event,"eventId"));
      check(h(event).equals(str(ack,"bodyHash")));
      if(i==2)rejects(()->authority.valid(scope));
    }
    check(grant.equals(authority.valid(scope)));
    inbox.binding(scope,candidate.required("evidence"));
    rejects(()->inbox.binding(scope,((ObjectNode)candidate.required("evidence").deepCopy()).put("configRevision",9)));
    var expired=new MappingAuthority(dir,store,java.time.Clock.fixed(java.time.Instant.parse(str(grant,"expiresAt")),
        java.time.ZoneOffset.UTC),str(scope,"tenant"),"synthetic-i","synthetic-u",answers);
    rejects(()->expired.valid(scope));
    var overlong=((ObjectNode)w.at("/decisions/1/body").deepCopy()).put("freshUntil","2026-01-03T00:00:00Z");
    rejects(()->inbox.exchange("AUTHORIZATION",true,false,overlong,str(overlong,"eventId")));
    // Another content for a decision already received: its source waits until the right one is sent again.
    rejects(()->authority.valid(scope));
    var deny=w.at("/decisions/3/body");
    inbox.exchange("AUTHORIZATION",true,false,deny,str(deny,"eventId"));
    rejects(()->authority.valid(scope));
    var gapDir=Files.createDirectory(dir.resolve("gap"));
    var gap=new MappingWithdrawals(new LotJournal(gapDir,2000000),clock,str(scope,"tenant"),"synthetic-i","synthetic-u");
    gap.exchange("AUTHORIZATION",true,false,deny,str(deny,"eventId"));
    var prior=w.at("/decisions/1/body");
    gap.exchange("AUTHORIZATION",true,false,prior,str(prior,"eventId"));
    rejects(()->gap.check(scope,0));
    var first=w.at("/withdrawals/0");
    var second=w.at("/withdrawals/1/body");
    String id=str(first.required("body"),"eventId");
    check(inbox.exchange("ONBOARDING",false,true,first.required("lookup"),id).equals(first.required("absent")));
    var right=w.at("/decisions/1/body");
    inbox.exchange("AUTHORIZATION",true,false,right,str(right,"eventId"));
    inbox.receive(second,str(second,"eventId"));
    rejects(()->inbox.exchange("ONBOARDING",false,true,first.required("lookup"),id));
    var independent=((ObjectNode)scope.deepCopy()).put("bundleRef","other");
    rejects(()->inbox.check(independent,0));
    check(inbox.receive(first.required("body"),id).equals(first.at("/acks/INGESTION_RUNTIME")));
    inbox.check(independent,2);
    rejects(()->inbox.check(independent,3));
    check(inbox.exchange("ONBOARDING",false,true,first.required("lookup"),id).equals(first.at("/replay/INGESTION_RUNTIME")));
    var legacyDir=Files.createDirectory(dir.resolve("legacy"));
    var legacy=new LotJournal(legacyDir,2000000);
    legacy.control(arr().add("V61").add(str(scope,"tenant")).add(str(scope,"sourceId")),s->{
      s.putObject("withdrawn").put(str(scope,"bundleRef"),id);
      s.putObject("events").set(id,first.required("body"));
      return null;
    });
    var migrated=new MappingWithdrawals(legacy,clock,str(scope,"tenant"),"synthetic-i","synthetic-u");
    check(migrated.exchange("ONBOARDING",false,true,first.required("lookup"),id).equals(first.at("/replay/INGESTION_RUNTIME")));
    rejects(()->migrated.check(scope,1));
    var collision=((ObjectNode)first.required("body").deepCopy()).put("sourceId","other");
    try{inbox.receive(collision,id);throw new AssertionError();}
    catch(MappingWithdrawals.Collision expected){}
    rejects(()->inbox.exchange("ONBOARDING",false,true,first.required("lookup"),id));
    rejects(()->inbox.check(independent,2));
    var raw=l.required("raw");
    var request=raw.required("request");
    var headers=ExecutionGatewayClient.lotHeaders("/api/internal/v1/lake/objects",request,str(request,"idempotencyKey"),null);
    check("ouf.raw-receipt.v2".equals(headers.get("X-OUF-Lake-Receipt")));
    rejects(()->ExecutionGatewayClient.lotHeaders("/api/internal/v1/lake/objects",request,"raw:"+"a".repeat(64),null));
    var api=l.at("/handoff/body");
    String apiKey=str(api.required("item"),"handoffId");
    check(ExecutionGatewayClient.lotHeaders(LotRuntime.HANDOFF,api,apiKey,null).isEmpty());
    String fileHash=str(l.required("asset"),"fileHash");
    rejects(()->ExecutionGatewayClient.lotHeaders(LotRuntime.HANDOFF,api,apiKey,fileHash));
    var csv=(ObjectNode)api.deepCopy();
    csv.withObject("/payload").remove("apiObservation");
    String key="handoff:"+"b".repeat(64);
    rejects(()->ExecutionGatewayClient.lotHeaders(LotRuntime.HANDOFF,csv,key,null));
    check(ExecutionGatewayClient.lotHeaders(LotRuntime.HANDOFF,csv,key,fileHash).equals(Map.of("X-OUF-File-Hash",fileHash)));
    byte[] original="id;omitted\n1;A\n".getBytes(StandardCharsets.UTF_8);
    String frozen=digest(original);
    ExecutionGatewayClient.verifyCsv(original,original.length,frozen);
    original[original.length-2]='B';
    rejects(()->ExecutionGatewayClient.verifyCsv(original,original.length,frozen));
    String type=str(request,"typeCode"),hash=str(request,"contentHash");
    LotSource.verifiedRaw(raw.required("compacted"),type,hash);
    rejects(()->LotSource.verifiedRaw(raw.required("withoutHeader"),type,hash));
    rejects(()->LotSource.verifiedRaw(raw.required("compacted"),type,h(obj())));
    var state=obj();
    state.set("lot",api.required("lot"));
    state.putArray("handoffs").add(api);
    state.withObject("/jobs/item-0").put("receipt",str(l.at("/handoff/ack"),"receiptRef"))
        .set("occurrenceRef",l.at("/resolution/decisions/0/entry/occurrenceRef"));
    var applied=l.at("/resolution/branches/2/response");
    var entry=(ObjectNode)l.at("/resolution/feed/items/0").deepCopy();
    check(LotFeed.terminal(state,0,entry,applied));
    for(String k:List.of("handoff_id","source_id","ingestion_run_id","content_hash"))
      rejects(()->LotFeed.conclusion(state,0,((ObjectNode)applied.deepCopy()).put(k,"bad")));
    check("TERMINAL_DISCARD".equals(str(LotFeed.conclusion(state,0,l.at("/resolution/branches/1/response")),"disposition")));
  }
  static void raw(){
    pairs();
    var p=plan("attesa");
    var lot=fixture("esempi/esito").required("lot");
    check(ExecutionGatewayClient.feedPath(lot,"0").equals("/api/internal/v1/handoff-outcomes?sourceId=prisma-gestione"
        +"&ingestionRunId=bdfdcd04-809f-51d1-af67-eef88eb20adb&after=0&limit=100"));
    rejects(()->ExecutionGatewayClient.feedPath(lot,""));
    var receipt=obj().put("durable",true).put("typeCode","MOD").put("contentHash",h(lot)).put("state","VERIFIED")
        .put("objectRef","lake://bdfdcd04-809f-51d1-af67-eef88eb20adb");
    check(LotSource.verifiedRaw(receipt,"MOD",h(lot)).equals(str(receipt,"objectRef")));
    rejects(()->LotSource.verifiedRaw(receipt,"other",h(lot)));
    rejects(()->LotSource.verifiedRaw(receipt.put("state","PENDING"),"MOD",h(lot)));
    var bytes=item(fixture("lotto-sintetico").at("/records/1"),7);
    var raw=new String(bytes,StandardCharsets.UTF_8);
    var page=("{\"items\":[ "+raw+", "+raw+" ],\"next\":null}").getBytes(StandardCharsets.UTF_8);
    check(Arrays.equals(bytes,LotSource.originals(page).get(1)));
    var row=new LotCells(p,Map.of()).read(bytes,true).put("ordinal",7).put("page",0).put("offset",0);
    row.set("position",position(p,lot));
    check(" Z ".equals(row.at("/original/tono").textValue()) && "r7".equals(str(row,"rootId")));
    var ids=new HashSet<String>();
    for(var c:row.path("contributions")){
      var n=metadata(lot,row,c);
      var entry=LotHandoff.build(p,lot,row,c,n);
      var payload=entry.message().required("payload");
      check(ids.add(str(payload,"handoffId")) && n.handoffId().matches("api:[a-f0-9]{64}"));
      check(h(payload).equals(entry.message().at("/item/payloadHash").textValue()));
      var o=payload.required("lotOccurrence");
      check(o.size()==5 && o.path("ordinal").intValue()==7 && o.required("indices").isEmpty());
      var key=LotHandoff.key(lot,p.source.required("unitProfileRef"),o);
      check(n.sourceObjectId().equals("record".equals(str(o,"node"))?"r7":key));
      check(!key.equals(LotHandoff.key(lot,p.source.required("unitProfileRef"),((ObjectNode)o.deepCopy()).put("ordinal",8))));
    }
    check(ids.size()==2);
    var lists=plan("liste");
    ObjectNode fileLot=lot.deepCopy();
    fileLot.set("scope",lists.bundle.required("scope"));
    fileLot.set("bundleHash",lists.bundle.required("bundleHash"));
    var csv=new LotCells(lists,Map.of()).read(canonical(obj().put("sigla","M01").put("lista"," L ").put("voce"," 01 ")))
        .put("ordinal",0);
    csv.set("position",position(lists,fileLot));
    var c=csv.at("/contributions/0");
    var values=LotHandoff.build(lists,fileLot,csv,c,metadata(fileLot,csv,c)).message().at("/payload/canonicalPayload");
    check("L".equals(str(values,"urn:ns:dcterms:identifier")) && "01".equals(str(values,"urn:fixture:prisma:voce")));
  }

  // Mirror RowPublication.candidate independently of the consumer's Archive record.
  static ObjectNode candidate(String name){
    var plan=plan(name);
    ObjectNode b=plan.bundle.deepCopy();
    var review=fixture("casi-riferimento/"+name);
    ObjectNode model=review.required("model").deepCopy();
    String decisionId="72aeb317-2217-48aa-a021-606e400c2131";
    String thsId=plan.csv?decisionId:"5118e7e1-a609-4b6a-84ca-7684f6230ee6";
    String receipt="ths:row-model:"+thsId;
    model.withObject("/result/approval").put("receiptRef",receipt);
    b.withObject("/model/approval").put("receiptRef",receipt);
    b.put("bundleHash",h(without(b,"bundleHash")));

    var candidate=obj();
    var nativeBundle=candidate.putObject("publication").put("createdFromOnboardingVersion",str(b,"onboardingVersionId"))
        .put("configurationHash",str(b,"configurationHash")).put("bundleVersion",str(b.path("scope"),"bundleVersion"));
    nativeBundle.putObject("source").put("sourceId",str(b.path("scope"),"sourceId"));
    nativeBundle.putObject("changeRepresentationProfile").put("mode","FULL_SNAPSHOT");
    candidate.set("mapping",b);
    if(plan.csv){
      var asset=candidate.putObject("asset");
      asset.set("fileHash",model.at("/source/observed/fileHash"));
      asset.set("unitProfileRef",model.at("/source/unitProfileRef"));
      asset.putArray("rowHashes")
          .add(h(obj().put("sigla","M01").put("lista","A").put("voce","X")))
          .add(h(obj().put("sigla","M02").put("lista","B").put("voce","X")));
      asset.putArray("rowGroups").add("all").add("all");
    }
    var doc=candidate.putObject("evidence");
    doc.putArray("contracts").add("ouf.row-model.v2").add("ouf.mapping-bundle.v1").add("ouf.lot-outcome.v1");
    for(String key:List.of("scope","bundleHash","onboardingVersionId","configRevision","configurationHash",
        "generation","authorityPolicyRef","changeRepresentationProfile"))doc.set(key,b.required(key));
    doc.set("sourceSchemaRef",b.at("/source/sourceSchemaRef"));
    doc.set("model",model);
    doc.set("manifest",fixture("catalogo"));
    doc.put("receiptRef",receipt);
    var ths=doc.putObject("thsApproval").put("channel","THS").put("decisionId",thsId);
    if(plan.csv)ths.set("configurationHash",b.required("configurationHash"));
    else ths.put("version",4).put("configurationHash",h(review));
    ths.put("receiptRef",receipt);
    var decision=doc.putObject("nativeDecision").put("decisionId",decisionId).put("decision","APPROVE")
        .put("challengeId","52245664-a459-42f3-addf-8b2df885fafa");
    for(String key:List.of("onboardingVersionId","configRevision","configurationHash"))decision.set(key,b.required(key));

    nativeBundle.putArray("objectTypes").addObject().put("typeCode","MOD").put("schemaRef",str(doc,"sourceSchemaRef"));
    nativeBundle.withObject("/semanticMapping/sourceType").put("typeCode","MOD");
    nativeBundle.withObject("/extractionProfile/runtime/execution").put("authorityPolicyRef",str(doc,"authorityPolicyRef"))
        .put("sourceSchemaRef",str(doc,"sourceSchemaRef"));
    nativeBundle.withObject("/extractionProfile/runtime/udp/materialization").put("policyRef",str(doc,"authorityPolicyRef"));
    nativeBundle.withObject("/extractionProfile/projection").set("MOD",JSON.valueToTree(plan.fields.keySet()));
    nativeBundle.withObject("/extractionProfile/runtime/execution").put("adapterProfileRef","test:adapter")
        .put("semanticPublicationSetRef","test:catalog");
    var rules=nativeBundle.withObject("/extractionProfile/runtime/udp/materialization").putArray("rules");
    for(var leaf:b.required("include"))rules.addObject().set("propertyIri",leaf.at("/target/propertyIri"));
    var policies=nativeBundle.putArray("dataAccessPolicies");
    policies.addObject().put("label","OPEN");
    for(var node:b.required("nodes"))for(var edge:node.required("path"))
      policies.addObject().put("label","OPEN").put("scope","RELATIONSHIP").set("target",edge.required("propertyIri"));
    return candidate;
  }
  private static void rejectEvidence(ObjectNode doc,ObjectNode grant,java.util.function.Consumer<ObjectNode> change){
    var bad=doc.deepCopy();
    change.accept(bad);
    // A matching digest must not hide an invalid structure or inconsistent decisions.
    var matching=grant.deepCopy().put("evidenceHash",h(without(bad,"attestations")));
    try{
      MappingAuthority.archive(bad,matching);
      throw new AssertionError("Invalid evidence accepted");
    }catch(IllegalArgumentException refused){
      check("ING_MAPPING_BUNDLE_INVALID".equals(refused.getMessage()));
    }
  }
  private static void invalidEvidence(ObjectNode doc,ObjectNode grant,boolean csv){
    rejectEvidence(doc,grant,d->d.set("thsProof",d.remove("thsApproval")));
    rejectEvidence(doc,grant,d->d.set("thsProof",d.required("thsApproval")));
    rejectEvidence(doc,grant,d->d.put("extra",true));
    rejectEvidence(doc,grant,d->d.put("receiptRef","wrong"));
    rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("approved",true));
    rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("channel","other"));
    rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("receiptRef","wrong"));
    rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("decisionId",str(d.path("nativeDecision"),"challengeId")));
    rejectEvidence(doc,grant,d->d.withObject("/model/result/approval").put("receiptRef","wrong"));
    rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").put("approved",true));
    rejectEvidence(doc,grant,d->{
      var decision=d.withObject("/nativeDecision");
      decision.remove("decision");
      decision.put("approved",true);
    });
    rejectEvidence(doc,grant,d->{
      var decision=d.withObject("/nativeDecision");
      decision.set("decisionRef",decision.remove("decisionId"));
    });
    rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").put("decision","REJECT"));
    rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").remove("challengeId"));
    rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").put("challengeId",""));
    for(String key:List.of("configurationHash","configRevision","onboardingVersionId"))
      rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").put(key,"changed"));
    if(csv){
      rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("version",4));
      rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("configurationHash",h(doc)));
      rejectEvidence(doc,grant,d->d.withObject("/nativeDecision").put("decisionId",str(d.path("nativeDecision"),"challengeId")));
    }else{
      rejectEvidence(doc,grant,d->d.withObject("/thsApproval").remove("version"));
      rejectEvidence(doc,grant,d->d.withObject("/thsApproval").put("version","4"));
      rejectEvidence(doc,grant,d->d.withObject("/thsApproval").remove("configurationHash"));
    }
  }
  static void authority(Path dir)throws Exception{
    for(String name:List.of("attesa","liste"))authority(dir,candidate(name));
  }
  static ObjectNode answer(String owner,JsonNode grant){
    var events=grant.at("/events/"+owner);
    var last=events.required(events.size()-1);
    var result=obj().put("producer",owner).put("recipient","INGESTION_RUNTIME")
        .put("grantHash",h(grant)).put("expiresAt",str(grant,"expiresAt")).put("allowed",true);
    for(String k:List.of("sequence","version","scope","effectiveAt"))result.set(k,last.required(k));
    return result;
  }
  static ObjectNode grant(ObjectNode candidate,String expires){
    var doc=candidate.required("evidence");
    var scope=doc.required("scope");
    var grant=obj().put("withdrawalSequence",0).put("expiresAt",expires).put("attestationExpiresAt",expires)
        .put("bundleHash",str(doc,"bundleHash")).put("generation",str(doc,"generation")).put("reserved",true)
        .put("policyVerified",true).put("historyVerified",true).put("newPractice",true)
        .put("evidenceHash",h(doc)).put("candidateHash",h(candidate))
        .put("onboardingClient","owner").put("gatewayCertificateSha256","test-cert");
    grant.set("scope",scope);
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      var e=grant.withObject("/events").putArray(owner).addObject().put("sequence",1).put("version",1)
          .put("eventId",UUID.nameUUIDFromBytes(canonical(arr().add(scope).add(owner))).toString()).put("tenant",str(scope,"tenant")).put("sourceId",str(scope,"sourceId"))
          .put("effectiveAt","2025-12-31T23:59:00Z").put("revoked",false);
      e.set("scope",scope);
    }
    return grant;
  }
  static void project(MappingAuthority authority,JsonNode grant,JsonNode doc){
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      for(var e:grant.at("/events/"+owner)){
        var d=without(e,"revoked");
        String bundle=str(grant.required("scope"),"bundleRef");
        boolean publish=owner.equals("ONBOARDING");
        d.put("producer",owner).put("operation",publish?"PUBLISH":"MAPPING_READ")
            .put("scope",publish?"PUBLISH:"+bundle:arr().add("MAPPING_READ").add(bundle).add("INGESTION_RUNTIME").toString())
            .put("decisionRef","test:"+str(e,"eventId")).put("allowed",!e.path("revoked").asBoolean())
            .put("freshUntil",str(grant,"expiresAt")).put("withdrawalHead",0).put("bundleRef",bundle);
        d.set("configRevision",doc.required("configRevision"));
        d.set("authorityVersion",e.required("version"));
        d.set("version",doc.required("onboardingVersionId"));
        authority.withdrawals.exchange(owner,true,false,d,str(d,"eventId"));
      }
    }
  }
  private static void authority(Path dir,ObjectNode candidate)throws Exception{
    var b=candidate.required("mapping");
    var scope=b.required("scope");
    String tenant=str(scope,"tenant");
    var store=new LotJournal(dir,2000000);

    var doc=candidate.withObject("/evidence").deepCopy();
    var nativeBundle=candidate.withObject("/publication");
    var grant=grant(candidate,"2026-01-01T01:00:00Z");
    MappingDecisions.Reader reader=(owner,key)->answer(owner,grant);
    var authority=new MappingAuthority(dir,store,LotRecovery.clock(0),tenant,"reader-i","reader-u",reader);
    project(authority,grant,doc);
    var plan=new MappingPlan(b,MappingAuthority.candidateArchive(candidate,grant));
    rejects(()->MappingAuthority.candidateArchive(candidate.deepCopy().put("extra",true),grant));
    invalidEvidence(doc,grant,plan.csv);
    MappingInstallation.checkNative(nativeBundle,plan);
    var bad=nativeBundle.deepCopy();
    ((ObjectNode)bad.at("/objectTypes/0")).put("schemaRef","changed");
    rejects(()->MappingInstallation.checkNative(bad,plan));
    bad.withObject("/authorityProfile").put("authorityPolicyRef","changed");
    ((ObjectNode)bad.at("/objectTypes/0")).put("schemaRef",str(doc,"sourceSchemaRef"));
    rejects(()->MappingInstallation.checkNative(bad,plan));
    var wrongPolicy=nativeBundle.deepCopy();
    wrongPolicy.withObject("/extractionProfile/runtime/udp/materialization").put("policyRef","changed");
    rejects(()->MappingInstallation.checkNative(wrongPolicy,plan));
    Path path=dir.resolve(h(scope).substring(7)+".json");
    Files.write(path,canonical(grant));
    check(authority.valid(scope).equals(grant));
    Files.write(path,canonical(grant.deepCopy().put("generation","different")));
    rejects(()->authority.valid(scope));
    Files.write(path,canonical(grant));
    for(String capability:List.of(MappingAuthority.CHECK,MappingAuthority.DISTINCT)){
      var exact=Set.of(capability);
      MappingAuthority.service(scope,grant,tenant,"owner",exact,"test-cert",capability);
      rejects(()->MappingAuthority.service(scope,grant,tenant,"other",exact,"test-cert",capability));
      rejects(()->MappingAuthority.service(scope,grant,tenant,"owner",Set.of("other"),"test-cert",capability));
      rejects(()->MappingAuthority.service(scope,grant,tenant,"owner",exact,"other",capability));
      var other=((ObjectNode)scope.deepCopy()).put("sourceId","other");
      rejects(()->MappingAuthority.service(other,grant,tenant,"owner",exact,"test-cert",capability));
    }
    var changed=doc.deepCopy();
    changed.withObject("/nativeDecision").put("challengeId","c0505d47-2991-4ae5-8a5a-6c8c629294df");
    rejects(()->MappingAuthority.archive(changed,grant));
    var local=authority.attest(candidate,grant);
    check(local.equals(authority.attest(candidate,grant)));
    var udp=((ObjectNode)local.deepCopy()).put("consumer","UDP").put("attestationRef","synthetic:udp");
    grant.putObject("attestationRefs").put("INGESTION_RUNTIME",str(local,"attestationRef")).put("UDP",str(udp,"attestationRef"));
    doc.putArray("attestations").add(local);
    var id=UUID.randomUUID();
    rejects(()->authority.verify(doc,grant,id));
    doc.withArray("attestations").add(udp);
    var archived=candidate.deepCopy();
    archived.set("evidence",doc);
    rejects(()->MappingAuthority.candidateArchive(archived,grant));
    new MappingPlan(b,MappingAuthority.archive(doc,grant));
    archived.set("evidence",without(doc,"attestations"));
    check(h(archived).equals(str(grant,"candidateHash")));
    rejects(()->MappingAuthority.archive(doc,grant.deepCopy().put("evidenceHash",h(doc))));
    rejectEvidence(doc,grant,d->d.put("extra",true));
    var extra=doc.deepCopy();
    extra.withObject("/attestations/1").put("approved",true);
    rejects(()->authority.verify(extra,grant,id));
    authority.verify(doc,grant,id);
    rejects(()->new MappingAuthority(dir,store,LotRecovery.clock(2),tenant,"reader-i","reader-u",reader).verify(doc,grant,id));
    var events=(ArrayNode)grant.at("/events/AUTHORIZATION");
    var event=((ObjectNode)events.get(0).deepCopy()).put("eventId","withdrawn").put("sequence",3).put("version",2).put("revoked",true);
    events.add(event);
    Files.write(path,canonical(grant));
    rejects(()->authority.valid(scope));
    event.put("sequence",2);
    Files.write(path,canonical(grant));
    rejects(()->authority.valid(scope));
    events.remove(1);
    Files.write(path,canonical(grant));
    rejects(()->authority.valid(scope));
  }
  public static void main(String[] args)throws Exception{
    raw();
    controls(Files.createTempDirectory("mapping-inbox"));
    authority(Files.createTempDirectory("mapping-proof"));
    System.out.println("OK native API and CSV, archive, attestations, authority, sequence and revocation");
  }
}
