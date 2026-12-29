package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssentTest.data;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLSession;

/** Local external owners only. Activation, verification, mapping, journal and SQL belong to ingestion. */
final class PeriodicPeers {
  static final class Crash extends Error {}
  enum Cut { REQUEST, GRANT, HANDOFF, PROMOTION, COMMIT, RECEIPT }
  Cut cut;
  void interrupt(Cut point) {
    if (point==cut) {
      cut=null;
      throw new Crash();
    }
  }

  final Path dir;
  final ObjectNode mapping=LotVectors.fixture("esempi/bundle-attesa").deepCopy();
  final ObjectNode scope=mapping.withObject("/scope");
  final String source="workers-"+UUID.randomUUID(), tenant;
  final String binding="gateway://sources/synthetic", collection="synthetic";
  final String endpoint="https://gateway.invalid";
  PeriodicPreflight proof;
  /** Since when the owners have been confirming again the expired grant. */
  private Instant renewed;
  /** Before the renewal the owners answer 503 with Retry-After: the question itself makes them renew. */
  boolean waits;
  boolean loseGrantReply;
  int grantStatus=200;
  /** The questions about the decisions, in any state. */
  final AtomicInteger asked=new AtomicInteger(),announced=new AtomicInteger();
  int questions(){return asked.get()-announced.get();}
  /** The decisions as Onboarding writes them. Empty: the ones of this fixture. */
  JsonNode written=obj();
  MappingServiceIdentity identity;
  X509Certificate gatewayCertificate;
  final X509Certificate ingestionCertificate;
  void rotate() throws Exception {
    if(gatewayCertificate==ingestionCertificate){
      gatewayCertificate=mock(X509Certificate.class);
      when(gatewayCertificate.getExtendedKeyUsage()).thenReturn(List.of("1.3.6.1.5.5.7.3.2"));
      when(gatewayCertificate.getEncoded()).thenReturn(canonical(arr().add("third gateway")));
    }else gatewayCertificate=ingestionCertificate;
    identity=new MappingServiceIdentity(PeriodicIngress.DECODER,identity.onboarding,PeriodicIngress.AUTHORIZATION,
        digest(gatewayCertificate.getEncoded()),tenant);
    proof=PeriodicPreflight.of(without(proof.body(),"gatewayCertificateSha256")
        .put("gatewayCertificateSha256",identity.certificate)).until(proof.expiresAt().plusSeconds(3600).toString());
  }
  final String ingestionFingerprint;
  final PeriodicProfile profile;
  final ObjectNode envelope=obj(), candidate=obj(), semantic=obj();
  final JsonNode first=data("assent").required("first");
  final ObjectNode template=first.required("grant").deepCopy();
  final SSLSession session=mock(SSLSession.class);
  final Map<String,JsonNode> grants=new LinkedHashMap<>(), pages=new LinkedHashMap<>(),
      sent=new LinkedHashMap<>(), outcomes=new LinkedHashMap<>(), promotions=new LinkedHashMap<>();
  final Map<String,String> raw=new LinkedHashMap<>();
  final Map<String,Integer> calls=new HashMap<>();
  final JsonNode records=LotVectors.fixture("lotto-sintetico").required("records");
  JsonNode evidence, head, grant, receipt;
  int discoveries, receiptCalls;
  boolean mixedPage;
  final boolean volume;
  volatile boolean deny,consentEnded;
  final java.util.concurrent.atomic.AtomicBoolean delayNextAuthorization=new java.util.concurrent.atomic.AtomicBoolean();
  final CountDownLatch positive=new CountDownLatch(1), release=new CountDownLatch(1);
  final CountDownLatch requested=new CountDownLatch(1), requestRelease=new CountDownLatch(1);

  PeriodicPeers(Path dir) throws Exception {
    this(dir,null);
  }
  PeriodicPeers(Path dir,String authenticatedTenant) throws Exception {
    this(dir,authenticatedTenant,21600,18000);
  }
  PeriodicPeers(Path dir,String authenticatedTenant,int proofSeconds,int grantSeconds) throws Exception {
    this(dir,authenticatedTenant,proofSeconds,grantSeconds,false);
  }
  PeriodicPeers(Path dir,String authenticatedTenant,int proofSeconds,int grantSeconds,boolean volume) throws Exception {
    this.volume=volume;
    tenant=authenticatedTenant==null?str(scope,"tenant"):authenticatedTenant;
    scope.put("tenant",tenant);
    this.dir=dir;
    var c8=data("preflight");
    assertEquals(str(c8,"preflightHash"),h(c8.required("P")));
    assertEquals(str(data("assent").required("pins"),"first.grant"),h(template));
    gatewayCertificate=certificate("gateway");
    ingestionCertificate=certificate("ingestion");
    ingestionFingerprint=digest(ingestionCertificate.getEncoded());
    assertNotEquals(ingestionFingerprint,digest(gatewayCertificate.getEncoded()));
    when(session.getLocalCertificates()).thenReturn(new X509Certificate[]{ingestionCertificate});
    for (String token:List.of(READ,MappingAuthority.EVIDENCE,"ouf.onboarding.ingestion-decision.read",
        "ouf.authorization.ingestion-decision.read","ouf.udp.lot.ingestion.head.read",
        "ouf.onboarding.lot-grant.request","ouf.source.api.run-receipt.report"))
      Files.writeString(dir.resolve(token),"synthetic");

    var nativeDoc=publication();
    String checksum=h(nativeDoc);
    nativeDoc.put("checksum",checksum);
    scope.put("sourceId",source).put("bundleRef",str(nativeDoc,"bundleId")+":1:"+checksum);
    envelope.put("sourceStatus","ENABLED").put("tenantId",tenant).put("sourceId",source)
        .put("publicationId",uuid()).put("publicationSequence",1).put("checksum",checksum)
        .put("onboardingVersionId",str(mapping,"onboardingVersionId")).set("bundle",nativeDoc);
    envelope.putObject("timeZeroConfirmation").put("tenantId",tenant).put("collection",collection)
        .put("receiptId",uuid()).put("publicationRef",str(scope,"bundleRef"));
    var doc=archive();
    candidate.set("publication",nativeDoc);
    candidate.set("mapping",mapping);
    candidate.set("evidence",doc);
    var now=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    String expiry=now.plusSeconds(proofSeconds).toString();
    ObjectNode body=c8.required("P").deepCopy();
    body.set("scope",scope);
    body.put("expiresAt",expiry).put("attestationExpiresAt",expiry).put("generation",str(mapping,"generation"))
        .put("bundleHash",str(mapping,"bundleHash")).put("candidateHash",h(candidate)).put("evidenceHash",h(doc));
    body.put("gatewayCertificateSha256",digest(gatewayCertificate.getEncoded()));
    proof=PeriodicPreflight.of(body);
    identity=new MappingServiceIdentity(PeriodicIngress.DECODER,str(body,"onboardingClient"),PeriodicIngress.AUTHORIZATION,
        digest(gatewayCertificate.getEncoded()),tenant);
    template.setAll(body);
    template.put("expiresAt",now.plusSeconds(grantSeconds).toString());
    template.withObject("/attestationRefs").put("INGESTION_RUNTIME","ingestion:"+h(candidate).substring(7));
    for (var stream:template.required("events"))
      ((ObjectNode)stream.required(0)).put("tenant",tenant).put("sourceId",source)
          .put("effectiveAt",now.minusSeconds(1).toString()).set("scope",scope);
    profile=new PeriodicProfile(tenant,obj().set(source,obj().put("typeCode",str(scope,"typeCode"))
        .put("collection",collection).put("bindingRef",binding)).toString());
    head=parse(canonical(new PeriodicSlot.Checkpoint(UUID.randomUUID(),0,0,null,null,null).base(scope)));
  }

  private static X509Certificate certificate(String role) throws Exception {
    try(var input=PeriodicPeers.class.getResourceAsStream("/periodic-"+role+".pem")){
      assertNotNull(input);
      return (X509Certificate)CertificateFactory.getInstance("X.509").generateCertificate(input);
    }
  }

  private static String uuid(){return UUID.randomUUID().toString();}

  private ObjectNode publication(){
    var b=obj().put("bundleId",uuid()).put("bundleVersion","1").put("status","ACTIVE").put("bindingRef",binding)
        .put("createdFromOnboardingVersion",str(mapping,"onboardingVersionId"))
        .put("configurationHash",str(mapping,"configurationHash"));
    b.putObject("source").put("sourceId",source).put("sourceKind","EXTERNAL_API").put("acquisitionMode","PULL");
    var sync=b.putObject("syncProfile").put("pollInterval","PT1M").put("bootstrap","FULL_SNAPSHOT")
        .put("incremental","SNAPSHOT_DIFF").put("pageSize",volume?1000:10).put("retryBackoffSeconds",5);
    sync.putObject("operationalPolicy").put("timeZone","UTC").put("misfireToleranceSeconds",60)
        .put("sourceTimeoutSeconds",20).put("maxRetryAttempts",10).put("maxRetryElapsedSeconds",3600)
        .put("incidentDedupWindowSeconds",300).put("operationalRetentionDays",30)
        .put("operationalVisibilityClass","TENANT_OPERATIONAL");
    var extraction=b.putObject("extractionProfile");
    extraction.putObject("sync").put("epoch","synthetic").put("mode","SNAPSHOT").put("bootstrap","SNAPSHOT")
        .put("deletions","EXPLICIT").put("retention","PT6H").put("maxLateness","PT1M").put("pageSize",volume?1000:10)
        .putArray("deltaModes").add("SNAPSHOT");
    var runtime=extraction.putObject("runtime");
    String type=str(scope,"typeCode"), schema=str(mapping.required("source"),"sourceSchemaRef");
    String policy=str(mapping,"authorityPolicyRef");
    var exec=runtime.putObject("execution").put("acquisitionMode",VerticalSourceAdapter.MODE)
        .put("adapterId",VerticalSourceAdapter.ID).put("adapterRuntimeVersion","1.0.0")
        .put("sourceSchemaRef",schema).put("sourceSchemaId","synthetic").put("sourceSchemaVersion","1")
        .put("adapterProfileRef","adapter://vertical-source/1").put("observationPolicy","PROVENANCE_OBSERVED_AT")
        .put("semanticPublicationSetRef","synthetic:catalog").put("authorityPolicyRef",policy);
    exec.putObject("readParameters").putObject("api").put("collection",collection).put("pageSize",volume?1000:10)
        .put("schemaVersion",str(mapping.required("source"),"schemaVersion")).put("deltaMode","SNAPSHOT")
        .put("fieldsSha256",VerticalCanonicalJson.hash(arr()));
    b.putArray("objectTypes").addObject().put("typeCode",type).put("schemaRef",schema);
    b.putObject("sourceObjectIdentityPolicy").putArray("sourceFields").add("id");
    b.putObject("changeRepresentationProfile").put("mode","FULL_SNAPSHOT");
    var sem=b.putObject("semanticMapping");
    sem.putObject("sourceType").put("sourceId",source).put("typeCode",type);
    var properties=sem.putArray("propertyMappings");
    var projection=extraction.putObject("projection").putArray(type);
    var material=runtime.putObject("udp").putObject("materialization").put("policyRef",policy).putArray("properties");
    var access=b.putArray("dataAccessPolicies");
    for (var leaf:mapping.required("include")){
      String field=str(leaf,"field"), iri=str(leaf.required("target"),"propertyIri");
      projection.add(field);
      material.addObject().put("propertyIri",iri);
      properties.addObject().put("sourceField",field).put("targetPropertyIri",iri).put("transform","IDENTITY");
      access.addObject().put("scope","PROPERTY").put("target",iri).put("label",str(leaf,"dataAccessLabel"));
    }
    for (var node:mapping.required("nodes"))for(var edge:node.required("path"))
      access.addObject().put("scope","RELATIONSHIP").put("target",str(edge,"propertyIri")).put("label","OPEN");
    b.putArray("semanticRefs").add("core@1");
    var pin=b.putArray("semanticReferenceBindings").addObject().put("semanticId","core").put("semanticVersion","1")
        .put("revisionId",uuid()).put("publicationSetId",uuid());
    var reply=semantic.put("contract","ouf.semantic.reference-batch.v1").put("registryVersion","v1")
        .putArray("results").addObject().put("index",0).put("outcome","RESOLVED");
    reply.setAll(pin);
    reply.putObject("resolved").put("semantic_id","core").put("semantic_version","1").put("status","ACTIVE")
        .put("artifact_type","PROPERTY").put("revision_id",str(pin,"revisionId"))
        .put("publication_set_id",str(pin,"publicationSetId"));
    return b;
  }

  private ObjectNode archive(){
    ObjectNode model=LotVectors.fixture("casi-riferimento/attesa").required("model").deepCopy();
    var src=model.withObject("/source").put("sourceId",source);
    var result=model.withObject("/result");
    String basis=h(without(model,"result")), ths=uuid(), receiptRef="ths:row-model:"+ths;
    result.withObject("/binding").put("profileHash",h(src)).put("basisHash",basis);
    result.withObject("/approval").put("basisHash",basis).put("receiptRef",receiptRef);
    for(String field:List.of("approval","binding"))mapping.withObject("/model").set(field,result.required(field));
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    var doc=obj().put("sourceSchemaRef",str(mapping.required("source"),"sourceSchemaRef")).put("receiptRef",receiptRef);
    doc.set("contracts",JSON.valueToTree(MappingPlan.PROFILE));
    doc.set("model",model);
    doc.set("manifest",LotVectors.fixture("catalogo"));
    for(String key:List.of("scope","generation","configurationHash","configRevision","bundleHash",
        "authorityPolicyRef","changeRepresentationProfile","onboardingVersionId"))doc.set(key,mapping.required(key));
    doc.putObject("thsApproval").put("channel","THS").put("decisionId",ths).put("version",1)
        .put("configurationHash",str(mapping,"configurationHash")).put("receiptRef",receiptRef);
    var approval=doc.putObject("nativeDecision").put("decisionId",uuid()).put("challengeId",uuid()).put("decision","APPROVE");
    for(String key:List.of("configurationHash","configRevision","onboardingVersionId"))approval.set(key,doc.required(key));
    return doc;
  }

  void publishDecisions(PeriodicIngress ingress) throws Exception {
    for (String producer:List.of("ONBOARDING","AUTHORIZATION")){
      var stream=template.required("events").required(producer);
      var projected=stream.required(stream.size()-1);
      String ref=str(scope,"bundleRef");
      boolean publish="ONBOARDING".equals(producer);
      var wire=without(projected,"revoked").put("producer",producer).put("bundleRef",ref)
          .put("operation",publish?"PUBLISH":"MAPPING_READ")
          .put("scope",publish?"PUBLISH:"+ref:arr().add("MAPPING_READ").add(ref).add("INGESTION_RUNTIME").toString())
          .put("authorityVersion",projected.path("version").asInt()).put("allowed",true)
          .put("version",str(mapping,"onboardingVersionId")).put("configRevision",mapping.required("configRevision").asInt())
          .put("decisionRef","test:approval").put("withdrawalHead",0).put("freshUntil",proof.expiresAt().toString());
      ingress.decision(producer,wire);
    }
  }

  // No lot is open. The next grant will carry the extended histories, while the
  // publication retrieved by discovery still contains the original attestations.
  void nextDay(){
    var at=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    proof=proof.until(at.plusSeconds(45).toString());
    template.setAll((ObjectNode)proof.body());
    template.put("expiresAt",at.plusSeconds(40).toString()).put("attestationExpiresAt",at.plusSeconds(42).toString());
    for(String owner:List.of("ONBOARDING","AUTHORIZATION")){
      var events=template.withObject("/events").withArray(owner);
      ObjectNode head=events.required(events.size()-1).deepCopy();
      events.add(head.put("eventId",uuid()).put("sequence",events.size()+1)
          .put("version",head.required("version").asInt()+1).put("effectiveAt",at.toString()));
    }
  }

  /** The owner proves again the same mandate. The published evidence and the grant stay as they were issued. */
  void renew(){
    renewed=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    proof=proof.until(renewed.plusSeconds(21600).toString());
  }

  void attest(JsonNode local) {
    assertTrue(local.required("compatible").booleanValue());
    assertEquals("INGESTION_RUNTIME",str(local,"consumer"));
    ObjectNode doc=candidate.required("evidence").deepCopy();
    ObjectNode udp=local.deepCopy();
    doc.putArray("attestations").add(local).add(udp.put("consumer","UDP")
        .put("attestationRef",str(template.required("attestationRefs"),"UDP")));
    evidence=doc;
  }

  PublicationGatewayClient gateway(){
    return new PublicationGatewayClient(JSON,endpoint,dir.resolve(READ).toString(),tenant,
        (request,handler)->{
          boolean decision=request.uri().getPath().endsWith("/ingestion-decision");
          if(decision)asked.incrementAndGet();
          // A closed lot only repeats its state to Onboarding. Authorization is part of every real question.
          if(decision && !request.uri().getPath().contains("/authorization/")
              && request.headers().firstValue(LotNotice.HEADER).filter(state->"CLOSED".equals(parse(
                  state.getBytes(java.nio.charset.StandardCharsets.US_ASCII)).path("state").asText())).isPresent())announced.incrementAndGet();
          if(grantStatus!=200 && request.uri().getPath().endsWith("/lot-grants"))
            return CompletableFuture.completedFuture(new Reply(request,new byte[0],session,grantStatus));
          if(loseGrantReply && request.uri().getPath().endsWith("/lot-grants")){
            answer(request);
            return CompletableFuture.failedFuture(new java.io.IOException("lost reply"));
          }
          return CompletableFuture.completedFuture(decision && waits && renewed==null
              ?new Reply(request,new byte[0],session,503):new Reply(request,canonical(answer(request)),session,200));
        },
        new GatewayPacing(k->k.endsWith("references-per-minute")?"60000":null));
  }

  private record Reply(HttpRequest request,byte[] body,SSLSession session,int status) implements HttpResponse<byte[]> {
    public int statusCode(){return status;}
    public URI uri(){return request.uri();}
    public HttpClient.Version version(){return HttpClient.Version.HTTP_1_1;}
    public Optional<HttpResponse<byte[]>> previousResponse(){return Optional.empty();}
    public HttpHeaders headers(){
      return status==200?GatewayPacing.NO_HEADERS:HttpHeaders.of(Map.of("Retry-After",List.of("1")),(name,value)->true);
    }
    public Optional<SSLSession> sslSession(){return Optional.of(session);}
  }

  private JsonNode answer(HttpRequest request){
    String path=request.uri().getPath();
    String publications="/api/onboarding/v1/runtime/publications";
    if(path.equals(publications)){
      discoveries++;
      return obj().put("nextAfter","").set("items",arr().add(envelope));
    }
    if(path.equals(publications+"/"+source+"/active") || path.equals(publications+"/resolve"))return envelope;
    if(path.equals(ReferenceBatch.PATH))return semantic;
    if(path.endsWith("/mapping-bundles/resolve"))return mapping;
    if(path.endsWith("/mapping-evidence/resolve"))return evidence;
    if(path.endsWith("/ingestion-decision")){
      assertEquals("scopeHash="+h(scope).substring(7),request.uri().getQuery());
      boolean auth=path.contains("/authorization/");
      ObjectNode decision=first.required(auth?"A":"O").deepCopy();
      decision.set("scope",scope);
      var events=grant.required("events").required(auth?"AUTHORIZATION":"ONBOARDING");
      var headEvent=events.required(events.size()-1);
      for(String key:List.of("sequence","version","effectiveAt"))decision.set(key,headEvent.required(key));
      decision.put("grantHash",h(grant)).put("allowed",!(auth && deny)).put("expiresAt",str(grant,"expiresAt"));
      if(renewed!=null)decision.put("effectiveAt",renewed.toString()).put("expiresAt",renewed.plusSeconds(3600).toString())
          .putNull("consentExpiresAt");
      if(auth && delayNextAuthorization.compareAndSet(true,false)){
        positive.countDown();
        try {assertTrue(release.await(15,TimeUnit.SECONDS));}
        catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
      }
      if(renewed!=null && !written.isEmpty()){
        // Only what identifies the other source and its time is replaced.
        String owner=auth?"AUTHORIZATION":"ONBOARDING";
        ObjectNode message=written.required(owner).deepCopy();
        var event=grant.at("/events/"+owner+"/0");
        var validity=Duration.between(Instant.parse(str(message,"effectiveAt")),Instant.parse(str(message,"expiresAt")));
        var at=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        message.set("scope",scope);
        message.put("grantHash",h(grant)).put("effectiveAt",at.toString()).put("expiresAt",at.plus(validity).toString());
        message.set("sequence",event.required("sequence"));
        message.set("version",event.required("version"));
        if(auth && consentEnded)message.put("consentExpiresAt",at.minusSeconds(1).toString());
        return message.put("allowed",!(auth && deny));
      }
      return decision;
    }
    var subscriber=HttpResponse.BodySubscribers.ofByteArray();
    request.bodyPublisher().orElseThrow().subscribe(new Flow.Subscriber<java.nio.ByteBuffer>(){
      public void onSubscribe(Flow.Subscription s){subscriber.onSubscribe(s);}
      public void onNext(java.nio.ByteBuffer bytes){subscriber.onNext(List.of(bytes));}
      public void onError(Throwable error){subscriber.onError(error);}
      public void onComplete(){subscriber.onComplete();}
    });
    var body=parse(subscriber.getBody().toCompletableFuture().orTimeout(5,TimeUnit.SECONDS).join());
    if(path.endsWith("/lot-head/INGESTION")){
      assertEquals(PeriodicSlot.query(scope),body);
      return head;
    }
    assertEquals(h(body),request.headers().firstValue("Idempotency-Key").orElseThrow());
    if(path.endsWith("/lot-grants")){
      assertEquals(head,body.required("base"));
      String key=h(body);
      calls.merge(key,1,Integer::sum);
      var value=template.deepCopy().setAll((ObjectNode)body);
      grant=grants.computeIfAbsent(key,k->value);
      assertEquals(value,grant);
      if(cut==Cut.REQUEST){
        requested.countDown();
        try {assertTrue(requestRelease.await(20,TimeUnit.SECONDS));}
        catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
      }
      interrupt(Cut.REQUEST);
      var pair=obj();
      pair.set("grant",grant);
      pair.putObject("command").set("lot",body.required("lot"));
      return pair;
    }
    assertTrue(path.endsWith("/run-receipts/"+source));
    receiptCalls++;
    if(receipt==null)receipt=body;
    assertEquals(receipt,body);
    interrupt(Cut.RECEIPT);
    return obj().put("runId",str(body,"runId")).put("publicationId",str(body,"publicationId")).put("positionConfirmed",true);
  }

  ExecutionGatewayClient execution(){
    return new ExecutionGatewayClient(JSON,null,endpoint,dir.toString()){
      @Override RuntimePorts.SourcePage lotSnapshot(String ref,Map<String,Object> parameters,LotCredentials c,String capability){
        assertEquals(binding,ref);
        assertEquals(str(template,"sourceCapability"),capability);
        assertEquals(grant.required("base"),head);
        int n=grant.required("snapshotGeneration").intValue();
        int i=parameters.containsKey("cursor")?1:0;
        if(volume)i=Integer.parseInt(parameters.getOrDefault("cursor","0").toString());
        else if(i==1)assertEquals("next-"+n,parameters.get("cursor"));
        boolean last=i==(volume?100:1);
        var body=obj().put("mode","SNAPSHOT").put("collection",collection).put("epoch","synthetic")
            .put("schemaVersion",str(mapping.required("source"),"schemaVersion"))
            .put("fieldsSha256",VerticalCanonicalJson.hash(arr())).put("snapshotId","snapshot-"+n)
            .put("snapshotAt","2026-01-0"+n+"T00:00:00Z").put("snapshotComplete",last).put("hasMore",!last);
        if(!last)body.put("next",volume?Integer.toString(i+1):"next-"+n);
        else body.putNull("next").putObject("resume").set("snapshotAt",body.required("snapshotAt"));
        var items=body.putArray("items");
        if(volume){
          if(i==0){
            for(int j=0;j<2;j++)items.add(parse(MappingExchange.item(records.required(j),j)));
          }else for(int j=0;j<1000;j++){
            var item=items.addObject().put("id","held-"+(i*1000+j)).put("revision",7)
                .put("op","UPSERT").put("changedAt","2026-01-01T00:00:00Z");
            if(j==0)item.put("properties","bad-value");
            else item.set("properties",LotRowsTest.properties("M03","E03","Alfa").put("nome",123));
          }
        }else{
          items.add(parse(MappingExchange.item(records.required(i),i)));
          if(mixedPage && i==0)items.addNull();
          assertNull(pages.putIfAbsent(n+"/"+i,body));
        }
        return new RuntimePorts.SourcePage(canonical(body),str(body,"schemaVersion"),str(body,"epoch"));
      }
      @Override java.util.function.Supplier<JsonNode> startRaw(JsonNode lot,String type,String object,byte[] bytes,
          String key,LotCredentials c,String capability){
        c.dispatch().start(()->{});
        return ()->lotRaw(lot,type,object,bytes,key,c,capability);
      }
      @Override java.util.function.Supplier<JsonNode> startLot(String route,JsonNode doc,String key,LotCredentials c,String file){
        c.dispatch().start(()->{});
        return ()->postLot(route,doc,key,c,file);
      }
      @Override JsonNode lotRaw(JsonNode lot,String type,String object,byte[] bytes,String key,LotCredentials c,String capability){
        assertEquals("datalake.write",capability);
        assertEquals(grant.required("lot"),lot);
        assertNull(raw.putIfAbsent(key,digest(bytes)));
        return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(canonical(arr().add(key))))
            .put("contentHash",digest(bytes)).put("state","VERIFIED").put("durable",true).put("typeCode",type);
      }
      @Override JsonNode postLot(String route,JsonNode doc,String key,LotCredentials c,String file){
        assertEquals(grant.required("lot"),doc.required("lot"));
        if(!HANDOFF.equals(route)){
          assertTrue(UDP.equals(route) || ONBOARDING.equals(route));
          assertEquals(str(doc,"outcomeHash"),key);
          assertNull(outcomes.putIfAbsent(route+key,doc));
          return obj().put("outcomeHash",key).put("receiptRef","ack:"+route+key).put("duplicate",false);
        }
        assertEquals(str(doc.required("item"),"handoffId"),key);
        calls.merge(key,1,Integer::sum);
        var previous=sent.putIfAbsent(key,doc.deepCopy());
        if(previous!=null)assertEquals(h(previous),h(doc));
        interrupt(Cut.HANDOFF);
        return obj().put("durable",true).put("duplicate",previous!=null).put("receiptRef","ack:"+key);
      }
      @Override JsonNode lotOutcomes(JsonNode lot,String after,LotCredentials c){
        assertEquals("0",after);
        var feed=obj().put("schema","ouf.udp-handoff-outcomes.v1").put("hasMore",false);
        var items=feed.putArray("items");
        sent.forEach((key,doc)->{
          if(lot.equals(doc.required("lot")))
            items.addObject().put("handoffId",key).put("position",items.size()).put("outcome","APPLIED")
                .put("sourceObjectId",str(doc.required("item"),"sourceObjectId")).put("sourceRevision","3")
                .put("urbanObjectId",str(grant,"scopeId"));
        });
        if(mixedPage)for(var item:items)if("r0".equals(item.path("sourceObjectId").textValue()))
          ((ObjectNode)item).put("outcome","SUPERSEDED");
        assertEquals(4,items.size());
        String hash=outcomes.values().stream().filter(doc->doc.required("lot").equals(lot))
            .map(doc->str(doc,"outcomeHash")).findFirst().orElseThrow();
        assertEquals(outcomes.get(UDP+hash),outcomes.get(ONBOARDING+hash));
        var promoted=PeriodicAssent.result(lot,hash);
        var prior=promotions.putIfAbsent(h(lot),promoted);
        if(prior==null){
          assertEquals(grant.required("base"),head);
          head=promoted;
        }else assertEquals(head,promoted);
        calls.merge(h(lot),1,Integer::sum);
        interrupt(Cut.PROMOTION);
        return feed.put("nextAfter",items.size());
      }
      @Override JsonNode lotConclusions(String key,LotCredentials c){
        var doc=sent.get(key);
        var payload=doc.required("payload");
        var identity=payload.required("sourceIdentity");
        var result=obj().put("receipt_ref","ack:"+key).put("ingestion_id",str(payload,"ingestionId"))
            .put("content_hash",str(payload,"contentHash")).put("type_code",str(identity,"typeCode"))
            .put("source_object_id",str(identity,"sourceObjectId")).put("state","PROCESSED")
            .put("source_id",source).put("ingestion_run_id",str(doc.required("lot"),"ingestionRunId"))
            .put("handoff_id",key).putNull("failure_code").put("outcome","APPLIED");
        if(mixedPage && "r0".equals(identity.path("sourceObjectId").textValue()))
          result.put("outcome","SUPERSEDED").put("row_reason","SOURCE_ORDER_UNDECIDABLE");
        result.putArray("conclusions");
        return result;
      }
    };
  }
}
