package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistExchangeTest.fixture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.mock.env.MockEnvironment;

class CodelistV2ExchangeTest {
  static MappingInstallation installation(java.nio.file.Path dir,String tenant){
    String root=dir.toString();
    return new MappingInstallation(null,null,root,1000000,root,root,"test","",tenant,"i","u",
        "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",false);
  }
  @Test void unavailableThenExpiredPreflight(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    var pin=request("PREFLIGHT");
    var scope=pin.required("scope");
    var worker=new CodelistV2ReadWorker(null,installation(dir,str(scope,"tenant")));
    var absent=assertThrows(RuntimeException.class,()->worker.authorize(pin));
    assertFalse(absent instanceof CodelistExchange.Refusal);
    java.nio.file.Files.write(dir.resolve(PeriodicPreflight.name(scope)),canonical(pin.put("expiresAt","2020-01-01T00:00:00Z")));
    assertEquals("EXPIRED",assertThrows(CodelistExchange.Refusal.class,()->worker.authorize(pin)).getMessage());
  }
  @Test void withdrawalClosesEvenWithoutAMountedPreflight(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir){
    var pin=request("PREFLIGHT");
    var scope=pin.required("scope");
    var owner=installation(dir,str(scope,"tenant"));
    owner.journal.control(scope,s->s.put("revoked",true));
    var worker=new CodelistV2ReadWorker(null,owner);
    var refused=assertThrows(CodelistExchange.Refusal.class,()->worker.authorize(pin));
    assertEquals(410,refused.status);
    assertEquals("REVOKED",refused.getMessage());
  }

  private static ObjectNode request(String route){
    ObjectNode request=fixture(route).at("/request/body").deepCopy();
    request.putArray("extensions").add("ouf.codelist.v2");
    return request;
  }

  @Test void readinessRemainsV1()throws Exception{
    var http=CodelistExchangeTest.http("READY_FIRST_LOT");
    var identity=mock(CodelistIngress.Identity.class);
    var reader=mock(CodelistPrepublicationReader.class);
    when(identity.readySource(http,http.getHeader("OUF-Ready-Scope"))).thenReturn("synthetic");
    when(reader.capacity(any(),eq("synthetic"))).thenReturn(true);
    when(reader.epoch()).thenReturn(1L);
    var response=new CodelistIngress.First(identity,reader).ready(http);
    assertEquals(204,response.getStatusCode().value());
    assertNull(response.getBody());
    assertEquals("ouf.codelist.v1",response.getHeaders().getFirst("OUF-Ready-Profile"));
    for(String name:List.of("OUF-Ready-Scope","OUF-Ready-Cause"))
      assertEquals(http.getHeader(name),response.getHeaders().getFirst(name));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void checkAndInstallKeepApprovalAndEvidenceOutsidePublished(boolean third,@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)throws Exception{
    ObjectNode check=fixture("CHECK_I").at("/request/body").deepCopy();
    var bundle=check.withObject("/mapping");
    var model=check.withObject("/evidence/model");
    var leaf=bundle.withObject("/include/1/codelist");
    var source=model.withObject("/plan/leaves/1/codelist");
    var f=CodelistV2ScaleTest.synthetic(1);
    if(third)CodelistV3Test.upgrade(f);
    String profile=third?CodelistV3.PROFILE:CodelistV2.PROFILE;
    var pub=f.withObject("/published");
    var rule=f.withObject("/published/rule");
    for(String key:List.of("field","publicationSetId","valueMapRef"))rule.set(key,leaf.get("rule").get(key));
    for(String key:List.of("node","propertyIri"))rule.withObject("/target").set(key,leaf.get("rule").get(key));
    rule.withObject("/routes/0").set("field",rule.get("field"));
    rule.set("generation",bundle.get("generation"));
    var manifest=f.withObject("/manifest");
    for(String key:List.of("publicationSetId","generation"))manifest.set(key,rule.get(key));
    f.withObject("/pages/0").set("generation",rule.get("generation"));
    manifest.withObject("/pages/0").put("pageHash",h(f.at("/pages/0")));
    manifest.put("indexHash",h(without(manifest,"indexHash")));
    rule.set("indexHash",manifest.get("indexHash"));
    var context=f.withObject("/evidence/context");
    for(String key:List.of("tenant","sourceId"))context.set(key,bundle.get("scope").get(key));
    for(String key:List.of("analysisId","revision"))context.set(key,model.get(key));
    context.set("generation",rule.get("generation"));
    context.set("profileHash",model.at("/result/binding/profileHash"));
    context.set("catalogHash",model.at("/catalog/hash"));
    context.set("evidenceRef",source.get("evidenceRef"));
    f.withObject("/evidence/observations/0/input/0").set("field",rule.get("field"));
    var receipt=f.withObject("/receipt");
    receipt.setAll(context);
    for(String key:List.of("field","indexHash"))receipt.set(key,rule.get(key));
    CodelistV2ScaleTest.seal(f);
    leaf.setAll(pub);
    source.setAll(pub);
    var pin=CodelistV2RuntimeTest.pin(rule);
    model.withObject("/plan").putArray("valueMaps").add(pin);
    bundle.putArray("valueMaps").add(pin);
    var binding=model.withObject("/result/binding").put("planHash",h(model.get("plan")))
        .put("basisHash",h(without(model,"result")));
    model.withObject("/result/approval").set("basisHash",binding.get("basisHash"));
    leaf.withObject("/approval").set("basisHash",binding.get("basisHash"));
    bundle.withObject("/model").set("approval",model.at("/result/approval"));
    bundle.withObject("/model").set("binding",binding);
    var proof=check.withObject("/evidence");
    proof.putArray("extensions").add(profile);
    var publication=check.withObject("/publication");
    publication.putArray("extensions").add(profile);
    String old=str(publication,"checksum");
    publication.put("checksum",h(without(publication,"checksum")));
    var scope=bundle.withObject("/scope");
    scope.put("bundleRef",str(scope,"bundleRef").replace(old,str(publication,"checksum")));
    proof.set("scope",scope);
    bundle.put("bundleHash",h(without(bundle,"bundleHash")));
    proof.set("bundleHash",bundle.get("bundleHash"));
    var grant=request("PREFLIGHT").put("candidateHash",h(check)).put("evidenceHash",h(proof));
    grant.putArray("extensions").add(profile);
    grant.set("scope",scope);
    grant.set("bundleHash",bundle.get("bundleHash"));
    if(third)assertThrows(CodelistExchange.Refusal.class,()->CodelistV2Exchange.check(check,true,false));
    assertTrue(CodelistV2Exchange.check(check,!third,third));
    CodelistV2Exchange.request("CHECK_I",check,List.of());
    assertTrue(without(leaf,"approval").equals(pub) && without(source,"evidenceRef").equals(pub));
    CodelistV2.publication(without(leaf,"approval"));
    var db=new CodelistV2ScaleTest.Artifacts(f);
    var cache=new CodelistIndexCache(db,true);
    cache.v2=!third;
    cache.v3=third;
    var plan=new MappingPlan(bundle,MappingAuthority.candidateArchive(check,grant),null,false,cache);
    MappingInstallation.checkNative(publication,plan);
    var clock=Clock.fixed(Instant.parse("2026-03-02T09:00:00Z"),ZoneOffset.UTC);
    var authority=new MappingAuthority(dir,new LotJournal(dir,20000000),clock,
        str(grant.get("scope"),"tenant"),"i","u",mock(MappingDecisions.Reader.class));
    ExchangeScope.run(true,()->{
      var ack=authority.attest(check,grant,true);
      var expected=fixture("CHECK_I").at("/response/body").<ObjectNode>deepCopy();
      expected.putArray("extensions").add(profile);
      expected.put("attestationRef","ingestion:"+h(check).substring(7)).set("bundleHash",bundle.get("bundleHash"));
      assertTrue(expected.equals(ack));
      var udp=fixture("CHECK_U").at("/response/body").<ObjectNode>deepCopy();
      udp.putArray("extensions").add(profile);
      udp.set("bundleHash",bundle.get("bundleHash"));
      var install=proof.deepCopy();
      install.putArray("attestations").add(ack).add(udp);
      authority.verifyPeriodicAttestations(install,PeriodicPreflight.of(grant));
      var installed=new MappingPlan(bundle,MappingAuthority.archive(install,grant),null,false,cache);
      assertSame(plan.v2Resolvers.get(str(rule,"field")),installed.v2Resolvers.get(str(rule,"field")));
      assertEquals(4,db.reads);
      return null;
    });
    leaf.set("evidenceRef",source.get("evidenceRef"));
    assertThrows(RuntimeException.class,()->CodelistV2Exchange.request("CHECK_I",check,List.of()));
  }

  @Test void preflightAckHasOnlyTheHash()throws Exception{
    var body=request("PREFLIGHT");
    var http=CodelistExchangeTest.http("PREFLIGHT");
    http.setContent(canonical(body));
    http.removeHeader("Idempotency-Key");
    http.addHeader("Idempotency-Key",h(body));
    var proof=PeriodicPreflight.of(body,true);
    var installation=mock(MappingInstallation.class);
    when(installation.periodicEnabled()).thenReturn(true);
    when(installation.v2Enabled()).thenReturn(true);
    when(installation.exchange(body)).thenReturn(true);
    when(installation.receive(proof)).thenReturn(true);
    var identity=mock(MappingServiceIdentity.class);
    when(identity.verifyPreflight(http,proof)).thenReturn(MappingServiceIdentity.Profile.API);
    var ack=new MappingApi(installation,identity).preflight(http);
    assertEquals(200,ack.getStatusCode().value());
    assertTrue(obj().put("preflightHash",h(body)).equals(ack.getBody()));
    byte[] padded=canonical(body);
    for(int length:List.of(2097152,2097153)){
      var large=Arrays.copyOf(padded,length);
      Arrays.fill(large,padded.length,length,(byte)' ');
      var message=CodelistExchangeTest.http("PREFLIGHT");
      message.removeHeader("Idempotency-Key");
      message.addHeader("Idempotency-Key",h(body));
      message.setContent(large);
      when(identity.verifyPreflight(message,proof)).thenReturn(MappingServiceIdentity.Profile.API);
      assertEquals(length==2097152?200:413,new MappingApi(installation,identity).preflight(message).getStatusCode().value());
    }
    var legacy=CodelistExchangeTest.http("PREFLIGHT");
    var original=canonical(fixture("PREFLIGHT").at("/request/body"));
    var oversized=Arrays.copyOf(original,65537);
    Arrays.fill(oversized,original.length,oversized.length,(byte)' ');
    legacy.setContent(oversized);
    assertEquals(413,new MappingApi(installation,identity).preflight(legacy).getStatusCode().value());
  }

  @Test void bareIndexAndWrappedArtifacts()throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    var manifest=f.required("manifest");
    var index=obj().put("indexRef",str(manifest,"indexRef")).put("indexHash",str(manifest,"indexHash"));
    index.putArray("extensions").add("ouf.codelist.v2");
    for(int n=-1;n<=0;n++){
      var request=index.deepCopy().put("ordinal",n);
      boolean first=n<0;
      String name=first?"MANIFEST_I":"PAGE_I";
      CodelistV2Exchange.request(name,request,List.of());
      var doc=first?manifest:f.at("/pages/0");
      var expected=first?without(manifest,"indexHash"):doc;
      assertTrue(expected.equals(CodelistSemanticClient.verifiedV2(name,request,doc,h(expected),manifest)));
      var damaged=doc.<ObjectNode>deepCopy();
      if(first)damaged.put("edition","8");
      else damaged.withObject("/concepts/0").put("iri","urn:synthetic:other");
      assertThrows(CodelistV2Index.Integrity.class,()->CodelistSemanticClient.verifiedV2(name,request,damaged,h(expected),manifest));
      assertThrows(IllegalArgumentException.class,()->CodelistSemanticClient.verifiedV2(name,request,
          obj().set("content",doc),h(expected),manifest));
    }
    CodelistV2Exchange.request("PAGE_I",index.put("ordinal",65535),List.of());
    assertThrows(RuntimeException.class,()->CodelistV2Exchange.request("PAGE_I",index.put("ordinal",65536),List.of()));
    for(String kind:List.of("receipt","evidence")){
      String name="ARTIFACT_I_"+kind;
      var content=f.required(kind);
      var reply=obj().put("kind",kind).put("digest",h(content));
      var request=reply.deepCopy();
      for(String key:List.of("tenant","sourceId","generation"))request.set(key,f.get("receipt").get(key));
      request.putArray("extensions").add("ouf.codelist.v2");
      reply.set("content",content);
      CodelistV2Exchange.request(name,request,List.of());
      assertTrue(content.equals(CodelistSemanticClient.verifiedV2(name,request,reply,h(content),null)));
      var damaged=reply.deepCopy().put("digest",h(obj()));
      assertThrows(CodelistV2Index.Integrity.class,()->CodelistSemanticClient.verifiedV2(name,request,damaged,h(content),null));
      var malformed=reply.deepCopy();
      malformed.putObject("content");
      assertFalse(assertThrows(IllegalArgumentException.class,()->CodelistSemanticClient.verifiedV2(name,request,
          malformed,h(content),null)) instanceof CodelistV2Index.Integrity);
      reply.putArray("extensions").add("ouf.codelist.v2");
      assertThrows(IllegalArgumentException.class,()->CodelistSemanticClient.verifiedV2(name,request,reply,h(content),null));
    }
  }

  @Test void httpVerdictsWithoutNetwork()throws Exception{
    var env=new MockEnvironment().withProperty("ouf.ingestion.codelist-semantic-index-url",
        "https://semantic.example/api/internal/v1/semantic/row-model/codelist/index")
        .withProperty("ouf.ingestion.codelist-semantic-token-file","synthetic");
    var gateway=new CodelistGateway(env);
    var http=mock(HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(gateway,"http",http);
    HttpResponse<byte[]> reply=mock(HttpResponse.class);
    when(reply.headers()).thenReturn(HttpHeaders.of(Map.of("Retry-After",List.of("7200"),
        "Cache-Control",List.of("no-store"),"Content-Type",List.of("application/json")),(a,b)->true));
    when(http.<byte[]>sendAsync(any(),any())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(reply));
    try(var token=mockStatic(WorkloadTokenFile.class)){
      token.when(()->WorkloadTokenFile.read(any())).thenReturn("synthetic");
      var request=request("MANIFEST_I");
      for(int code:List.of(401,403,404,408,425,429,500,502,503,599,400,409,410,422)){
        when(reply.statusCode()).thenReturn(code);
        if(Set.of(400,409,410,422).contains(code)){
          assertEquals(code,assertThrows(CodelistExchange.Refusal.class,()->gateway.post("MANIFEST_I",request)).status);
        }else assertEquals(Duration.ofHours(2),assertThrows(LotRuntime.Transient.class,()->gateway.post("MANIFEST_I",request)).after);
      }
      when(reply.statusCode()).thenReturn(200);
      when(reply.body()).thenReturn(new byte[]{'{'});
      assertEquals(Duration.ofHours(2),assertThrows(LotRuntime.Transient.class,()->gateway.post("MANIFEST_I",request)).after);
      var info=mock(HttpResponse.ResponseInfo.class);
      when(info.statusCode()).thenReturn(200);
      when(http.<byte[]>sendAsync(any(),any())).thenAnswer(call->{
        var subscriber=call.<HttpResponse.BodyHandler<byte[]>>getArgument(1).apply(info);
        subscriber.onSubscribe(mock(java.util.concurrent.Flow.Subscription.class));
        subscriber.onNext(List.of(java.nio.ByteBuffer.allocate(2097153)));
        subscriber.onComplete();
        return subscriber.getBody().thenApply(bytes->reply).toCompletableFuture();
      });
      assertEquals("LIMIT",assertThrows(CodelistExchange.Refusal.class,()->gateway.post("PAGE_I",request("PAGE_I"))).getMessage());
    }
  }

  @Test void observationsAreBoundedBeforeSchemaTraversal(){
    var evidence=obj();
    var observations=evidence.putArray("observations");
    for(int i=0;i<=100000;i++)observations.addNull();
    var failure=assertThrows(CodelistExchange.Refusal.class,()->CodelistV2.schema("evidence",evidence));
    assertEquals("LIMIT",failure.getMessage());
  }

  private static JdbcTemplate leasedRead()throws Exception{
    var db=mock(JdbcTemplate.class);
    var rs=mock(java.sql.ResultSet.class);
    when(rs.getLong(1)).thenReturn(1L);
    when(rs.getInt(2)).thenReturn(1);
    doAnswer(i->List.of(i.<RowMapper<?>>getArgument(1).mapRow(rs,0))).when(db)
        .query(contains("returning fence"),any(RowMapper.class),any(Object[].class));
    when(db.update(contains("set refused"),any(Object[].class))).thenReturn(1);
    // The reservation of the index renews its deadline at every page.
    when(db.update(contains("set retry_v2=?,due="),any(Object[].class))).thenReturn(1);
    return db;
  }
  private static JsonNode mapping(JsonNode f){
    var receipt=f.get("receipt");
    var mapping=obj().put("generation",str(receipt,"generation")).put("bundleHash",h(f));
    mapping.putObject("scope").put("tenant",str(receipt,"tenant")).put("sourceId",str(receipt,"sourceId"));
    mapping.putArray("include").addObject().set("codelist",f.get("published"));
    return mapping;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void emittedRequestsMatchThePinnedDocumentsExactly(boolean third)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    if(third)CodelistV3Test.upgrade(f);
    String profile=third?CodelistV3.PROFILE:CodelistV2.PROFILE;
    var receipt=f.get("receipt");
    var manifest=f.required("manifest");
    var gateway=mock(CodelistGateway.class);
    var tx=mock(org.springframework.transaction.support.TransactionTemplate.class);
    var client=new CodelistSemanticClient(leasedRead(),tx,gateway,str(receipt,"tenant"),Long.MAX_VALUE);
    var requests=new LinkedHashMap<String,JsonNode>();
    var replies=new HashMap<String,JsonNode>();
    for(String kind:List.of("receipt","evidence")){
      String name="ARTIFACT_I_"+kind;
      var reply=obj().put("kind",kind).put("digest",h(f.get(kind)));
      var request=reply.deepCopy();
      for(String key:List.of("tenant","sourceId","generation"))request.set(key,receipt.required(key));
      request.putArray("extensions").add(profile);
      requests.put(name,request);
      replies.put(name,reply.set("content",f.get(kind)));
    }
    var index=obj().put("indexRef",str(manifest,"indexRef")).put("indexHash",str(manifest,"indexHash"));
    index.putArray("extensions").add(profile);
    requests.put("MANIFEST_I",index.deepCopy().put("ordinal",-1));
    requests.put("PAGE_I",index.deepCopy().put("ordinal",0));
    replies.put("MANIFEST_I",manifest);
    replies.put("PAGE_I",f.at("/pages/0"));
    when(gateway.post(anyString(),any())).thenAnswer(call->{
      String name=call.getArgument(0);
      CodelistV2Exchange.request(name,call.getArgument(1),List.of());
      assertTrue(call.getArgument(1).equals(requests.remove(name)));
      return replies.get(name);
    });
    client.stageV2(mapping(f));
    assertTrue(requests.isEmpty());
  }

  @Test void explicitRefusalsSurviveReadBoundary()throws Exception{
    var f=CodelistV2ScaleTest.synthetic(1);
    var receipt=f.get("receipt");
    var mapping=mapping(f);
    var db=leasedRead();
    var gateway=mock(CodelistGateway.class);
    var client=new CodelistSemanticClient(db,mock(org.springframework.transaction.support.TransactionTemplate.class),
        gateway,str(receipt,"tenant"),Long.MAX_VALUE);
    for(int code:List.of(400,409,410,422)){
      doThrow(new CodelistExchange.Refusal(code)).when(gateway).post(anyString(),any());
      assertEquals(code,assertThrows(CodelistExchange.Refusal.class,()->client.stageV2(mapping)).status);
    }
    var changed=obj().put("kind","receipt").put("digest",h(receipt));
    changed.set("content",receipt.<ObjectNode>deepCopy().put("revision",2));
    doReturn(changed).when(gateway).post(anyString(),any());
    assertEquals(Duration.ofSeconds(900),assertThrows(LotRuntime.Transient.class,()->client.stageV2(mapping)).after);
    doReturn(obj()).when(gateway).post(anyString(),any());
    var delay=assertThrows(LotRuntime.Transient.class,()->client.stageV2(mapping)).after;
    assertTrue(delay.toSeconds()>=5 && delay.toSeconds()<=6);
  }
}
