package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotRuntime.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.*;

@SpringBootTest
class CsvWorkersPostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired PeriodicReservationRepository reservations;
  @Autowired org.springframework.jdbc.core.simple.JdbcClient db;
  @TempDir Path dir;

  @ParameterizedTest @ValueSource(booleans={false,true})
  void missingDestinationClosesTheReservation(boolean bulk)throws Exception{
    var scenario=new CsvRelationTest();
    scenario.dir=dir;
    scenario.exercise(bulk,false,reservations);
  }

  @org.junit.jupiter.api.Test void twoPracticesOfOneSource()throws Exception{
    var scenario=new CsvLotVersionTest();
    scenario.directory=dir;
    scenario.twoPractices(reservations);
  }

  static String apiDirectory(Path dir){
    try{return Files.createDirectories(dir.resolve("api")).toString();}
    catch(java.io.IOException e){throw new AssertionError(e);}
  }
  static String csvDirectory(Path dir){
    try{return Files.createDirectories(dir.resolve("csv")).toString();}
    catch(java.io.IOException e){throw new AssertionError(e);}
  }
  static ObjectNode approved(JsonNode request){
    ObjectNode answer=request.deepCopy();
    return answer.put("contract","ouf.lot-candidate.v1").put("mode","CSV").put("state","APPROVED")
        .put("validUntil",System.currentTimeMillis()+25000);
  }
  static byte[] csvBytes() throws Exception {
    try(var in=CsvWorkersPostgresTest.class.getResourceAsStream("/exchange42/lot-control.json")){
      return str(parse(in.readAllBytes()),"csvUtf8").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
  }
  static ObjectNode candidate(byte[] bytes){
    return candidate(bytes,"object://test/file");
  }
  static ObjectNode candidate(byte[] bytes,String staging){
    var c=MappingActivation.candidate(true);
    var b=c.withObject("/publication");
    var nativeRuntime=b.withObject("/extractionProfile/runtime");
    nativeRuntime.put("stagingRef",staging).put("csvDelimiter",";");
    nativeRuntime.withObject("/execution").put("maxRows",20).put("maxColumns",20).put("maxCellChars",50)
        .put("expectedSize",bytes.length);
    b.put("bundleId",UUID.randomUUID().toString()).remove("checksum");
    b.put("checksum",h(b));
    var scope=c.withObject("/mapping/scope");
    scope.put("bundleRef",str(b,"bundleId")+":"+str(b,"bundleVersion")+":"+str(b,"checksum"));
    var mapping=c.withObject("/mapping");
    int configRevision=mapping.at("/model/revision").intValue()+1;
    mapping.put("configRevision",configRevision);
    c.withObject("/evidence").put("configRevision",configRevision);
    c.withObject("/evidence/nativeDecision").put("configRevision",configRevision);
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    c.withObject("/evidence").set("bundleHash",mapping.required("bundleHash"));
    return c;
  }

  @ParameterizedTest @ValueSource(strings={"historical","mixed","open","swapped","V1","V2","V3","numbered","links","links-revoked"})
  void checkedPublicationTwoWorkersAndLostReceipts(String access) throws Exception {
    boolean links=access.startsWith("links");
    boolean revoke=access.equals("links-revoked");
    var vector=access.equals("historical")?null:CsvLocalKeyTest.vector(access.startsWith("V")?access:"V3");
    // The cases share one database, so each one publishes a distinct bundle.
    var revision=vector==null?null:vector.required(access.equals("mixed")?"revision1":"revision2");
    var bytes=vector==null?csvBytes():str(vector,"csv").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var c=links?CsvColumnAccessTest.linked(true,true,true):
        vector==null?candidate(bytes):access.equals("open")?CsvColumnAccessTest.nativeCsv(CsvColumnAccessTest.Access.OPEN):
        CsvLocalKeyTest.candidate(revision);
    if(access.equals("numbered"))CsvListNumberedTest.numbered(c);
    if(revoke){
      c.withObject("/publication").put("bundleId",UUID.randomUUID().toString());
      CsvColumnAccessTest.seal(c);
    }
    if(access.equals("swapped")){
      c.withObject("/publication/dataAccessPolicies/0").put("label","OPEN");
      c.withObject("/publication/dataAccessPolicies/1").put("label","RESTRICTED");
      CsvColumnAccessTest.seal(c);
    }
    var mapping=c.withObject("/mapping");
    var scope=mapping.withObject("/scope");
    String tenant=str(scope,"tenant");
    var now=Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var template=MappingExchange.grant(c,now.plusSeconds(3600).toString()).put("gatewayCertificateSha256",h(scope));
    for(var stream:template.required("events"))((ObjectNode)stream.get(0)).put("effectiveAt",now.minusSeconds(1).toString());
    var proof=PeriodicPreflight.of(without(template,"events"));
    var identity=new MappingServiceIdentity(null,"owner","other",h(scope),tenant);
    String partition="csv-test";
    var base=CsvGrantVectors.head(scope,partition);
    var udp=UUID.randomUUID().toString();
    var entered=new CountDownLatch(1);
    var resume=new CountDownLatch(1);
    class Owners extends MappingActivation.Gateway {
      final Set<String> decisions=ConcurrentHashMap.newKeySet();
      void effect(){
        assertEquals(Set.of("ouf.onboarding.ingestion-decision.read","ouf.authorization.ingestion-decision.read"),decisions);
        decisions.clear();
      }
      @Override JsonNode candidate(JsonNode request,LotCredentials credentials){
        return approved(request);
      }
      JsonNode saved;
      int requests;
      Owners(){super(c,str(scope,"tenant"));}
      @Override JsonNode mappingDocument(String path,LotCredentials credentials,String capability,String lotState){
        String ref=java.net.URLEncoder.encode(str(scope,"bundleRef"),java.nio.charset.StandardCharsets.UTF_8);
        String decision="/ingestion-decision?scopeHash="+h(scope).substring(7);
        String internal="/api/internal/v1/";
        String runtime="/api/onboarding/v1/runtime/publications/";
        var routes=Map.of(
            internal+"onboarding"+decision,"ouf.onboarding.ingestion-decision.read",
            internal+"authorization"+decision,"ouf.authorization.ingestion-decision.read",
            internal+"onboarding/mapping-evidence/resolve?bundleRef="+ref,MappingAuthority.EVIDENCE,
            internal+"onboarding/mapping-bundles/resolve?bundleRef="+ref,READ,
            runtime+str(scope,"sourceId")+"/active",READ,runtime+"resolve?bundleRef="+ref,READ);
        assertEquals(routes.get(path),capability);
        assertTrue(grant!=null);
        if(capability.endsWith(".ingestion-decision.read"))decisions.add(capability);
        return super.mappingDocument(path,credentials,capability,lotState);
      }
      @Override JsonNode lotHead(JsonNode s,String key,LotCredentials credentials){
        assertEquals(scope,s);assertEquals(partition,key);return base;
      }
      @Override JsonNode grant(JsonNode request,LotCredentials credentials){
        assertEquals(base,request.required("base"));
        assertEquals(active.required("publicationId"),request.required("publicationId"));
        var lot=request.required("lot");
        assertEquals(8,lot.size());assertEquals(scope,lot.required("scope"));
        assertEquals(mapping.at("/model/revision"),lot.required("revision"));
        if(vector==null)assertNotEquals(mapping.required("configRevision"),lot.required("revision"));
        assertNotEquals(lot.required("lotId"),lot.required("ingestionRunId"));
        if(++requests==1){
          saved=request.deepCopy();
          entered.countDown();
          try{assertTrue(resume.await(15,TimeUnit.SECONDS));}catch(InterruptedException e){throw new AssertionError(e);}
          throw new LotRuntime.Transient(null);
        }
        assertEquals(saved,request);
        grant=template.deepCopy();
        return CsvGrantVectors.response((ObjectNode)grant,request,CsvGrantVectors.file(evidence.required("model"),mapping),udp);
      }
    }
    var owners=new Owners();
    template.withObject("/events/ONBOARDING/0").set("eventId",owners.active.required("publicationId"));
    var raw=new HashMap<String,String>();
    var sent=new HashMap<String,JsonNode>();
    var execution=new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"){
      @Override byte[] lotCsv(ExecutionBundle bundle,LotCredentials credentials,String capability){
        assertEquals("ouf.internal.object-storage.read",capability);
        verifyCsv(bytes,bytes.length,str(owners.grant.required("fileProof"),"fileHash"));
        return bytes;
      }
      @Override java.util.function.Supplier<JsonNode> startRaw(JsonNode lot,String type,String object,byte[] data,
          String key,LotCredentials creds,String cap){
        return ()->lotRaw(lot,type,object,data,key,creds,cap);
      }
      @Override java.util.function.Supplier<JsonNode> startLot(String route,JsonNode doc,String key,LotCredentials c,String hash){
        return ()->postLot(route,doc,key,c,hash);
      }
      @Override JsonNode lotRaw(JsonNode lot,String type,String object,byte[] data,String key,LotCredentials creds,String cap){
        owners.effect();
        assertEquals("datalake.write",cap);assertEquals("raw:"+object.substring(7),key);
        assertEquals(owners.saved.required("lot"),lot);
        if(vector==null)assertTrue(parse(data).has("sigla"));
        else assertTrue(has(vector.required("rawRows"),parse(data)));
        var previous=raw.putIfAbsent(key,digest(data));
        if(previous==null)throw new LotRuntime.Transient(null);
        assertEquals(previous,digest(data));
        return obj().put("objectRef","lake://"+UUID.nameUUIDFromBytes(data)).put("contentHash",previous)
            .put("typeCode",type).put("durable",true).put("state","VERIFIED");
      }
      boolean denied;
      @Override JsonNode postLot(String route,JsonNode doc,String key,LotCredentials credentials,String hash){
        owners.effect();
        if(vector==null && UDP.equals(route) && !denied){
          denied=true;
          throw LotFailure.csvHttp("outcome","UDP",403,new byte[0],null);
        }
        if(HANDOFF.equals(route)){
          var labels=arr();
          labels.addObject().put("labelId","OPEN");
          if(vector==null || access.equals("open") || links)assertEquals(labels,doc.at("/payload/dataAccessLabels"));
          else{
            int i=doc.at("/payload/lotOccurrence/ordinal").intValue();
            assertEquals(vector.at("/expected/payload/"+i),doc.at("/payload/canonicalPayload"));
            assertEquals(revision.at("/handoffs/"+i+"/payload/dataAccessLabels"),doc.at("/payload/dataAccessLabels"));
          }
          assertEquals(4,doc.size());assertEquals(digest(bytes),hash);
          assertEquals("handoff:"+str(doc.required("item"),"sourceObjectId").substring(7),key);
          CONTRACTS.validateDefinition("/ondata2/ouf.lot-outcome.v1.schema.json","lotHandoff",doc);
          CONTRACTS.validate("/contracts/rc3/handoff-payload-v1.json",doc.required("payload"));
        }else{
          assertTrue(Set.of(UDP,ONBOARDING).contains(route));assertNull(hash);
          CONTRACTS.validate("/ondata2/ouf.lot-outcome.v1.schema.json",doc);
          assertEquals(h(without(doc,"outcomeHash")),key);
        }
        var previous=sent.putIfAbsent(route+key,doc.deepCopy());
        if(previous==null)throw new LotRuntime.Transient(null);
        assertEquals(previous,doc);
        var ack=obj().put("duplicate",true).put("receiptRef",UUID.randomUUID().toString());
        return HANDOFF.equals(route)?ack.put("durable",true):ack.put("outcomeHash",key);
      }
    };
    var lostActivation=new java.util.concurrent.atomic.AtomicBoolean();
    var context=new org.springframework.mock.web.MockServletContext();
    context.setAttribute(it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME,
        CsvRoleTest.readers(tenant,"reader-u","reader-i"));
    Files.writeString(Path.of(csvDirectory(dir)).resolve(LotRuntime.READ),IngestionIamHttpBoundaryTest.token(
        IngestionIamHttpBoundaryTest.KEY,IngestionIamHttpBoundaryTest.ISSUER,"synthetic",tenant,
        "SERVICE",LotRuntime.READ,now.plusSeconds(3600),Map.of("client_id","reader-i")));
    class Replica {
      final MappingInstallation installation=new MappingInstallation(owners,execution,dir.toString(),2000000,
          dir.toString(),apiDirectory(dir),"unused","",tenant,"reader-i","reader-u",
          "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",false){
        @Override void activated(CsvPublication csv){
          owners.effect();
          super.activated(csv);
          if(lostActivation.compareAndSet(false,true))
            throw new org.springframework.dao.DataAccessResourceFailureException("lost",
                new org.postgresql.util.PSQLException("read",org.postgresql.util.PSQLState.CONNECTION_FAILURE,
                    new java.io.EOFException()));
        }
      };
      final MappingWorker worker;
      Replica(int step){
        installation.setServletContext(context);
        installation.configurePeriodic(PeriodicProfile.empty(),reservations,identity,null,"",false,true,true);
        installation.configureCsv(partition,csvDirectory(dir),"https://exchange.invalid");
        installation.csvLocalKeyEnabled=access.startsWith("V");
        installation.linksChoice=links;
        long seconds=step<=2?120L*step:240L+90L*(step-2);
        worker=new MappingWorker(installation,execution,null,false,Clock.fixed(now.plusSeconds(seconds),ZoneOffset.UTC));
      }
    }
    var first=new Replica(0);
    var second=new Replica(0);
    assertTrue(first.installation.receiveCsv(proof));
    assertTrue(second.installation.receiveCsv(proof));
    assertTrue(reservations.reserved(tenant,str(scope,"sourceId"),proof.checksum()));
    if(access.equals("swapped")){
      assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,
          ()->first.installation.compatibility(c,proof.body())).getMessage());
      assertThrows(RuntimeException.class,()->second.installation.csv(scope));
      assertTrue(raw.isEmpty() && sent.isEmpty());
      return;
    }
    var altered=c.deepCopy();
    altered.withObject("/publication").put("environment","changed");
    assertThrows(RuntimeException.class,()->first.installation.compatibility(altered,proof.body()));
    var local=second.installation.compatibility(c,proof.body());
    owners.evidence.putArray("attestations").add(local).add(((ObjectNode)local.deepCopy())
        .put("consumer","UDP").put("attestationRef",udp));
    var publication=obj().put("tenant",tenant).put("sourceId",str(scope,"sourceId"))
        .put("bundleRef",str(scope,"bundleRef")).put("version",str(mapping,"onboardingVersionId"));
    publication.set("configRevision",mapping.required("configRevision"));
    assertEquals(proof,reservations.control(publication,true));
    assertThrows(IllegalArgumentException.class,()->reservations.control(publication.deepCopy()
        .put("version",UUID.randomUUID().toString()),true));
    first.worker.poll();
    assertEquals(0,owners.requests);
    // Reservations that this version cannot read, before and after the good one in the list.
    String unique=UUID.randomUUID().toString().replace("-","");
    for(String name:List.of("0".repeat(32)+unique+".preflight","f".repeat(32)+unique+".preflight"))
      assertEquals(1,db.sql("""
          insert into ouf_ingestion.periodic_reservation(tenant_id,source_id,checksum,preflight_name,preflight_json,
            preflight_hash,expires_at,checked_at,csv_partition,csv_binding,csv_owner_hash)
          select tenant_id,:name,checksum,:name,'{"scope":{"tenant":1}}'::jsonb,preflight_hash,expires_at,checked_at,
            csv_partition,csv_binding,csv_owner_hash from ouf_ingestion.periodic_reservation where preflight_name=:good
          """).param("name",name).param("good",PeriodicPreflight.name(scope)).update());
    assertEquals(List.of(scope),reservations.waitingCsv(tenant,"",1));
    assertEquals(List.of(scope),reservations.waitingCsv(tenant,"",1000));
    assertEquals(2,db.sql("delete from ouf_ingestion.periodic_reservation where source_id like :unique")
        .param("unique","%"+unique+"%").update());
    MappingExchange.project(first.installation.authority,template,owners.evidence);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var pending=pool.submit(first.worker::poll);
      try{
        assertTrue(entered.await(15,TimeUnit.SECONDS));
        second.worker.poll();
        assertEquals(1,owners.requests);
      }finally{resume.countDown();}
      pending.get();
    }
    new Replica(1).worker.poll();
    assertTrue(lostActivation.get());
    assertFalse(reservations.waitingCsv(tenant,"",1000).contains(scope));
    var key=arr().add("csv-admission").add(scope);
    var journal=first.installation.journal;
    var paused=journal.control(key,ObjectNode::deepCopy);
    // The second claim saved the activation before failing: that progress restarts the ladder.
    assertEquals(1,paused.path("consecutiveFailures").asInt());
    long due=paused.path("due").asLong()-now.getEpochSecond();
    assertTrue(due>=125 && due<=126,"due "+due);
    new Replica(1).worker.poll();
    assertEquals(paused,journal.control(key,ObjectNode::deepCopy));
    assertTrue(journal.read(LotJournal.partition(owners.saved.required("lot"))).at("/jobs/verify").isEmpty());
    if(revoke){
      var lot=owners.saved.required("lot");
      second.worker.revoke(lot);
      for(int i=2;i<=5;i++)new Replica(i).worker.poll();
      assertTrue(journal.read(LotJournal.partition(lot)).path("revoked").asBoolean());
      assertTrue(raw.isEmpty() && sent.isEmpty());
      return;
    }
    // One delivery per poll: twice the objects need twice the turns.
    for(int i=2;i<=(links?64:32);i++)new Replica(i).worker.poll();
    assertTrue(journal.control(key,s->s.has("done") && s.path("attempts").asInt()==3).booleanValue());
    var state=first.installation.journal.read(LotJournal.partition(owners.saved.required("lot")));
    var phase=second.installation.journal.control(arr().add("csv-request").add(scope),s->str(s,"stage"));
    assertEquals("ACTIVE",phase);
    assertTrue(state.path("finished").asBoolean());
    int count=vector==null?2:vector.required("rawRows").size();
    if(links)count*=2; // Each row contributes the root and one linked object.
    assertEquals(2,owners.requests);assertEquals(count,raw.size());assertEquals(count+2,sent.size());
    assertEquals(2,state.at("/jobs/item-0/attempts").asInt());
    assertEquals(vector==null?3:2,state.at("/jobs/udp/attempts").asInt());
    assertEquals(2,state.at("/jobs/onboarding/attempts").asInt());
    assertEquals(sent.get(UDP+state.at("/outcome/outcomeHash").asText()),state.required("outcome"));
    assertEquals(sent.get(ONBOARDING+state.at("/outcome/outcomeHash").asText()),state.required("outcome"));
    assertFalse(state.has("checkpoint"));assertFalse(state.has("periodic"));
    var collision=PeriodicPreflight.of(((ObjectNode)proof.body().deepCopy()).put("generation","other"));
    assertFalse(second.installation.receiveCsv(collision));
    assertThrows(RuntimeException.class,()->first.installation.csv(scope));
  }
}
