package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;
import static it.comune.trieste.ouf.ingestion.PeriodicPeers.Cut.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

/** Mandatory in the standard suite. The return drill uses the same class on a populated V30 database. */
@SpringBootTest
@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.OrderAnnotation.class)
class PeriodicWorkersPostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired PeriodicReservationRepository reservations;
  @Autowired PeriodicScheduleRepository schedules;
  @Autowired PeriodicRunRepository runs;
  @Autowired ActivationRepository legacy;
  private Path dir;
  private PeriodicPeers peers;
  private UUID schedule;
  private int commits;
  private final List<JsonNode> requests=new ArrayList<>();
  private final Clock clock=new Clock(){
    public Instant instant(){return now;}
    public ZoneId getZone(){return ZoneOffset.UTC;}
    public Clock withZone(ZoneId zone){return Clock.fixed(now,zone);}
  };
  private Instant now=Instant.now();

  private final class Replica {
    final ActivationLoop loop;
    final MappingInstallation installation;
    final MappingWorker worker;
    final PeriodicSlotRepository slots;
    final VerticalCursorRepository cursors;
    PeriodicSlotRepository.Attempt attempt;
    VerticalCursorRepository.Lease lease;
    Runnable afterClaim=()->{};
    int sqlCalls;
    long checkpointMillis;

    Replica(boolean enabled,String fetch){this(PeriodicWorkersPostgresTest.this.peers,enabled,fetch);}
    Replica(PeriodicPeers peers,boolean enabled,String fetch){
      var gateway=peers.gateway();
      var execution=peers.execution();
      String root=peers.dir.toString();
      installation=new MappingInstallation(gateway,execution,root,peers.volume?32*1024*1024:2000000,root,root,peers.ingestionFingerprint,"",
          peers.tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
          "/api/internal/v1/authorization/ingestion-decision",true);
      installation.configurePeriodic(peers.profile,reservations,peers.identity,runs,fetch,enabled,true,true);
      var provider=new ObjectProvider<MappingInstallation>(){
        @Override public MappingInstallation getObject(){return installation;}
        @Override public MappingInstallation getIfAvailable(){return installation;}
      };
      var state=new RunStateRepository(db,JSON);
      state.configurePeriodic(peers.profile,enabled,true,true,true,true,true,true);
      state.periodicIdentity(peers.identity.certificate);
      slots=new PeriodicSlotRepository(db,state,JSON){
        @Override public Optional<Attempt> claim(String owner){
          var claimed=tx.execute(status->super.claim(owner));
          claimed.ifPresent(a->{attempt=a;afterClaim.run();});
          return claimed;
        }
        @Override public Instant renew(Attempt a,PeriodicPreflight p){
          return tx.execute(status->super.renew(a,p));
        }
        @Override public UUID prepare(Attempt a,PeriodicPreflight p,PublicationGatewayClient.VerifiedSlot v){
          return tx.execute(status->super.prepare(a,p,v));
        }
        @Override public void failed(Attempt a,RuntimeException failure){
          tx.executeWithoutResult(status->super.failed(a,failure));
        }
      };
      // The unscoped v1 scheduler must not dispatch other tests' sources from this shared database.
      var coordinator=new RunCoordinator(state,gateway,gateway){
        @Override public Optional<UUID> dispatchOne(String owner){return Optional.empty();}
      };
      loop=new ActivationLoop(gateway,legacy,coordinator);
      loop.configurePeriodic(new PeriodicActivation(peers.profile,reservations,schedules,provider));
      loop.configureSlots(new PeriodicSlotDispatcher(peers.profile,reservations,slots,gateway,provider));
      var calls=new java.util.concurrent.atomic.AtomicInteger();
      JdbcClient measured=peers.volume?sql->{calls.incrementAndGet();return db.sql(sql);}:db;
      cursors=new VerticalCursorRepository(measured,null,null,JSON,new RunExecutionRepository(measured,JSON)){
        @Override public Lease claimLot(JsonNode lot,JsonNode grant,ExecutionBundle bundle,String owner,Lease prior){
          lease=tx.execute(status->super.claimLot(lot,grant,bundle,owner,prior));
          return lease;
        }
        @Override public void commitLot(JsonNode journal,JsonNode grant,ExecutionBundle bundle,String hash,Lease current){
          int before=calls.get();
          long start=System.nanoTime();
          tx.executeWithoutResult(status->super.commitLot(journal,grant,bundle,hash,current));
          checkpointMillis=(System.nanoTime()-start)/1_000_000;
          sqlCalls=calls.get()-before;
          commits++;
          peers.interrupt(COMMIT);
        }
      };
      worker=new MappingWorker(installation,execution,cursors,true,clock);
      // The same scenario holds with the whole copy first (D-154): run it with the variable of the installation.
      if("true".equals(System.getenv("OUF_INGESTION_VERTICAL_COPY_ENABLED")))
        org.springframework.test.util.ReflectionTestUtils.setField(worker,"wholeCopy",true);
    }
  }

  private Replica restart(){return new Replica(true,"test.fetch");}
  private int count(String sql){
    return db.sql(sql).param("s",peers.source).query(Integer.class).single();
  }
  private int runsCount(){return count("select count(*) from ouf_ingestion.ing_run where source_id=:s");}
  private int checkpoints(){
    return count("""
        select count(*) from ouf_ingestion.checkpoint_history join ouf_ingestion.ing_run using(run_id)
        where source_id=:s
        """);
  }

  // First: it ends with a check of the whole database, where the other scenarios leave their sources active.
  @Test @Timeout(300) @org.junit.jupiter.api.Order(1)
  void publicationRaceRestartsAndVeto(@TempDir Path temporary) throws Exception {
    assertEquals(17,db.sql("select current_setting('server_version_num')::int/10000").query(Integer.class).single());
    assertEquals(3,db.sql("""
        select count(*) from ouf_ingestion.flyway_schema_history where success and version in ('30','31','32')
        """).query(Integer.class).single());
    String retained=System.getProperty("ouf.test.periodic-journal");
    if(retained!=null){
      assertEquals("synthetic",System.getenv("OUF_LOT_RETURN_FIXTURE"));
      dir=Files.createDirectory(Path.of(retained));
    }else dir=temporary;
    peers=new PeriodicPeers(dir);
    var first=restart();
    var ingress=new PeriodicIngress(peers,first.installation);
    String reserved="select count(*) from ouf_ingestion.periodic_reservation where source_id=:s";
    for(var fault:PeriodicIngress.Fault.values()){
      ingress.rejectPreflight(fault);
      assertEquals(0,count(reserved),fault.name());
    }
    assertEquals(peers.proof.hash(),ingress.preflight());
    assertEquals(1,count(reserved));
    assertEquals(peers.proof.hash(),reservations.read(peers.scope,false).hash());
    ingress.rejectCompatibility();
    assertEquals(0,count(reserved+" and checked_at is not null"));
    peers.attest(ingress.compatibility());
    assertEquals(peers.proof.hash(),reservations.read(peers.scope,true).hash());
    peers.publishDecisions(ingress);
    for(var off:List.of(new Replica(false,"test.fetch"),new Replica(true,""))){
      assertFalse(off.installation.periodicEnabled());
      new PeriodicIngress(peers,off.installation).assertDisabled();
      assertThrows(IllegalArgumentException.class,()->off.installation.receive(peers.proof));
      off.loop.tick();
      off.worker.poll();
      assertNull(off.attempt);
      assertEquals(0,runsCount());
      assertTrue(peers.grants.isEmpty() && peers.pages.isEmpty());
    }
    int limit=db.sql("select global_running_limit from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL'")
        .query(Integer.class).single();
    try {
      // Other standard tests can leave a one-source cap and unrelated active runs.
      capacity(128);
      claimRace(first);
      for(int generation=1;generation<=3;generation++){
        if(generation>1){
          awaitDue();
          restart().loop.tick();
        }
        assertEquals(generation,runsCount());
        var request=restart().slots.pending(schedule).orElseThrow();
        assertEquals(generation,request.path("snapshotGeneration").asInt());
        assertEquals(generation,request.at("/lot/sequenceNo").asInt());
        assertEquals(peers.head,request.required("base"));
        requests.add(request);
        consume(request,generation);
        audit(generation);
      }
      assertThrows(IllegalArgumentException.class,()->reservations.predecessorChecksums(""));
      awaitDue();
      veto();
      audit(3);
      assertEquals(3,commits);
      assertEquals(2,peers.receiptCalls);
      assertTrue(peers.discoveries>=7);
      assertTrue(reservations.predecessorChecksums("").contains(peers.proof.checksum()));
      for(var request:requests)reportSlot(request);
      if(retained!=null)returnProbes(temporary);
    } finally {
      capacity(limit);
    }
  }

  /**
   * A lot longer than its grant. At the end of the day it waits, without losing or repeating anything. When the owners
   * confirm the same mandate it goes on from there, and when they refuse it closes.
   */
  @org.junit.jupiter.params.ParameterizedTest @Timeout(300)
  @org.junit.jupiter.params.provider.ValueSource(strings={"renewed","refused","not started"})
  void aLotLongerThanItsGrantWaitsForTheRenewal(String event,@TempDir Path temporary) throws Exception {
    boolean refused="refused".equals(event), started=!"not started".equals(event);
    dir=temporary;
    peers=new PeriodicPeers(dir,null,45,45);
    var replica=restart();
    var ingress=new PeriodicIngress(peers,replica.installation);
    ingress.preflight();
    peers.attest(ingress.compatibility());
    peers.publishDecisions(ingress);
    int limit=db.sql("select global_running_limit from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL'")
        .query(Integer.class).single();
    try {
      capacity(128);
      discover();
      replica.loop.tick();
      var request=replica.slots.pending(schedule).orElseThrow();
      var lot=request.required("lot");
      now=Instant.now();
      if(started)pollUntil(replica,()->journal(lot).at("/jobs/item-0").has("receipt"));
      else{
        peers.cut=GRANT;
        crashAfterGrant(replica,dir.resolve(h(lot).substring(7)+".grant"));
      }
      int sent=started?1:0;
      assertEquals(sent,peers.sent.size());
      long left=Duration.between(Instant.now(),peers.proof.expiresAt()).toMillis();
      assertTrue(left>0,"the first part must end within the grant");
      Thread.sleep(left+5);
      now=Instant.now();
      advance(replica,6);
      assertEquals(sent,peers.sent.size());
      assertEquals(!started,journal(lot).isEmpty());
      assertFalse(journal(lot).has("revoked") || attempt(request,"periodic-start").has("stop"));
      for(var job:journal(lot).path("jobs"))assertFalse(job.has("stop"),job.toString());
      peers.renew();
      peers.deny=refused;
      assertEquals(peers.proof.hash(),ingress.preflight());
      assertEquals(peers.proof.expiresAt(),Instant.parse(str(ingress.compatibility(),"expiresAt")));
      replica.loop.tick();
      advance(replica,60);
      if(refused){
        assertEquals(1,peers.sent.size());
        assertTrue(replica.installation.authority.revoked(peers.scope));
        assertEquals(0,checkpoints());
        assertTrue(peers.promotions.isEmpty());
        return;
      }
      assertTrue(journal(lot).path("finished").asBoolean(),()->journal(lot).required("jobs").toString());
      assertEquals(h(request),attempt(request,"periodic-close").path("done").asText());
      assertEquals(4,peers.sent.size());
      for(String key:peers.sent.keySet())assertEquals(1,peers.calls.get(key).intValue());
      assertEquals(1,peers.grants.size());
      assertEquals(1,checkpoints());
    } finally {
      capacity(limit);
    }
  }
  /**
   * Past its day a lot asks first. Its owners renew the reservation only after a question, so waiting for the
   * reservation before asking would stop both sides forever, at any point of the lot.
   */
  @org.junit.jupiter.params.ParameterizedTest @Timeout(300)
  @org.junit.jupiter.params.provider.ValueSource(strings={"started","not started","committed","finished"})
  void theQuestionOfTheLotStartsItsRenewal(String point,@TempDir Path temporary) throws Exception {
    var replica=longLot(temporary);
    var ingress=new PeriodicIngress(peers,replica.installation);
    peers.written=PeriodicRenewalTest.messages();
    int limit=runningLimit();
    try {
      capacity(128);
      var request=reach(replica,point);
      var lot=request.required("lot");
      int sent=peers.sent.size(),promotions=peers.promotions.size(),before=peers.asked.get();
      peers.waits=true;
      awaitExpiry();
      advance(replica,1);
      assertTrue(peers.asked.get()>before,"nobody would start the renewal");
      // Each operation in progress asks once, then has its time: passes of the same instant do not ask again.
      now=now.minusSeconds(60);
      for(int i=0;i<4;i++)replica.worker.poll();
      int asked=peers.asked.get();
      assertTrue(asked<=before+8,"at most one pair for each of the four records");
      for(int i=0;i<5;i++)replica.worker.poll();
      assertEquals(asked,peers.asked.get());
      advance(replica,6);
      assertTrue(peers.asked.get()>asked);
      waiting(request,sent,promotions);

      peers.renew();
      // The validity as Onboarding writes it: microseconds.
      peers.proof=peers.proof.until(Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS).plusSeconds(86399).toString());
      assertEquals(peers.proof.hash(),ingress.preflight());
      // The owners may already say yes while the CHECK is still on its way.
      replica.loop.tick();
      advance(replica,6);
      waiting(request,sent,promotions);
      // After a crash Onboarding repeats both messages.
      for(int i=0;i<2;i++){
        assertEquals(peers.proof.hash(),ingress.preflight());
        assertEquals(peers.proof.expiresAt(),Instant.parse(str(ingress.compatibility(),"expiresAt")));
      }
      replica.loop.tick();
      advance(replica,60);
      assertTrue(journal(lot).path("finished").asBoolean(),()->journal(lot).toString());
      assertEquals(h(request),attempt(request,"periodic-close").path("done").asText());
      assertEquals(4,peers.sent.size());
      for(String key:peers.sent.keySet())assertEquals(1,peers.calls.get(key).intValue());
      assertEquals(1,peers.grants.size());
      assertEquals(1,checkpoints());
    } finally {
      capacity(limit);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest @Timeout(300)
  @org.junit.jupiter.params.provider.ValueSource(strings={"after","after, refused","after, rotated","after, consent ended"})
  void r552TheReplyWithTheGrantIsLost(String kind,@TempDir Path temporary) throws Exception {
    var replica=longLot(temporary);
    var ingress=new PeriodicIngress(peers,replica.installation);
    peers.written=PeriodicRenewalTest.messages();
    int limit=runningLimit();
    try {
      capacity(128);
      discover();
      replica.loop.tick();
      var request=replica.slots.pending(schedule).orElseThrow();
      var lot=request.required("lot");
      String stem=h(lot).substring(7);
      now=Instant.now();
      peers.loseGrantReply=true;
      replica.worker.poll();
      peers.loseGrantReply=false;
      assertEquals(1,peers.calls.get(h(request)).intValue());
      assertTrue(replica.installation.authority.pinned(request).isEmpty());
      awaitExpiry();
      advance(replica,6);
      waiting(request,0,0);
      peers.renew();
      if(kind.endsWith("rotated") || kind.endsWith("ended")){
        peers.rotate();
        replica=restart();
        ingress=new PeriodicIngress(peers,replica.installation);
      }
      ingress.preflight();
      ingress.compatibility();
      replica.loop.tick();
      now=Instant.ofEpochSecond(attempt(request,"periodic-start").required("due").longValue());
      int before=peers.asked.get();
      if(kind.endsWith("ended")){
        peers.consentEnded=true;
        replica.worker.poll();
        peers.consentEnded=false;
        advance(restart(),6);
        assertEquals("EXPIRED",str(attempt(request,"periodic-start"),"reason"));
        assertArrayEquals(canonical(peers.grant),Files.readAllBytes(dir.resolve(stem+".grant")));
        assertTrue(Files.notExists(dir.resolve(stem+".activation")));
        assertTrue(peers.pages.isEmpty() && peers.raw.isEmpty() && peers.sent.isEmpty());
        assertEquals(0,checkpoints());
        return;
      }
      boolean refused=kind.endsWith("refused");
      peers.deny=refused;
      if(!refused){
        peers.cut=GRANT;
        crashAfterGrant(replica,dir.resolve(stem+".grant"));
        assertEquals(before,peers.asked.get());
        assertTrue(Files.notExists(dir.resolve(stem+".activation")));
        assertTrue(Files.notExists(dir.resolve(h(peers.scope).substring(7)+".json")));
        assertTrue(peers.pages.isEmpty() && peers.raw.isEmpty());
        resume(attempt(request,"periodic-start"));
      }
      // Exercise both entries: a direct refusal in project(), and confirmation after restart.
      var a=restart();
      var b=restart();
      if(!refused)assertEquals(peers.grant,a.installation.authority.pinned(request).orElseThrow().required("grant"));
      // B owns periodic-start. A must not activate from the archived grant while
      // the fresh Authorization reply is still in flight.
      peers.delayNextAuthorization.set(true);
      try(var pool=Executors.newSingleThreadExecutor()){
        var right=pool.submit(b.worker::poll);
        try{
          assertTrue(peers.positive.await(10,TimeUnit.SECONDS));
          var start=attempt(request,"periodic-start");
          assertTrue(start.has("token"));
          a.worker.poll();
          assertEquals(start,attempt(request,"periodic-start"));
          assertFalse(journal(lot).has("lot"));
          assertTrue(peers.pages.isEmpty() && peers.raw.isEmpty() && peers.sent.isEmpty());
          assertEquals(0,checkpoints());
        }finally{peers.release.countDown();}
        right.get();
      }
      int asked=peers.questions(),announced=peers.announced.get();
      assertTrue(peers.asked.get()>=before+2);
      if(!refused){
        // B's single tick verified the lot and acquired both PostgreSQL leases.
        // Advancing the worker clock alone cannot expire clock_timestamp() leases.
        assertTrue(journal(lot).at("/jobs/verify").has("receipt"));
        assertNotNull(b.lease);
        advance(a,1);
        assertNull(a.lease);
        var read=journal(lot).at("/jobs/read");
        assertEquals("PENDING",str(read,"reason"));
        assertFalse(read.has("stop"));
        assertTrue(peers.pages.isEmpty() && peers.raw.isEmpty() && peers.sent.isEmpty());
        expire(b.lease);
        advance(a,89);
      }else advance(a,90);
      assertEquals(2,peers.calls.get(h(request)).intValue());
      assertEquals(1,peers.grants.size());
      if(refused){
        assertOnlyAnnounced(asked,announced);
        assertEquals("REVOKED",str(attempt(request,"periodic-start"),"reason"));
        assertArrayEquals(canonical(peers.grant),Files.readAllBytes(dir.resolve(stem+".grant")));
        assertTrue(a.installation.journal.control(peers.scope,s->s.has("denial")).booleanValue());
        assertTrue(peers.pages.isEmpty() && peers.raw.isEmpty() && peers.sent.isEmpty());
        assertTrue(Files.notExists(dir.resolve(stem+".activation")));
        assertEquals(0,checkpoints());
      }else{
        assertTrue(journal(lot).path("finished").asBoolean());
        assertEquals(h(request),str(attempt(request,"periodic-close"),"done"));
        assertEquals(4,peers.sent.size());
        for(String key:peers.sent.keySet())assertEquals(1,peers.calls.get(key).intValue());
        assertEquals(1,checkpoints());
      }
    } finally {capacity(limit);}
  }

  @Test @Timeout(300)
  void renewalBetweenLotsPreparesTheNextSlotFromTheSamePublication(@TempDir Path temporary) throws Exception {
    var replica=longLot(temporary);
    var firstCheck=peers.evidence.at("/attestations/0");
    int limit=runningLimit();
    try {
      capacity(128);
      discover();
      for(int day=1;day<=3;day++){
        if(day>1){
          awaitExpiry();
          awaitDue();
          var previous=replica;
          if(day==3)peers.rotate();
          replica=restart();
          var ingress=new PeriodicIngress(peers,replica.installation);
          peers.nextDay();
          assertEquals(peers.proof.hash(),ingress.preflight());
          assertEquals(peers.proof.hash(),ingress.preflight());
          assertThrows(LotRuntime.Transient.class,()->reservations.read(peers.scope,true));
          var check=ingress.compatibility();
          assertEquals(check,ingress.compatibility());
          assertEquals(without(firstCheck,"expiresAt"),without(check,"expiresAt"));
          assertEquals(peers.proof.expiresAt(),Instant.parse(str(check,"expiresAt")));
          peers.publishDecisions(ingress);
          if(day==3){
            var discovery=restart();
            discovery.loop.configureSlots(null);
            discovery.loop.tick();
            assertTrue(previous.slots.claim("retired").isEmpty());
          }
        }
        replica.loop.tick();
        var request=replica.slots.pending(schedule).orElseThrow();
        assertEquals(day,request.required("snapshotGeneration").asInt());
        now=Instant.now();
        advance(replica,60);
        assertEquals(h(request),str(attempt(request,"periodic-close"),"done"));
        assertEquals(day,checkpoints());
        assertEquals(4*day,peers.sent.size());
        var saved=replica.installation.journal.control(peers.scope,ObjectNode::deepCopy);
        assertEquals(day-1,saved.path("previousAttestations").size());
        assertEquals(day-1,saved.path("previousInstallations").size());
        if(day>1)assertEquals(firstCheck,saved.at("/previousAttestations/0"));
        for(String producer:List.of("ONBOARDING","AUTHORIZATION"))
          assertEquals(day,saved.at("/events/"+producer).size());
      }
    } finally {capacity(limit);}
  }

  /** The first answer after the day can also be a refusal: it closes the lot, and nobody asks again. */
  @org.junit.jupiter.params.ParameterizedTest @Timeout(300)
  @org.junit.jupiter.params.provider.ValueSource(strings={"started","not started"})
  void aRefusalToTheQuestionOfTheLotClosesIt(String point,@TempDir Path temporary) throws Exception {
    var replica=longLot(temporary);
    int limit=runningLimit();
    try {
      capacity(128);
      var request=reach(replica,point);
      var lot=request.required("lot");
      int sent=peers.sent.size();
      peers.deny=true;
      awaitExpiry();
      advance(replica,1);
      assertTrue(replica.installation.authority.revoked(peers.scope));
      assertTrue(point.equals("started")
          ?journal(lot).required("jobs").valueStream().anyMatch(job->job.has("stop"))
          :attempt(request,"periodic-start").has("stop"));
      int asked=peers.questions(),announced=peers.announced.get();
      advance(replica,60);
      assertOnlyAnnounced(asked,announced);
      assertEquals(sent,peers.sent.size());
      assertEquals(0,checkpoints());
      assertTrue(peers.promotions.isEmpty());
    } finally {
      capacity(limit);
    }
  }

  /** A source whose first day lasts 45 seconds, ready for its first lot. */
  @org.junit.jupiter.params.ParameterizedTest @Timeout(180)
  @org.junit.jupiter.params.provider.ValueSource(strings={"not started","started","committed","finished","lost","handoff","denied","withdrawn"})
  void earlyRotationResumesOnlyTheSameLot(String point,@TempDir Path temporary) throws Exception {
    var old=timedLot(temporary,3600);
    int limit=runningLimit();
    try {
      capacity(128);
      JsonNode request;
      if(point.equals("lost")){
        discover();
        old.loop.tick();
        request=old.slots.pending(schedule).orElseThrow();
        peers.loseGrantReply=true;
        old.worker.poll();
        peers.loseGrantReply=false;
        assertTrue(old.installation.authority.pinned(request).isEmpty());
      }else request=reach(old,Set.of("denied","withdrawn","handoff").contains(point)?"started":point);
      if(point.equals("handoff")){
        peers.cut=HANDOFF;
        assertThrows(PeriodicPeers.Crash.class,old.worker::poll);
        assertEquals(2,peers.sent.size());
      }
      var lot=request.required("lot");
      var original=peers.proof;
      var leaf=peers.gatewayCertificate;
      var before=attempt(request,"periodic-start");
      int sent=peers.sent.size(),promoted=peers.promotions.size();
      peers.rotate();
      var next=restart();
      var http=new PeriodicIngress(peers,next.installation);
      http.connection=leaf;
      http.rejectPreflight(null);
      http.connection=null;
      http.rejectPreflight(PeriodicIngress.Fault.SOURCE);
      for(String field:List.of("candidateHash","generation","evidenceHash")){
        var changed=PeriodicPreflight.of(without(peers.proof.body(),field).put(field,h(arr().add("other"))));
        http.preflight(changed,null,409);
        assertEquals(original.hash(),reservations.read(peers.scope,true).hash());
      }
      ObjectNode differentScope=peers.proof.body().deepCopy();
      differentScope.withObject("/scope").put("bundleRef","other:1:"+original.checksum());
      http.preflight(PeriodicPreflight.of(differentScope),null,409);
      assertEquals(original.hash(),reservations.read(peers.scope,true).hash());
      http.preflight(original.until(peers.proof.expiresAt().toString()),null,403);
      assertEquals(peers.proof.hash(),http.preflight());
      assertEquals(before,attempt(request,"periodic-start"));
      assertTrue(Instant.now().isBefore(original.expiresAt()));
      assertThrows(LotRuntime.Transient.class,()->reservations.read(peers.scope,true));
      if(old.lease!=null)assertFalse(old.cursors.liveLot(old.lease));
      assertEquals(original.hash(),str(http.preflight(original,null,200),"preflightHash"));
      assertEquals(peers.proof.hash(),reservations.read(peers.scope,false).hash());
      now=Instant.now().plusSeconds(120);
      var saved=journal(lot);
      advance(old,2);
      assertEquals(before,attempt(request,"periodic-start"));
      assertEquals(saved,journal(lot));
      waiting(request,sent,promoted);
      http.compatibility();
      advance(next,2);
      waiting(request,sent,promoted);
      // A second early replacement before any work can resume.
      var middle=peers.proof;
      if(point.equals("started")){
        peers.rotate();
        http=new PeriodicIngress(peers,restart().installation);
      }else peers.proof=middle.until(middle.expiresAt().plusSeconds(600).toString());
      assertEquals(peers.proof.hash(),http.preflight());
      assertEquals(middle.hash(),str(http.preflight(middle,null,200),"preflightHash"));
      assertEquals(peers.proof.expiresAt(),Instant.parse(str(http.compatibility(),"expiresAt")));
      peers.deny=point.equals("denied");
      if(point.equals("withdrawn")){
        var withdrawal=obj().put("eventId",UUID.randomUUID().toString()).put("sequence",1)
            .put("version",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS).toString());
        for(String key:List.of("tenant","sourceId","bundleRef"))withdrawal.set(key,peers.scope.required(key));
        next.installation.authority.withdrawals.receive(withdrawal,str(withdrawal,"eventId"));
      }
      var live=restart();
      live.loop.tick();
      int asked=peers.asked.get();
      if(!point.equals("withdrawn")){
        advance(old,2);
        waiting(request,sent,promoted);
      }
      advance(live,100);
      if(peers.deny || point.equals("withdrawn")){
        assertTrue(live.installation.authority.revoked(peers.scope));
        assertEquals(sent,peers.sent.size());
        assertEquals(0,checkpoints());
        return;
      }
      assertTrue(peers.asked.get()>=asked+2);
      assertEquals(h(request),str(attempt(request,"periodic-close"),"done"));
      assertEquals(h(peers.grant),str(journal(lot),"grantHash"));
      assertEquals(4,peers.sent.size());
      assertEquals(4,peers.raw.size());
      assertEquals(2,journal(lot).required("rows").size());
      if(point.equals("handoff")){
        requests.add(request);
        audit(1);
      }else for(String key:peers.sent.keySet())assertEquals(1,peers.calls.get(key).intValue());
      assertEquals(point.equals("lost")?2:1,peers.calls.get(h(request)).intValue());
      assertEquals(1,checkpoints());
      assertEquals(1,runsCount());
    } finally {capacity(limit);}
  }

  @Test @Timeout(120)
  void aGenerationThatNeverRequestedTheGrantCannotIdentifyIt(@TempDir Path temporary) throws Exception {
    var old=timedLot(temporary,3600);
    int limit=runningLimit();
    try {
      capacity(128);
      discover();
      old.loop.tick();
      var request=old.slots.pending(schedule).orElseThrow();
      peers.rotate();
      var live=restart();
      var http=new PeriodicIngress(peers,live.installation);
      http.preflight();
      http.compatibility();
      live.loop.tick();
      var slot=runs.read(id(request.required("lot"),"ingestionRunId"));
      assertThrows(IllegalArgumentException.class,()->slot.issuer(peers.template));
      peers.template.put("gatewayCertificateSha256",peers.identity.certificate);
      now=Instant.now();
      advance(live,80);
      assertEquals(1,peers.calls.get(h(request)).intValue());
      assertEquals(4,peers.sent.size());
      assertEquals(1,checkpoints());
    } finally {capacity(limit);}
  }

  @org.junit.jupiter.params.ParameterizedTest @Timeout(120)
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void aDecisionInFlightCannotAuthorizeAnOlderReplica(boolean veto,@TempDir Path temporary) throws Exception {
    var old=timedLot(temporary,3600);
    int limit=runningLimit();
    try(var pool=Executors.newSingleThreadExecutor()){
      capacity(128);
      var request=reach(old,"started");
      var lot=request.required("lot");
      var stale=runs.read(id(lot,"ingestionRunId"));
      // A fresh worker has no cached decision. Allow it to take the previous lease.
      expire(old.lease);
      var other=restart();
      peers.deny=veto;
      peers.delayNextAuthorization.set(true);
      var late=pool.submit(other.worker::poll);
      try{
        assertTrue(peers.positive.await(10,TimeUnit.SECONDS));
        peers.rotate();
        var next=restart();
        var http=new PeriodicIngress(peers,next.installation);
        http.preflight();
        http.compatibility();
        next.loop.tick();
        assertEquals(peers.proof.hash(),runs.read(id(lot,"ingestionRunId")).preflightHash());
        assertThrows(LotRuntime.Transient.class,()->runs.current(stale,()->fail("late write")));
        try(var attempt=new PeriodicAttempt()){
          PeriodicAttempt.observe(stale);
          assertThrows(LotRuntime.Transient.class,()->runs.start(peers.grant));
          assertThrows(LotRuntime.Transient.class,()->runs.reconcile(peers.grant,"late","late",null));
        }
      }finally{peers.release.countDown();}
      late.get(15,TimeUnit.SECONDS);
      if(veto){
        peers.deny=false;
        var live=restart();
        advance(live,6);
        assertTrue(live.installation.authority.revoked(peers.scope));
        assertEquals(1,peers.sent.size());
        assertEquals(0,checkpoints());
        return;
      }
      waiting(request,1,0);
      assertFalse(journal(lot).at("/jobs/item-1").has("receipt"));
      advance(restart(),80);
      assertEquals(4,peers.sent.size());
      assertEquals(1,checkpoints());
      assertEquals(h(request),str(attempt(request,"periodic-close"),"done"));
    } finally {capacity(limit);}
  }

  @Test @Timeout(180)
  void replacementRollsBackAtEveryWriteAndReplaysTheCheck(@TempDir Path temporary) throws Exception {
    var old=timedLot(temporary,3600);
    int limit=runningLimit();
    try {
      capacity(128);
      var request=reach(old,"started");
      var run=id(request.required("lot"),"ingestionRunId");
      var prior=runs.read(run);
      var priorProof=peers.proof;
      peers.rotate();
      // Transaction-local fault injection. Table names are fixed by the test.
      for(String table:List.of("periodic_reservation","periodic_preflight_history","ing_schedule","ing_partition","api_cursor")){
        var operation=table.equals("periodic_preflight_history")?"insert":"update";
        var failure=assertThrows(org.springframework.dao.DataAccessException.class,()->tx.executeWithoutResult(status->{
          db.sql("""
              create function ouf_ingestion.interrupt_rotation() returns trigger language plpgsql as $rotation$
              begin raise exception 'rotation interrupted on %', TG_TABLE_NAME; end; $rotation$
              """).update();
          db.sql("create trigger interrupt_rotation after "+operation+" on ouf_ingestion."+table+
              " for each row execute function ouf_ingestion.interrupt_rotation()").update();
          reservations.receive(peers.proof);
        }));
        assertTrue(failure.getMostSpecificCause().getMessage().contains("rotation interrupted on "+table));
        assertEquals(prior,runs.read(run));
        assertTrue(old.cursors.liveLot(old.lease));
        assertEquals("CURRENT",phase(priorProof));
      }
      var next=restart();
      var ingress=new PeriodicIngress(peers,next.installation);
      assertEquals(peers.proof.hash(),ingress.preflight());
      assertEquals("PREVIOUS",phase(priorProof));
      assertEquals("VERIFYING",phase(peers.proof));
      assertFalse(reservations.receive(priorProof.until(peers.proof.expiresAt().plusSeconds(1).toString())));
      assertThrows(PeriodicPeers.Crash.class,()->tx.executeWithoutResult(status->{
        reservations.attest(peers.proof,false,()->{
          next.installation.authority.attestPeriodic(peers.candidate,peers.proof);
          throw new PeriodicPeers.Crash();
        });
      }));
      assertThrows(LotRuntime.Transient.class,()->reservations.read(peers.scope,true));
      var live=restart();
      var replay=new PeriodicIngress(peers,live.installation);
      replay.preflight();
      replay.compatibility();
      assertEquals("VERIFYING",phase(peers.proof));
      live.loop.tick();
      assertEquals("CURRENT",phase(peers.proof));
      assertEquals(priorProof,runs.read(run).issuer(peers.grant));
      assertEquals(1,live.installation.journal.control(peers.scope,s->s.path("previousAttestations").size()).intValue());
      advance(live,70);
      assertEquals(4,peers.sent.size());
      assertEquals(1,checkpoints());
    } finally {capacity(limit);}
  }

  private String phase(PeriodicPreflight proof){
    return db.sql("select state from ouf_ingestion.periodic_preflight_state where preflight_hash=:hash")
        .param("hash",proof.hash()).query(String.class).single();
  }

  @Test @Timeout(120)
  void publishedConflictAndMalformedNeighbourHaveNativePositions(@TempDir Path temporary)throws Exception{
    var replica=timedLot(temporary,3600);
    peers.mixedPage=true;
    int limit=runningLimit();
    try {
      capacity(128);
      discover();
      replica.loop.tick();
      var request=replica.slots.pending(schedule).orElseThrow();
      var lot=request.required("lot");
      now=Instant.now();
      pollUntil(replica,()->attempt(request,"periodic-close").has("done"));
      assertEquals(new LotRows.Count(3,1,0,2,0,0),LotRows.count(journal(lot)));
      assertEquals(1,checkpoints());
      assertEquals(1,count("""
          select count(*) from ouf_ingestion.processing_attempt a join ouf_ingestion.ing_run r using(run_id)
          where r.source_id=:s and a.state='SUCCEEDED'
          """));
      assertEquals(2,count("""
          select count(*) from ouf_ingestion.ing_quarantine q join ouf_ingestion.ing_run r using(run_id)
          where r.source_id=:s and not q.blocking and q.evidence_ref like 'api-page:%'
            and q.reason_code in ('MALFORMED_ROW','UDP_SOURCE_ORDER_UNDECIDABLE')
          """));
      assertEquals(1,count("""
          select count(*) from ouf_ingestion.processing_attempt a join ouf_ingestion.ing_run r using(run_id)
          where r.source_id=:s and a.state='QUARANTINED' and a.reason_code='UDP_SOURCE_ORDER_UNDECIDABLE'
          """));
      assertEquals(1,count("""
          select count(*) from ouf_ingestion.api_event e join ouf_ingestion.api_cursor c using(scope_id)
          where c.source_id=:s and e.outcome='SUPERSEDED' and e.udp_failure_code is null
          """));
      var issue=obj().put("key","periodic:"+str(lot,"ingestionRunId")).put("state","OPEN")
          .put("version",1).put("opened",now.getEpochSecond());
      issue.set("lotId",lot.required("lotId"));
      replica.cursors.periodicIssue(peers.scope,issue);
      replica.cursors.periodicIssue(peers.scope,issue);
      String events="select count(*) from ouf_ingestion.runtime_issue where source_id=:s and issue_code='ING_PERIODIC_RETRY_EXHAUSTED'";
      assertEquals(1,count(events+" and status='OPEN'"));
      replica.cursors.periodicIssue(peers.scope,issue.deepCopy().put("state","RESOLVED").put("version",2)
          .put("ended",now.getEpochSecond()+1));
      replica.cursors.periodicIssue(peers.scope,issue);
      assertEquals(1,count(events));
      assertEquals(1,count(events+" and status='RESOLVED'"));
    } finally {capacity(limit);}
  }

  @Test @Timeout(600)
  @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="lot.volume",matches="true")
  void hundredThousandRowsThroughPostgres(@TempDir Path temporary)throws Exception{
    dir=temporary;
    peers=new PeriodicPeers(dir,null,3600,3600,true);
    var replica=restart();
    var ingress=new PeriodicIngress(peers,replica.installation);
    ingress.preflight();
    peers.attest(ingress.compatibility());
    peers.publishDecisions(ingress);
    int limit=runningLimit();
    try{
      capacity(128);
      discover();
      replica.loop.tick();
      var request=replica.slots.pending(schedule).orElseThrow();
      for(int pass=0;pass<400 && commits==0;pass++){
        now=Instant.now();
        replica.worker.poll();
      }
      assertEquals(1,checkpoints());
      assertEquals(100000,count("""
          select count(*) from ouf_ingestion.ing_quarantine q join ouf_ingestion.ing_run r using(run_id)
          where r.source_id=:s and not q.blocking
          """));
      assertEquals(100000,replica.installation.journal.evidence(request.required("lot")).at("/outcome/heldRows/rows").asInt());
      System.out.printf("100k PostgreSQL checkpoint SQL=%d ms=%d%n",replica.sqlCalls,replica.checkpointMillis);
      assertTrue(replica.sqlCalls>0 && replica.sqlCalls<5000);
      assertTrue(replica.checkpointMillis<90000);
    }finally{capacity(limit);}
  }

  private Replica longLot(Path temporary) throws Exception {return timedLot(temporary,45);}
  private Replica timedLot(Path temporary,int seconds) throws Exception {
    dir=temporary;
    peers=new PeriodicPeers(dir,null,seconds,seconds);
    var replica=restart();
    var ingress=new PeriodicIngress(peers,replica.installation);
    ingress.preflight();
    peers.attest(ingress.compatibility());
    peers.publishDecisions(ingress);
    return replica;
  }
  /** Brings the first lot to this point within its day, and returns its request. */
  private JsonNode reach(Replica replica,String point){
    discover();
    replica.loop.tick();
    var request=replica.slots.pending(schedule).orElseThrow();
    var lot=request.required("lot");
    now=Instant.now();
    switch(point){
      case "not started" -> {
        peers.cut=GRANT;
        crashAfterGrant(replica,dir.resolve(h(lot).substring(7)+".grant"));
      }
      case "started" -> pollUntil(replica,()->journal(lot).at("/jobs/item-0").has("receipt"));
      default -> {
        peers.cut="committed".equals(point)?COMMIT:RECEIPT;
        assertThrows(PeriodicPeers.Crash.class,()->pollUntil(replica,()->attempt(request,"periodic-close").has("done")));
        assertEquals("finished".equals(point),journal(lot).has("finished"));
      }
    }
    return request;
  }
  private void awaitExpiry() throws InterruptedException {
    long left=Duration.between(Instant.now(),peers.proof.expiresAt()).toMillis();
    assertTrue(left>0,"the first part must end within the grant");
    Thread.sleep(left+5);
    // Past every claim left by a crash.
    now=Instant.now().plusSeconds(120);
  }
  /** Nothing goes out and nothing is closed before the new decisions. */
  private void waiting(JsonNode request,int sent,int promotions){
    var lot=request.required("lot");
    assertEquals(sent,peers.sent.size());
    assertEquals(promotions,peers.promotions.size());
    assertFalse(journal(lot).has("revoked") || journal(lot).has("reconciliationRequired"));
    for(String stage:List.of("periodic-start","periodic-close"))assertFalse(attempt(request,stage).has("stop"));
    for(var job:journal(lot).path("jobs"))assertFalse(job.has("stop"),job.toString());
  }
  private int runningLimit(){
    return db.sql("select global_running_limit from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL'")
        .query(Integer.class).single();
  }
  /** Each pass finds due whatever was waiting. */
  /** Nobody asks again for a closed lot. Its stop is repeated to Onboarding, as for a file, ever more rarely. */
  private void assertOnlyAnnounced(int asked,int announced){
    assertEquals(asked,peers.questions());
    int repeated=peers.announced.get()-announced;
    assertTrue(repeated>=1 && repeated<=12,"announced "+repeated);
  }

  private void advance(Replica replica,int passes){
    for(int i=0;i<passes;i++){
      replica.worker.poll();
      now=now.plusSeconds(60);
    }
  }

  private void reportSlot(JsonNode request){
    var lot=request.required("lot");
    var state=new LotJournal(dir,2000000).evidence(lot);
    int n=lot.required("sequenceNo").asInt();
    var report=obj().put("sequenceNo",n).put("requestHash",h(request)).put("lotHash",h(lot))
        .put("grantHash",str(state,"grantHash")).put("commandHash",str(request,"commandHash"))
        .put("outcomeHash",str(state.required("outcome"),"outcomeHash"))
        .put("checkpointProof",LotRuntime.checkpointProof(state));
    if(n==1)report.put("receiptHash",h(peers.receipt));
    var positions=report.putArray("positions");
    for(int i=0;i<2;i++){
      var position=positions.addObject().put("page",2*(n-1)+i+1).put("index",0)
          .put("pageHash",h(peers.pages.get(n+"/"+i))).put("rawHash",str(state.required("rows").required(i),"rawHash"));
      var handoffs=position.putArray("handoffs");
      for(var index:state.required("rows").required(i).required("items")){
        var job=state.at("/jobs/item-"+index.asInt());
        handoffs.addObject().put("hash",h(state.required("handoffs").required(index.asInt())))
            .put("ackHash",h(job.required("receipt"))).put("definitiveHash",h(job.required("definitive")));
      }
    }
    System.out.println("PERIODIC_SLOT_EVIDENCE="+report);
  }

  // Only synthetic public envelopes cross the Maven/Node boundary. No grant, identity or token files.
  private void returnProbes(Path temporary) throws Exception {
    var observed=new PeriodicPeers(Files.createDirectory(temporary.resolve("observed")));
    var configured=new PeriodicPeers(Files.createDirectory(temporary.resolve("configured")));
    var control=new PeriodicPeers(Files.createDirectory(temporary.resolve("control")));
    var gateway=observed.gateway();
    new Replica(observed,false,"test.fetch").loop.tick();
    assertEquals(1,observed.discoveries);
    assertTrue(reservations.reserved(observed.tenant,observed.source,observed.proof.checksum()));
    var checksums=reservations.predecessorChecksums(configured.proof.checksum());
    gateway.mappingPublication(configured.envelope);
    gateway.mappingPublication(control.envelope);
    assertEquals(3,checksums.size());
    assertTrue(checksums.containsAll(List.of(peers.proof.checksum(),observed.proof.checksum(),configured.proof.checksum())));
    var probe=obj().put("checksums",String.join(",",checksums));
    probe.putArray("items").add(peers.envelope).add(observed.envelope).add(configured.envelope)
        .add(control.envelope.put("sourceStatus","DISABLED"));
    System.out.println("PERIODIC_RETURN="+Base64.getEncoder().encodeToString(canonical(probe)));
  }

  private void capacity(int limit){
    db.sql("update ouf_ingestion.runtime_pressure_policy set global_running_limit=:n where policy_key='GLOBAL'")
        .param("n",limit).update();
  }

  private void discover(){
    // Let discovery publish the calendar first. Age it once before any worker can debit a claim.
    var discovery=restart();
    discovery.loop.configureSlots(null);
    discovery.loop.tick();
    schedule=db.sql("select schedule_id from ouf_ingestion.ing_schedule where source_id=:s and periodic_owned")
        .param("s",peers.source).query(UUID.class).single();
    tx.executeWithoutResult(status->{
      assertEquals(1,db.sql("""
          update ouf_ingestion.api_time_zero set periodic_t0=periodic_t0-interval '80 seconds'
          where source_id=:s and run_id is null
          """).param("s",peers.source).update());
      assertEquals(1,db.sql("""
          update ouf_ingestion.ing_schedule set next_run_at=next_run_at-interval '80 seconds'
          where schedule_id=:id and periodic_attempts=0 and lease_owner is null
          """).param("id",schedule).update());
    });
  }

  private void claimRace(Replica stale) throws Exception {
    discover();
    var crashed=restart();
    crashed.afterClaim=()->{throw new PeriodicPeers.Crash();};
    assertThrows(PeriodicPeers.Crash.class,crashed.loop::tick);
    assertEquals(schedule,crashed.attempt.claim().scheduleId());
    assertEquals(1,crashed.attempt.number());
    assertEquals(0,runsCount());
    expireClaim(crashed);
    var held=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    stale.afterClaim=()->{
      held.countDown();
      try {assertTrue(release.await(30,TimeUnit.SECONDS));}
      catch(InterruptedException e){Thread.currentThread().interrupt();throw new AssertionError(e);}
    };
    try(var pool=Executors.newSingleThreadExecutor()){
      var late=pool.submit(stale.loop::tick);
      try {
        assertTrue(held.await(20,TimeUnit.SECONDS));
        assertEquals(2,stale.attempt.number());
        assertEquals(crashed.attempt.claim().dueAt(),stale.attempt.claim().dueAt());
        var replacement=restart();
        replacement.loop.tick();
        assertNull(replacement.attempt);
        assertEquals(0,runsCount());
        expireClaim(stale);
        replacement.loop.tick();
        assertEquals(3,replacement.attempt.number());
        assertEquals(stale.attempt.claim().dueAt(),replacement.attempt.claim().dueAt());
        assertNotEquals(stale.attempt.claim().worker(),replacement.attempt.claim().worker());
        assertTrue(replacement.attempt.claim().generation()>stale.attempt.claim().generation());
        assertEquals(1,runsCount());
      } finally {release.countDown();}
      late.get(15,TimeUnit.SECONDS);
      assertThrows(IllegalStateException.class,()->stale.slots.renew(stale.attempt,peers.proof));
      assertEquals(1,runsCount());
      assertTrue(stale.installation.authority.commands().isEmpty());
    }
  }

  private void expireClaim(Replica replica){
    tx.executeWithoutResult(status->{
      PeriodicScheduleRepository.enableWorker(db);
      assertEquals(1,db.sql("""
          update ouf_ingestion.ing_schedule set lease_until=clock_timestamp()-interval '1 second'
          where schedule_id=:id and lease_owner=:w and lock_version=:v
          """).param("id",schedule).param("w",replica.attempt.claim().worker())
          .param("v",replica.attempt.claim().generation()).update());
    });
  }

  // The SQL scheduler and grant validators use wall time. Wait only for the actual remaining cadence,
  // outside all locks. Journal deadlines below use the controlled clock and require no sleeping.
  private void awaitDue() throws InterruptedException {
    long ms=db.sql("""
        select greatest(0,ceil(extract(epoch from next_run_at-clock_timestamp())*1000))::bigint
        from ouf_ingestion.ing_schedule where schedule_id=:id
        """).param("id",schedule).query(Long.class).single();
    assertTrue(ms<=60000);
    if(ms>0)Thread.sleep(ms+5);
  }

  private ObjectNode journal(JsonNode lot){
    return new LotJournal(dir,2000000).read(LotJournal.partition(lot));
  }
  private ObjectNode attempt(JsonNode request,String stage){
    return new LotJournal(dir,2000000).control(arr().add(stage).add(h(request)),ObjectNode::deepCopy);
  }
  private void resume(JsonNode job){
    assertTrue(job.has("token") && !job.has("stop"));
    now=Instant.ofEpochSecond(job.required("due").longValue());
  }
  private void expire(VerticalCursorRepository.Lease lease){
    assertEquals(1,db.sql("""
        update ouf_ingestion.ing_partition set lease_until=clock_timestamp()-interval '1 second'
        where run_id=:run and lease_generation=:g and lease_owner=:w
        """).param("run",lease.claim().runId()).param("g",lease.claim().generation())
        .param("w",lease.claim().worker()).update());
    assertEquals(1,db.sql("""
        update ouf_ingestion.api_cursor set lease_until=clock_timestamp()-interval '1 second'
        where scope_id=:s and generation=:g and writer_run=:run
        """).param("s",lease.scope()).param("g",lease.generation()).param("run",lease.claim().runId()).update());
  }

  private void pollUntil(Replica replica,BooleanSupplier done){
    for(int i=0;i<36 && !done.getAsBoolean();i++)replica.worker.poll();
    assertTrue(done.getAsBoolean());
  }

  private void consume(JsonNode request,int n) throws Exception {
    var lot=request.required("lot");
    var run=id(lot,"ingestionRunId");
    String stem=h(lot).substring(7);
    var archive=dir.resolve(stem+".grant");
    var activation=dir.resolve(stem+".activation");
    var current=dir.resolve(h(peers.scope).substring(7)+".json");
    if(n==1){
      for(var fault:List.of(REQUEST,GRANT)){
        var owner=restart();
        peers.cut=fault;
        if(fault==REQUEST)raceRequest(owner,request);
        else crashAfterGrant(owner,archive);
        assertEquals("PREFLIGHT",runs.read(run).state());
        assertTrue(owner.installation.authority.commands().isEmpty());
        assertTrue(Files.notExists(activation) && Files.notExists(current));
        assertEquals(1,peers.grants.size());
        assertEquals(fault==REQUEST?1:2,peers.calls.get(h(request)).intValue());
        if(fault==REQUEST)assertTrue(Files.notExists(archive));
        else{
          assertArrayEquals(canonical(peers.grant),Files.readAllBytes(archive));
          var pinned=restart().installation.authority.pinned(request).orElseThrow();
          assertEquals(peers.grant,pinned.required("grant"));
          assertEquals(str(request,"commandHash"),h(pinned.required("command")));
        }
        var paused=attempt(request,"periodic-start");
        restart().worker.poll();
        assertEquals(paused,attempt(request,"periodic-start"));
        assertTrue(Files.notExists(activation) && Files.notExists(current));
        assertEquals("PREFLIGHT",runs.read(run).state());
        assertTrue(journal(lot).isEmpty());
        resume(paused);
      }
    }
    var owner=restart();
    owner.worker.poll();
    assertEquals("RUNNING",runs.read(run).state());
    assertEquals(n==1?3:1,attempt(request,"periodic-start").path("attempts").asInt());
    assertEquals(n==1?2:1,peers.calls.get(h(request)).intValue());
    assertArrayEquals(canonical(peers.grant),Files.readAllBytes(archive));
    assertArrayEquals(canonical(peers.grant),Files.readAllBytes(current));
    assertEquals(str(request,"commandHash"),digest(Files.readAllBytes(activation)));
    assertTrue(owner.cursors.liveLot(owner.lease));
    if(n==1){
      var stale=owner.lease;
      var bundle=owner.installation.verify(lot).execution;
      var competitor=restart();
      assertThrows(LotRuntime.Transient.class,()->competitor.cursors.claimLot(lot,peers.grant,bundle,"other",null));
      assertNull(competitor.lease);
      // Re-read writer_run, owner, both generations and both deadlines from PostgreSQL.
      assertTrue(competitor.cursors.liveLot(stale));
      pollUntil(owner,()->journal(lot).at("/jobs/item-0").has("receipt"));
      assertFalse(journal(lot).at("/jobs/item-1").has("receipt"));
      assertEquals(1,peers.sent.size());
      assertEquals(0,checkpoints());
      // The first ACK survived. The second effect survives only at the remote owner.
      expire(stale);
      peers.cut=HANDOFF;
      assertThrows(PeriodicPeers.Crash.class,competitor.worker::poll);
      var replacement=competitor.lease;
      assertTrue(replacement.generation()>stale.generation());
      assertTrue(replacement.claim().generation()>stale.claim().generation());
      assertNotEquals(stale.claim().worker(),replacement.claim().worker());
      assertThrows(IllegalStateException.class,()->competitor.cursors.checkLot(lot,peers.grant,bundle,stale));
      assertEquals(2,peers.sent.size());
      var pending=journal(lot);
      assertFalse(pending.at("/jobs/item-1").has("receipt"));
      restart().worker.poll();
      assertEquals(pending,journal(lot));
      expire(replacement);
      resume(pending.at("/jobs/item-1"));
      owner=restart();
    }
    if(n==3){
      var interrupted=owner;
      peers.cut=HANDOFF;
      assertThrows(PeriodicPeers.Crash.class,()->pollUntil(interrupted,()->journal(lot).has("finished")));
      var pending=journal(lot);
      for(int i=0;i<4;i++)assertFalse(pending.at("/jobs/item-"+i).has("receipt"));
      assertEquals(2,checkpoints());
      assertEquals(2,peers.promotions.size());
      expire(owner.lease);
      resume(pending.at("/jobs/item-0"));
      owner=restart();
    }
    if(n==2){
      peers.cut=PROMOTION;
      var interrupted=owner;
      assertThrows(PeriodicPeers.Crash.class,()->pollUntil(interrupted,()->journal(lot).has("finished")));
      assertEquals(2,peers.promotions.size());
      assertEquals(1,checkpoints());
      expire(owner.lease);
      resume(journal(lot).at("/jobs/feed"));
      owner=restart();
    }
    if(n==1){
      peers.cut=COMMIT;
      var interrupted=owner;
      assertThrows(PeriodicPeers.Crash.class,()->pollUntil(interrupted,()->journal(lot).has("finished")));
      assertTrue(runs.read(run).complete());
      assertEquals(1,checkpoints());
      assertFalse(journal(lot).has("finished"));
      assertNull(peers.receipt);
      resume(journal(lot).at("/jobs/checkpoint"));
      owner=new Replica(false,"test.fetch");
      owner.worker.poll();
      assertTrue(journal(lot).path("finished").asBoolean());
      peers.cut=RECEIPT;
      assertThrows(PeriodicPeers.Crash.class,owner.worker::poll);
      assertEquals(1,peers.receiptCalls);
      assertEquals(1,count("""
          select count(*) from ouf_ingestion.periodic_slot where source_id=:s and receipt_ack_at is null
            and reconciled_at is null and outcome_hash is not null
          """));
      assertTrue(restart().slots.claim("unacknowledged").isEmpty());
      resume(attempt(request,"periodic-close"));
      owner=new Replica(false,"test.fetch");
    }else pollUntil(owner,()->journal(lot).path("finished").asBoolean());
    owner.worker.poll();
    assertEquals(h(request),attempt(request,"periodic-close").required("done").asText());
    assertEquals(n,commits);
    assertEquals(n,checkpoints());
  }

  private void crashAfterGrant(Replica owner,Path archive){
    // Thread-local fault only. Let the real atomic move and directory sync finish first.
    try(var hook=org.mockito.Mockito.mockStatic(LotJournal.class,invocation->{
      var result=invocation.callRealMethod();
      if("publish".equals(invocation.getMethod().getName()) && archive.equals(invocation.getArgument(0)))
        peers.interrupt(GRANT);
      return result;
    })){
      assertThrows(PeriodicPeers.Crash.class,owner.worker::poll);
    }
    assertNull(peers.cut);
  }

  private void raceRequest(Replica owner,JsonNode request) throws Exception {
    var other=restart();
    try(var pool=Executors.newSingleThreadExecutor()){
      var interrupted=pool.submit(()->{assertThrows(PeriodicPeers.Crash.class,owner.worker::poll);});
      try{
        assertTrue(peers.requested.await(15,TimeUnit.SECONDS));
        var claim=attempt(request,"periodic-start");
        other.worker.poll();
        assertEquals(claim,attempt(request,"periodic-start"));
        assertEquals(1,peers.calls.get(h(request)).intValue());
        assertTrue(other.installation.authority.commands().isEmpty());
      }finally{peers.requestRelease.countDown();}
      interrupted.get(15,TimeUnit.SECONDS);
    }
  }

  private void veto() throws Exception {
    var a=restart();
    var b=restart();
    var lot=peers.grant.required("lot");
    var expiry=Instant.parse(str(peers.grant,"expiresAt"));
    var expired=new MappingAuthority(dir,a.installation.journal,Clock.fixed(expiry,ZoneOffset.UTC),
        peers.tenant,"reader-i","reader-u",MappingDecisions.gateway(peers.gateway(),a.installation.credentials,
            "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision"));
    assertThrows(LotRuntime.Transient.class,()->expired.run(lot,LotRuntime.READ));
    assertEquals(peers.grant,a.installation.authority.run(lot,LotRuntime.READ));
    try(var pool=Executors.newSingleThreadExecutor()){
      var late=pool.submit(()->{
        peers.delayNextAuthorization.set(true);
        assertThrows(IllegalArgumentException.class,()->a.installation.authority.run(lot,LotRuntime.READ));
      });
      try {
        assertTrue(peers.positive.await(10,TimeUnit.SECONDS));
        peers.deny=true;
        assertThrows(IllegalArgumentException.class,()->b.installation.authority.run(lot,LotRuntime.READ));
        peers.deny=false;
      } finally {peers.release.countDown();}
      late.get(10,TimeUnit.SECONDS);
    }
    assertTrue(a.installation.journal.control(peers.scope,s->s.has("denial") && s.path("revoked").asBoolean()).booleanValue());
    for(var replica:List.of(a,b,restart())){
      replica.loop.tick();
      replica.worker.poll();
      assertThrows(IllegalArgumentException.class,()->replica.installation.authority.run(lot,LotRuntime.READ));
    }
    assertEquals(1,count("""
        select count(*) from ouf_ingestion.ing_schedule where source_id=:s and periodic_owned
        and not publication_enabled and lease_owner is null and next_run_at<=clock_timestamp()
        """));
  }

  private void audit(int n) throws Exception {
    assertEquals(n,runsCount());
    assertEquals(n,checkpoints());
    assertEquals(n,peers.grants.size());
    assertEquals(n,peers.promotions.size());
    assertEquals(2*n,peers.outcomes.size());
    assertEquals(2*n,peers.pages.size());
    assertEquals(4*n,peers.sent.size());
    assertEquals(4*n,peers.raw.size());
    var store=new LotJournal(dir,2000000);
    assertEquals(n,store.control(peers.scope,s->s.required("lotGrants").size()).intValue());
    assertEquals(n,count("select count(*) from ouf_ingestion.periodic_slot where source_id=:s"));
    assertEquals(n,count("select count(*) from ouf_ingestion.ing_partition join ouf_ingestion.ing_run using(run_id) where source_id=:s"));
    assertEquals(n,count("select count(*) from ouf_ingestion.api_snapshot join ouf_ingestion.api_cursor using(scope_id) where source_id=:s"));
    assertEquals(2*n,count("select count(*) from ouf_ingestion.api_page join ouf_ingestion.api_cursor using(scope_id) where source_id=:s"));
    assertEquals(2*n,count("select count(*) from ouf_ingestion.api_occurrence join ouf_ingestion.api_cursor using(scope_id) where source_id=:s"));
    assertEquals(2*n,count("select count(*) from ouf_ingestion.api_delivery join ouf_ingestion.ing_run using(run_id) where source_id=:s"));
    assertEquals(n,count("""
        select count(*) from ouf_ingestion.periodic_slot l join ouf_ingestion.ing_run r using(run_id)
        join ouf_ingestion.ing_partition p using(run_id) join ouf_ingestion.api_snapshot x
          on x.scope_id=l.scope_id and x.generation=l.snapshot_generation
        where l.source_id=:s and r.state='SUCCEEDED' and p.state='SUCCEEDED' and p.lease_owner is null
          and x.state='COMPLETE' and x.base_page=(l.sequence_no-1)*2 and x.applied_page=l.sequence_no*2
          and l.reconciled_at is not null and (l.receipt_ack_at is not null)=(l.sequence_no=1)
        """));
    assertEquals(2*n,count("select confirmed_page from ouf_ingestion.api_cursor where source_id=:s and writer_run is null"));
    assertEquals(2*n,count("select count(*) from ouf_ingestion.api_event join ouf_ingestion.api_cursor using(scope_id) where source_id=:s"));
    String initial=db.sql("select checkpoint_ref from ouf_ingestion.api_time_zero where source_id=:s and completed_at is not null")
        .param("s",peers.source).query(String.class).single();
    assertEquals("api-position:"+str(requests.getFirst(),"scopeId")+"/2",initial);
    assertEquals(PeriodicAssent.receipt(requests.getFirst(),initial),peers.receipt);
    for(var request:requests){
      var lot=request.required("lot");
      var run=id(lot,"ingestionRunId");
      int sequence=lot.required("sequenceNo").asInt();
      var state=store.evidence(lot);
      var proof=LotRuntime.checkpointProof(state);
      var grant=peers.grants.get(h(request));
      JsonNode pin=store.control(peers.scope,s->s.required("lotGrants").required(h(lot)).deepCopy());
      assertEquals(h(request),str(pin,"request"));
      assertEquals(h(grant),str(pin,"grant"));
      String stem=h(lot).substring(7);
      assertEquals(h(grant),str(state,"grantHash"));
      assertArrayEquals(canonical(grant),Files.readAllBytes(dir.resolve(stem+".grant")));
      assertEquals(str(request,"commandHash"),digest(Files.readAllBytes(dir.resolve(stem+".activation"))));
      assertEquals(proof,str(state.at("/jobs/checkpoint"),"receipt"));
      var receipt=PeriodicGeneration.journal(state).receipt(state,proof);
      assertEquals(peers.promotions.get(h(lot)),receipt.required("head"));
      assertEquals(sequence==2?2:1,peers.calls.get(h(lot)).intValue());
      assertTrue(runs.reconciled(request,proof,str(state.required("outcome"),"outcomeHash")));
      assertArrayEquals(canonical(request),db.sql("""
          select l.request_body from ouf_ingestion.periodic_slot l join ouf_ingestion.checkpoint_history c using(run_id)
          where l.run_id=:r and l.request_hash=:hash and l.command_hash=:cmd and c.sequence_no=l.sequence_no
            and c.checkpoint_json=cast(:receipt as jsonb)
          """).param("r",run).param("hash",h(request)).param("cmd",str(request,"commandHash"))
          .param("receipt",receipt.toString()).query(byte[].class).single());
      assertEquals(2,state.required("pages").size());
      assertEquals(2,state.required("rows").size());
      assertEquals(4,state.required("handoffs").size());
      var positions=db.sql("""
          select p.page_no,p.page_body,o.item_sha256,e.first_envelope::text,l.evidence_json::text,d.receipt_ref
          from ouf_ingestion.api_page p join ouf_ingestion.api_occurrence o using(scope_id,page_no)
          join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff and e.item_sha256=o.item_sha256
          join ouf_ingestion.api_delivery d on d.handoff_id=e.handoff_id and d.owner_run=p.run_id
          join ouf_ingestion.ing_lineage l on l.lineage_id=e.lineage_id and l.run_id=p.run_id
          where p.run_id=:r and p.next_index=1 and p.item_count=1 and o.item_index=0 and not o.rejected
            and p.confirmed_at is not null and d.sequence_no=p.page_no*1024 and e.outcome='APPLIED'
          order by p.page_no
          """).param("r",run).query((rs,i)->{
            long absolute=(sequence-1)*2L+i+1;
            assertEquals(absolute,rs.getLong(1));
            var page=peers.pages.get(sequence+"/"+i);
            assertEquals(h(page),h(parse(rs.getBytes(2))));
            var row=state.required("rows").required(i);
            assertEquals(i,row.required("page").intValue());
            assertEquals(0,row.required("offset").intValue());
            var item=page.at("/items/0");
            assertEquals(h(item),str(row,"rawHash"));
            assertEquals(VerticalSourceAdapter.itemDigest(item),rs.getString(3));
            var lineage=parse(rs.getBytes(5));
            assertEquals(proof,str(lineage,"proof"));
            assertEquals(2,lineage.required("contributions").size());
            int roots=0;
            for(int j=0;j<2;j++){
              int index=i*2+j;
              var msg=state.required("handoffs").required(index);
              var job=state.at("/jobs/item-"+index);
              String key=str(job,"key");
              assertEquals(h(msg),h(peers.sent.get(key)));
              boolean lostAck=sequence==1 && index==1 || sequence==3 && index==0;
              assertEquals(lostAck?2:1,peers.calls.get(key).intValue());
              assertEquals("ack:"+key,str(job,"receipt"));
              assertEquals("api-page:"+str(request,"scopeId")+"/"+absolute+"/0",str(job,"occurrenceRef"));
              var payload=msg.required("payload");
              var occurrence=payload.required("lotOccurrence");
              var unit=state.required("pages").required(i).required("position").required("unitProfileRef");
              String raw="raw:"+LotHandoff.key(lot,unit,occurrence).substring(7);
              assertEquals(str(row,"rawHash"),peers.raw.get(raw));
              var part=lineage.required("contributions").required(j);
              assertEquals(msg.required("item"),part.required("item"));
              for(String k:List.of("rawReceipt","definitive","receipt"))assertEquals(job.required(k),part.required(k));
              if("record".equals(str(occurrence,"node"))){
                roots++;
                assertEquals(h(payload),h(parse(rs.getBytes(4))));
                assertEquals(str(job,"receipt"),rs.getString(6));
              }
            }
            assertEquals(1,roots);
            return absolute;
          }).list();
      assertEquals(2,positions.size());
    }
  }
}
