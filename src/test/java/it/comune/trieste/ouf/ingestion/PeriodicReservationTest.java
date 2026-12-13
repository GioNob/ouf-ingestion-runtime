package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.support.TransactionTemplate;

class PeriodicReservationTest {
  private static final Duration LEASE = Duration.ofMinutes(2);

  private static JsonNode vector() throws Exception {
    try (var in = PeriodicReservationTest.class.getResourceAsStream("/periodic-preflight-c8.json")) {
      return parse(Objects.requireNonNull(in).readAllBytes());
    }
  }

  @Test void c8ProofAndClosedUtf8Contract() throws Exception {
    var vector = vector();
    var body = vector.required("P");
    var proof = PeriodicPreflight.parseWire(canonical(body));
    assertEquals(str(vector, "preflightHash"), proof.hash());
    assertEquals(h(proof.scope()).substring(7) + ".preflight", PeriodicPreflight.name(proof.scope()));
    assertEquals(h(JSON.getNodeFactory().textNode("native")), proof.checksum());
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.of(((ObjectNode)body.deepCopy()).put("reserved", 1)));
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.of(((ObjectNode)body.deepCopy()).put("unknown", true)));
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.of(((ObjectNode)body.deepCopy()).put("withdrawalSequence", 1.0)));
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.of(((ObjectNode)body.deepCopy()).put("attestationExpiresAt", "2026-01-15T09:00:00Z")));
    var duplicate = body.toString().replaceFirst("\\{", "{\"generation\":\"other\",");
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.parseWire(duplicate.getBytes(StandardCharsets.UTF_8)));
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.parseWire(("\ufeff" + body).getBytes(StandardCharsets.UTF_8)));
    assertThrows(IllegalArgumentException.class, () -> PeriodicPreflight.parseWire(body.toString().getBytes(StandardCharsets.UTF_16LE)));
  }

  @Test void installedProfileAndWithdrawalEvidenceAreIndependentOfP(@TempDir Path directory) throws Exception {
    var p = PeriodicPreflight.of(vector().required("P"));
    String tenant = str(p.scope(), "tenant");
    var profile = new PeriodicProfile(tenant, "{\"fonte-a\":{\"bindingRef\":\"gateway://sources/synthetic\","
        + "\"collection\":\"synthetic\",\"typeCode\":\"Sportello\"}}");
    assertFalse(PeriodicProfile.empty().assigned(p.scope()));
    assertTrue(profile.assigned(p.scope()));
    assertFalse(profile.assigned(((ObjectNode)p.scope().deepCopy()).put("typeCode", "Other")));
    var clock = Clock.fixed(Instant.parse("2026-01-15T09:00:00Z"), ZoneOffset.UTC);
    var journal = new LotJournal(directory,2000000);
    var authority = new MappingAuthority(directory,journal,clock,tenant,"reader-i","reader-u",
        (owner,key) -> { throw new AssertionError("P does not read decisions or ITEMS"); });
    authority.preventive(p);
    assertThrows(SecurityException.class, () -> MappingAuthority.service(p.scope(),p.body(),tenant,"other",
        Set.of(MappingAuthority.PREFLIGHT),str(p.body(),"gatewayCertificateSha256"),MappingAuthority.PREFLIGHT));
    var withdrawal = obj().put("eventId",UUID.randomUUID().toString()).put("sequence",1)
        .put("tenant",tenant).put("sourceId",str(p.scope(),"sourceId"))
        .put("bundleRef",str(p.scope(),"bundleRef")).put("version",UUID.randomUUID().toString())
        .put("effectiveAt",clock.instant().toString());
    authority.withdrawals.receive(withdrawal,str(withdrawal,"eventId"));
    assertThrows(IllegalArgumentException.class, () -> authority.preventive(p));
  }

  @Test void preflightEndpointStaysClosedAndAcknowledgesOnlyAfterReceive() throws Exception {
    var installation = mock(MappingInstallation.class);
    var identity = mock(MappingServiceIdentity.class);
    var api = new MappingApi(installation,identity);
    var p = PeriodicPreflight.of(vector().required("P"));
    var request = new MockHttpServletRequest();
    request.setContent(canonical(p.body()));
    assertEquals(404,api.preflight(request).getStatusCode().value());
    verifyNoInteractions(identity);
    when(installation.periodicEnabled()).thenReturn(true);
    var query = new MockHttpServletRequest();
    query.setQueryString("tenant=synthetic");
    assertEquals(400,api.preflight(query).getStatusCode().value());
    var oversized = new MockHttpServletRequest();
    oversized.setContent(new byte[PeriodicPreflight.MAX_BYTES+1]);
    assertEquals(413,api.preflight(oversized).getStatusCode().value());
    assertEquals(409,api.preflight(request).getStatusCode().value());
    when(installation.receive(any(PeriodicPreflight.class))).thenReturn(true);
    var accepted=new MockHttpServletRequest();
    accepted.setContent(canonical(p.body()));
    var reply=api.preflight(accepted);
    assertEquals(200,reply.getStatusCode().value());
    assertEquals(obj().put("preflightHash",p.hash()),reply.getBody());
    var order=inOrder(identity,installation);
    order.verify(identity).verifyPreflight(accepted,p);
    order.verify(installation).receive(p);
  }

  private static int status(MappingInstallation installation,String route,JsonNode input) throws Exception {
    var api=new MappingApi(installation,mock(MappingServiceIdentity.class));
    return standaloneSetup(api).build().perform(post("/api/internal/v1/ingestion/"+route)
        .contentType("application/json").header("Idempotency-Key",h(input)).content(canonical(input)))
        .andReturn().getResponse().getStatus();
  }

  @Test void endpointSeparatesOutageMissingProofConflictAndDenial() throws Exception {
    var installation=mock(MappingInstallation.class);
    when(installation.periodicEnabled()).thenReturn(true);
    when(installation.receive(any())).thenThrow(new CannotCreateTransactionException("synthetic"));
    assertEquals(503,status(installation,"lot-preflights",vector().required("P")));
    var f=new PeriodicFixture();
    when(installation.preventive(f.proof.scope())).thenThrow(new LotRuntime.Transient(null),
        new PeriodicReservationRepository.Conflict(),new IllegalArgumentException());
    assertEquals(503,status(installation,"mapping-compatibility",f.candidate));
    assertEquals(409,status(installation,"mapping-compatibility",f.candidate));
    assertEquals(403,status(installation,"mapping-compatibility",f.candidate));
  }

  @Test void publicationRequiresTwoEnabledEnvelopesAndCanonicalId(@TempDir Path directory) {
    var f=new PeriodicFixture();
    var repo=mock(PeriodicReservationRepository.class);
    var p=f.proof;
    when(repo.read(p.scope(),false)).thenReturn(p);
    when(repo.read(p.scope(),true)).thenReturn(p);
    var installation=f.replica(directory,repo);
    f.attest(installation.compatibility(f.candidate,p.body()));
    var a=f.mappingPublication(f.active);
    assertEquals(p.expiresAt(),installation.verifyPeriodicPublication(a,p));
    f.historical.put("sourceStatus","REGISTERED");
    assertThrows(IllegalArgumentException.class,()->installation.verifyPeriodicPublication(a,p));
    f.historical.put("sourceStatus","ENABLED");
    for(String id:List.of(new UUID(0,0).toString(),"1-2-3-4-5")){
      f.active.put("publicationId",id);
      f.historical.put("publicationId",id);
      var invalid=f.mappingPublication(f.active);
      assertThrows(IllegalArgumentException.class,()->installation.verifyPeriodicPublication(invalid,p));
    }
  }

  @Test void sharedInboxFencesLateCommitsForBothOwners(@TempDir Path directory) throws Exception {
    for(boolean decision:List.of(false,true)){
      var f=new PeriodicFixture();
      var repo=mock(PeriodicReservationRepository.class);
      var dir=java.nio.file.Files.createDirectory(directory.resolve(Boolean.toString(decision)));
      var reader=f.replica(dir,repo);
      var receiver=f.replica(dir,repo);
      var p=f.proof;
      when(repo.read(p.scope(),false)).thenReturn(p);
      when(repo.read(p.scope(),true)).thenReturn(p);
      f.attest(reader.compatibility(f.candidate,p.body()));
      reader.verifyPeriodicPublication(f.mappingPublication(f.active),p);
      var commit=mock(Runnable.class);
      reader.commitPeriodic(p,()->{
        assertThrows(LotRuntime.Transient.class,()->f.veto(receiver,decision));
        commit.run();
      });
      var empty=f.replica(java.nio.file.Files.createTempDirectory(directory,"empty"),repo);
      assertThrows(IllegalArgumentException.class,()->empty.commitPeriodic(p,commit));
      f.veto(receiver,decision);
      assertThrows(IllegalArgumentException.class,()->reader.commitPeriodic(p,commit));
      verify(commit,times(1)).run();
    }
  }

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_RESERVATION_FIXTURE",matches="synthetic")
  void twoDatabaseReplicasKeepTheReservationAndScheduleFenced(@TempDir Path directory) throws Exception {
    var ds = new DriverManagerDataSource(env("OUF_ING_DB_URL"),env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD"));
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").target("30").load().migrate();
    var db = JdbcClient.create(ds);
    var manager = new DataSourceTransactionManager(ds);
    var tx = new TransactionTemplate(manager);
    var f=new PeriodicFixture();
    var p=f.proof;
    String source=f.source,tenant=f.tenant;
    var profile=f.profile;
    var a=f.mappingPublication(f.active);
    // Populate the old schema with a legacy candidate before applying the additive migration.
    db.sql("""
        insert into ouf_ingestion.ing_schedule(schedule_id,tenant_id,source_id,interval_seconds,
          next_run_at,publication_id,publication_checksum,publication_sequence,discovery_verified_at)
        values(:i,:t,:s,60,clock_timestamp(),:p,:h,1,clock_timestamp())
        """).param("i",UUID.randomUUID()).param("t",tenant).param("s",source)
        .param("p",a.publicationId()).param("h",p.checksum()).update();
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").load().migrate();

    var r1 = new PeriodicReservationRepository(db);
    var r2 = new PeriodicReservationRepository(JdbcClient.create(ds));
    var firstInstallation=f.replica(directory,r1);
    var secondInstallation=f.replica(directory,r2);
    var firstProvider=new StaticListableBeanFactory(Map.of("first",firstInstallation)).getBeanProvider(MappingInstallation.class);
    var secondProvider=new StaticListableBeanFactory(Map.of("second",secondInstallation)).getBeanProvider(MappingInstallation.class);
    var commits=new PeriodicCommit(manager,firstProvider,r1);
    var schedules = new PeriodicScheduleRepository(db,JSON,commits);
    var discovery = new PeriodicActivation(profile,r1,schedules,firstProvider);
    var off = new RunStateRepository(JdbcClient.create(ds),JSON);
    var on = new RunStateRepository(db,JSON);
    on.configurePeriodic(profile,commits,true,true,true,true,true,true,true);

    assertTrue(tx.execute(status -> discovery.reconcile(a)).booleanValue());
    assertTrue(r2.reserved(tenant,source,p.checksum()));
    assertTrue(tx.execute(status -> off.claimDue("off",LEASE)).isEmpty());
    assertTrue(tx.execute(status -> off.claimPeriodicDue("off",LEASE)).isEmpty());
    assertThrows(LotRuntime.Transient.class,() -> r2.read(p.scope(),false));
    assertEquals(503,status(secondInstallation,"mapping-compatibility",f.candidate));
    assertTrue(tx.execute(status -> firstInstallation.receive(p)).booleanValue());
    assertEquals(p.hash(),r2.read(p.scope(),false).hash());
    assertTrue(tx.execute(status -> r2.receive(p)).booleanValue());
    var expired=tx.execute(status->{
      status.setRollbackOnly();
      db.sql("update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp() where source_id=:s")
          .param("s",source).update();
      try{return status(firstInstallation,"mapping-compatibility",f.candidate);}
      catch(Exception error){throw new AssertionError(error);}
    });
    assertEquals(403,expired.intValue());
    assertThrows(LotRuntime.Transient.class,() -> r2.read(p.scope(),true));
    assertTrue(tx.execute(status -> discovery.reconcile(a)).booleanValue());
    f.attest(secondInstallation.compatibility(f.candidate,p.body()));
    assertEquals(p.hash(),r1.read(p.scope(),true).hash());
    assertEquals(0,count(db,"api_time_zero",source));
    assertEquals(0,count(db,"ing_run",source));

    var pending = r1.beginVerification(p).orElseThrow();
    assertTrue(r2.beginVerification(p).isEmpty());
    tx.executeWithoutResult(status -> schedules.failed(a,p,pending,new LotRuntime.Transient(Duration.ofSeconds(30))));
    assertTrue(r2.beginVerification(p).isEmpty());
    db.sql("update ouf_ingestion.periodic_reservation set verification_retry_at=clock_timestamp() where source_id=:s")
        .param("s",source).update();
    assertTrue(discovery.reconcile(a));
    var t0=db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single();
    assertTrue(tx.execute(status -> off.claimDue("old-worker",LEASE)).isEmpty());
    assertTrue(tx.execute(status -> off.claimPeriodicDue("disabled",LEASE)).isEmpty());
    var replica = new RunStateRepository(JdbcClient.create(ds),JSON);
    replica.configurePeriodic(profile,new PeriodicCommit(manager,secondProvider,r2),true,true,true,true,true,true,true);
    try(var threads=Executors.newFixedThreadPool(2)){
      var first=threads.submit(() -> on.claimPeriodicDue("replica-1",LEASE));
      var second=threads.submit(() -> replica.claimPeriodicDue("replica-2",LEASE));
      var claims=List.of(first.get(15,TimeUnit.SECONDS),second.get(15,TimeUnit.SECONDS)).stream()
          .flatMap(Optional::stream).map(RunStateRepository.PeriodicClaim::schedule).toList();
      assertEquals(1,claims.size());
      assertEquals(t0.toInstant(),claims.getFirst().dueAt().toInstant());
      var before=schedule(db,source);
      assertEquals(120,before.intervalSeconds());
      assertEquals(claims.getFirst().worker(),before.owner());
      assertEquals(claims.getFirst().generation(),before.version());
      assertEquals(a.timeZeroReceipt(),before.receipt());
      assertEquals(t0,before.t0());
      assertNotNull(before.leaseUntil());
      for(int n=0;n<2;n++){
        assertTrue(discovery.reconcile(a));
        var after=schedule(db,source);
        assertEquals(t0,after.nextRunAt());
        assertEquals(before,after);
      }
    }

    assertThrows(IllegalArgumentException.class,() -> tx.execute(status->r2.predecessorChecksums("")));
    var stale=r1.beginVerification(p).orElseThrow();
    var earlier=firstInstallation.verifyPeriodicPublication(a,p);
    tx.executeWithoutResult(status->schedules.suspend(a));
    assertThrows(IllegalArgumentException.class,()->schedules.reconcile(a,p,stale,earlier));
    // Simulate an advanced calendar so a refresh that resets next_run_at to t0 fails.
    tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      db.sql("update ouf_ingestion.ing_schedule set next_run_at=:due where source_id=:s")
          .param("due",t0.plusSeconds(a.intervalSeconds())).param("s",source).update();
    });
    assertTrue(discovery.reconcile(a));
    assertEquals(t0.plusSeconds(a.intervalSeconds()),schedule(db,source).nextRunAt());
    tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      db.sql("update ouf_ingestion.ing_schedule set lease_owner=null,lease_until=null,next_run_at=:due where source_id=:s")
          .param("due",t0)
          .param("s",source).update();
    });
    var pendingRefresh=r1.beginVerification(p).orElseThrow();
    var validity=firstInstallation.verifyPeriodicPublication(a,p);
    f.veto(secondInstallation,true);
    assertThrows(IllegalArgumentException.class,()->schedules.reconcile(a,p,pendingRefresh,validity));
    assertTrue(on.claimPeriodicDue("after-veto",LEASE).isEmpty());
    assertNull(schedule(db,source).owner());
    assertEquals("ING_PERIODIC_AUTHORITY_DENIED",db.sql("""
        select verification_block_code from ouf_ingestion.periodic_reservation where source_id=:s
        """).param("s",source).query(String.class).single());
    assertTrue(r2.beginVerification(p).isEmpty());
    var switchedOff=new PeriodicActivation(profile,r1,schedules,
        new StaticListableBeanFactory().getBeanProvider(MappingInstallation.class));
    assertTrue(tx.execute(status->switchedOff.reconcile(a)).booleanValue());
    assertTrue(replica.claimPeriodicDue("after-suspension",LEASE).isEmpty());
    var beforeDrain=schedule(db,source);
    assertEquals(List.of(p.checksum()),tx.execute(status->r2.predecessorChecksums("")));
    assertEquals(beforeDrain,schedule(db,source));
    assertPredecessorCsvClaim(db,tx,tenant);
    var disabled=new PublishedActivation(a.publicationId(),a.sequence(),source,tenant,false,
        a.once(),a.intervalSeconds(),a.execution(),a.timeZeroReceipt());
    assertTrue(tx.execute(status->discovery.reconcile(disabled)).booleanValue());
    assertEquals("DISABLED",db.sql("select state from ouf_ingestion.ing_schedule where source_id=:s")
        .param("s",source).query(String.class).single());
    assertTrue(replica.claimPeriodicDue("disabled",LEASE).isEmpty());
    assertEquals(t0,db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single());
    assertEquals(0,count(db,"ing_run",source));

    var changed = PeriodicPreflight.of(((ObjectNode)p.body().deepCopy()).put("generation","different"));
    assertFalse(tx.execute(status -> r2.receive(changed)).booleanValue());
    assertThrows(PeriodicReservationRepository.Conflict.class,() -> r1.read(p.scope(),true));
    assertEquals(409,status(firstInstallation,"mapping-compatibility",f.candidate));
    assertTrue(r1.reserved(tenant,source,p.checksum()));
    assertEquals(0,db.sql("update ouf_ingestion.ing_schedule set state='ACTIVE' where source_id=:s").param("s",source).update());
    assertThrows(org.springframework.dao.DataIntegrityViolationException.class,() -> db.sql("""
        insert into ouf_ingestion.ing_run(run_id,tenant_id,source_id,bundle_id,bundle_version,
          bundle_checksum,mode,state,correlation_id)
        values(:r,:t,:s,'bundle-a','1',:h,'FULL_SNAPSHOT','RUNNING','synthetic')
        """).param("r",UUID.randomUUID()).param("t",tenant).param("s",source).param("h",p.checksum()).update());

    // Unassigned CSV and ordinary PULL still go through the original reconciliation and claim.
    for(boolean csv : List.of(true,false)){
      var legacy = PublishedActivation.decode(PublishedActivationTest.envelope("legacy-"+UUID.randomUUID(),csv,1),
          "tenant-a",JSON);
      tx.executeWithoutResult(status -> new ActivationRepository(db,JSON).reconcile(legacy));
      var claim=tx.execute(status -> off.claimDue("legacy",LEASE)).orElseThrow();
      assertEquals(legacy.sourceId(),claim.sourceId());
    }
  }

  private record Schedule(int intervalSeconds,OffsetDateTime nextRunAt,String owner,OffsetDateTime leaseUntil,
                          long version,OffsetDateTime t0,UUID receipt) {}

  private static Schedule schedule(JdbcClient db,String source) {
    return db.sql("""
        select interval_seconds,next_run_at,lease_owner,lease_until,lock_version,periodic_t0,receipt_id
        from ouf_ingestion.ing_schedule join ouf_ingestion.api_time_zero using(tenant_id,source_id,publication_id)
        where source_id=:s
        """).param("s",source).query((rs,n)->new Schedule(rs.getInt(1),rs.getObject(2,OffsetDateTime.class),
            rs.getString(3),rs.getObject(4,OffsetDateTime.class),rs.getLong(5),rs.getObject(6,OffsetDateTime.class),
            rs.getObject(7,UUID.class))).single();
  }

  private static void assertPredecessorCsvClaim(JdbcClient db,TransactionTemplate tx,String tenant) {
    var envelope=PublishedActivationTest.envelope("csv-"+UUID.randomUUID(),true,1);
    envelope.put("tenantId",tenant);
    var csv=PublishedActivation.decode(envelope,tenant,JSON);
    tx.executeWithoutResult(status->new ActivationRepository(db,JSON).reconcile(csv));
    // V30 tenant head with two fresh, due, idle BOOTSTRAP rows. The V31 trigger
    // suppresses the entire UPDATE if the older reserved row wins this selection.
    var claimed=tx.execute(status->{
      RunStateRepository.enableTimeZeroWorker(db);
      return db.sql("""
          with candidate as (
            select schedule_id from ouf_ingestion.ing_schedule s where tenant_id=:t and %s
              and next_run_at<=clock_timestamp() and (lease_until is null or lease_until<transaction_timestamp())
              and discovery_verified_at>transaction_timestamp()-interval '5 minutes'
            order by next_run_at for update skip locked limit 1
          )
          update ouf_ingestion.ing_schedule s set lease_owner='predecessor',
            lease_until=transaction_timestamp()+interval '2 minutes',lock_version=lock_version+1
          from candidate c where s.schedule_id=c.schedule_id returning source_id
          """.formatted(RecoveryPredicates.SCHEDULE_ACTIVE)).param("t",tenant).query(String.class).optional();
    });
    assertEquals(Optional.of(csv.sourceId()),claimed);
  }

  private static long count(JdbcClient db,String table,String source) {
    return db.sql("select count(*) from ouf_ingestion."+table+" where source_id=:s")
        .param("s",source).query(Long.class).single();
  }

  private static String env(String name) { return Objects.requireNonNull(System.getenv(name),name); }
}
