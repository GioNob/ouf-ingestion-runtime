package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.*;
import java.time.temporal.ChronoUnit;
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
import org.springframework.transaction.support.TransactionTemplate;

class PeriodicReservationTest {
  @Test void sparsePageCostsOneQueryPerBlockEvenWithJustOnePlaceLeft()throws Exception{
    var db=mock(JdbcClient.class);
    var query=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(query);
    var rows=new TreeMap<String,String>();
    for(int i=0;i<1000;i++){
      var scope=obj().put("tenant","tenant").put("sourceId","s-"+i).put("bundleRef","b");
      rows.put(PeriodicPreflight.name(scope),scope.toString());
    }
    var last=rows.lastEntry();
    String prefix=rows.lowerKey(last.getKey());
    var rs=mock(java.sql.ResultSet.class,withSettings().stubOnly());
    var current=new String[2];
    when(rs.getString(1)).thenAnswer(i->current[0]);
    when(rs.getString(2)).thenAnswer(i->current[1]);
    var cursor=new String[]{""};
    var counts=new int[2];
    when(query.param(eq("after"),anyString())).thenAnswer(i->{cursor[0]=i.getArgument(1);return query;});
    when(query.param(eq("size"),anyInt())).thenAnswer(i->{counts[0]=i.getArgument(1);return query;});
    doAnswer(i->{
      if(++counts[1]>101)fail("Too many queries");
      org.springframework.jdbc.core.RowMapper<?> mapper=i.getArgument(0);
      var page=new ArrayList<Object>();
      for(var entry:rows.tailMap(cursor[0],false).entrySet()){
        if(entry.getKey().equals(last.getKey())){
          int start=cursor[0].startsWith(prefix) && cursor[0].length()>prefix.length()
              ?Integer.parseInt(cursor[0].substring(prefix.length()))+1:100000;
          for(int k=start;k<199000 && page.size()<counts[0];k++){
            current[0]=prefix+k;
            current[1]=null;
            page.add(mapper.mapRow(rs,page.size()));
          }
        }
        if(page.size()==counts[0])break;
        current[0]=entry.getKey();
        current[1]=entry.getValue();
        page.add(mapper.mapRow(rs,page.size()));
      }
      var result=mock(JdbcClient.MappedQuerySpec.class);
      when(result.list()).thenReturn(page);
      return result;
    }).when(query).query(any(org.springframework.jdbc.core.RowMapper.class));
    var repository=new PeriodicReservationRepository(db);
    var result=repository.waitingCsv("tenant","",1000);
    var reported=(Set<?>)org.springframework.test.util.ReflectionTestUtils.getField(repository,"unreadableNames");
    assertTrue(reported.size()<=64);
    assertEquals(1000,result.size());
    assertEquals(last.getKey(),PeriodicPreflight.name(result.getLast()));
    assertEquals(100,counts[1]);
  }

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

  @Test
  @EnabledIfEnvironmentVariable(named="OUF_PERIODIC_RESERVATION_FIXTURE",matches="synthetic")
  void twoDatabaseReplicasKeepTheReservationAndScheduleFenced() throws Exception {
    var ds = new DriverManagerDataSource(env("OUF_ING_DB_URL"),env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD"));
    Flyway.configure().dataSource(ds).schemas("ouf_ingestion").target("30").load().migrate();
    var db = JdbcClient.create(ds);
    var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    var body = (ObjectNode)vector().required("P").deepCopy();
    String source = "synthetic-" + UUID.randomUUID();
    body.withObject("/scope").put("sourceId",source);
    var expiry=Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS).toString();
    body.put("expiresAt",expiry).put("attestationExpiresAt",expiry);
    body.put("gatewayCertificateSha256","sha256:"+tlsIdentity(TlsIdentityTest.leaf("primo")));
    var p = PeriodicPreflight.of(body);
    String tenant = str(p.scope(),"tenant");
    var profile = new PeriodicProfile(tenant,obj().set(source,obj().put("typeCode","Sportello")
        .put("collection","synthetic").put("bindingRef","gateway://sources/synthetic")).toString());
    var a = publication(p,true);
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
    var schedules = new PeriodicScheduleRepository(db,JSON);
    var discovery = new PeriodicActivation(profile,r1,schedules,
        new StaticListableBeanFactory().getBeanProvider(MappingInstallation.class));
    var off = new RunStateRepository(JdbcClient.create(ds),JSON);
    var on = new RunStateRepository(db,JSON);
    on.configurePeriodic(profile,true,true,true,true,true,true,true);
    on.periodicIdentity(p.certificate());

    assertTrue(tx.execute(status -> discovery.reconcile(a)).booleanValue());
    assertTrue(r2.reserved(tenant,source,p.checksum()));
    assertTrue(tx.execute(status -> off.claimDue("off",LEASE)).isEmpty());
    assertTrue(tx.execute(status -> off.claimPeriodicDue("off",LEASE)).isEmpty());
    assertThrows(LotRuntime.Transient.class,() -> r2.read(p.scope(),false));
    assertTrue(tx.execute(status -> r1.receive(p)).booleanValue());
    assertEquals(p.hash(),r2.read(p.scope(),false).hash());
    var renewed=PeriodicPreflight.of(body.deepCopy().put("gatewayCertificateSha256",
        "sha256:"+tlsIdentity(TlsIdentityTest.leaf("rinnovato"))));
    assertEquals(p.hash(),renewed.hash());
    assertTrue(tx.execute(status -> r2.receive(renewed)).booleanValue());
    assertThrows(LotRuntime.Transient.class,() -> r2.read(p.scope(),true));
    r2.checked(p); // The mapping peer is simulated at the CHECK boundary.
    assertEquals(0,count(db,"api_time_zero",source));
    assertEquals(0,count(db,"ing_run",source));

    var pending = r1.beginVerification(p).orElseThrow();
    assertTrue(r2.beginVerification(p).isEmpty());
    tx.executeWithoutResult(status -> schedules.failed(a,p,pending,new LotRuntime.Transient(Duration.ofSeconds(30))));
    assertTrue(r2.beginVerification(p).isEmpty());
    db.sql("update ouf_ingestion.periodic_reservation set verification_retry_at=now()-interval '1 minute' where source_id=:s")
        .param("s",source).update();
    tx.executeWithoutResult(status -> schedules.reconcile(a,p,r2.beginVerification(p).orElseThrow(),p.expiresAt()));
    var t0=db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single();
    assertTrue(tx.execute(status -> off.claimDue("old-worker",LEASE)).isEmpty());
    assertTrue(tx.execute(status -> off.claimPeriodicDue("disabled",LEASE)).isEmpty());
    var replica = new RunStateRepository(JdbcClient.create(ds),JSON);
    replica.configurePeriodic(profile,true,true,true,true,true,true,true);
    replica.periodicIdentity(p.certificate());
    try(var threads=Executors.newFixedThreadPool(2)){
      var first=threads.submit(() -> tx.execute(status -> on.claimPeriodicDue("replica-1",LEASE)));
      var second=threads.submit(() -> tx.execute(status -> replica.claimPeriodicDue("replica-2",LEASE)));
      var claims=List.of(first.get(15,TimeUnit.SECONDS),second.get(15,TimeUnit.SECONDS)).stream()
          .flatMap(Optional::stream).map(RunStateRepository.PeriodicClaim::schedule).toList();
      assertEquals(1,claims.size());
      assertEquals(t0.toInstant(),claims.getFirst().dueAt().toInstant());
      tx.executeWithoutResult(status -> schedules.reconcile(a,p,r1.beginVerification(p).orElseThrow(),p.expiresAt()));
      var row=db.sql("select interval_seconds,next_run_at,lease_owner,lock_version from ouf_ingestion.ing_schedule where source_id=:s")
          .param("s",source).query().singleRow();
      assertEquals(120,row.get("interval_seconds"));
      assertEquals(claims.getFirst().worker(),row.get("lease_owner"));
      assertEquals(claims.getFirst().generation(),row.get("lock_version"));
    }

    assertThrows(IllegalArgumentException.class,() -> r2.predecessorChecksums(""));
    var disabled = new PublishedActivation(a.publicationId(),a.sequence(),a.sourceId(),a.tenantId(),false,
        a.once(),a.intervalSeconds(),a.execution(),a.timeZeroReceipt());
    var stale = r1.beginVerification(p).orElseThrow();
    tx.executeWithoutResult(status -> schedules.suspend(disabled));
    tx.executeWithoutResult(status -> {
      PeriodicScheduleRepository.enableWorker(db);
      db.sql("update ouf_ingestion.ing_schedule set lease_until=clock_timestamp() where source_id=:s")
          .param("s",source).update();
    });
    assertThrows(IllegalStateException.class,() -> tx.executeWithoutResult(status -> schedules.reconcile(a,p,stale,p.expiresAt())));
    assertTrue(r2.beginVerification(p).isEmpty());
    assertTrue(tx.execute(status -> replica.claimPeriodicDue("after-suspension",LEASE)).isEmpty());
    assertEquals(List.of(p.checksum()),r2.predecessorChecksums(""));
    assertEquals(t0,db.sql("select periodic_t0 from ouf_ingestion.api_time_zero where source_id=:s")
        .param("s",source).query(OffsetDateTime.class).single());
    assertEquals(0,count(db,"ing_run",source));

    var changed = PeriodicPreflight.of(body.deepCopy().put("generation","different"));
    assertFalse(tx.execute(status -> r2.receive(changed)).booleanValue());
    assertThrows(LotRuntime.Transient.class,() -> r1.read(p.scope(),true));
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

  private static PublishedActivation publication(PeriodicPreflight p,boolean enabled) {
    String tenant = str(p.scope(),"tenant"),source = str(p.scope(),"sourceId");
    var execution = Map.of("acquisitionMode",VerticalSourceAdapter.MODE,
        "readParameters",Map.of("api",Map.of("collection","synthetic")));
    var extraction = Map.of("runtime",Map.of("execution",execution));
    var sync = Map.of("pollInterval","PT2M","bootstrap","FULL_SNAPSHOT");
    var nativeBundle = Map.of("extractionProfile",extraction,"syncProfile",sync,
        "source",Map.of("sourceKind","EXTERNAL_API","acquisitionMode","PULL"),
        "semanticMapping",Map.of("sourceType",Map.of("typeCode","Sportello")));
    var config = Map.<String,Object>of("extractionProfile",extraction,"syncProfile",sync,"publishedBundle",nativeBundle);
    var bundle = new ExecutionBundle("bundle-a","1",p.checksum(),source,"PULL","gateway://sources/synthetic",config);
    return new PublishedActivation(UUID.randomUUID(),1,source,tenant,enabled,false,120,bundle,UUID.randomUUID());
  }

  private static long count(JdbcClient db,String table,String source) {
    return db.sql("select count(*) from ouf_ingestion."+table+" where source_id=:s")
        .param("s",source).query(Long.class).single();
  }

  private static String env(String name) { return Objects.requireNonNull(System.getenv(name),name); }
}
