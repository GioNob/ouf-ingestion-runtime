package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.*;

@SpringBootTest
class CsvIngressPostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired PeriodicReservationRepository reservations;

  @Autowired org.springframework.jdbc.core.simple.JdbcClient db;

  @Test void failedPolicyCheckAtCommitRollsBackTheReservation()throws Exception{
    var candidate=CsvWorkersPostgresTest.candidate(CsvWorkersPostgresTest.csvBytes());
    var body=without(MappingExchange.grant(candidate,Instant.now().plusSeconds(3600)
        .truncatedTo(ChronoUnit.SECONDS).toString()),"events").put("gatewayCertificateSha256",h(candidate));
    var scope=body.withObject("/scope").put("sourceId",UUID.randomUUID().toString());
    var proof=PeriodicPreflight.of(body);
    long until=System.currentTimeMillis()+25000;
    assertThrows(SecurityException.class,()->reservations.receiveCsv(proof,"part-0",until,false,()->{
      assertTrue(reservations.csvReserved(scope));
      throw new SecurityException("STALE_POLICY_BUNDLE");
    }));
    assertFalse(reservations.csvReserved(scope));
    assertTrue(reservations.receiveCsv(proof,"part-0",until,false,()->{}));
    assertEquals(proof,reservations.read(scope,false));
  }

  @Test void technicalCheckIsFencedAndKeepsActivatedBinding()throws Exception{
    var candidate=CsvWorkersPostgresTest.candidate(CsvWorkersPostgresTest.csvBytes());
    var now=Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var body=without(MappingExchange.grant(candidate,now.plusSeconds(3600).toString()),"events")
        .put("gatewayCertificateSha256",h(candidate));
    var scope=body.withObject("/scope").put("sourceId","csv-"+UUID.randomUUID());
    var first=PeriodicPreflight.of(body);
    var binding=obj().put("stagingHash",h(scope));
    var active=new CsvPublication(first,"part-0",binding);
    long until=System.currentTimeMillis()+25000;
    assertTrue(reservations.receive(first,"part-0",until));
    // Only the time of the confirmation is over: another one is asked for, and nothing is refused.
    var late=assertThrows(RuntimeException.class,()->reservations.checked(active,System.currentTimeMillis()-1));
    assertFalse(late instanceof IllegalArgumentException);
    assertThrows(IllegalArgumentException.class,()->reservations.checked(new CsvPublication(first,"part-1",binding),1));
    reservations.checked(active,until);
    reservations.activated(active);
    db.sql("update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp() where preflight_name=:name")
        .param("name",PeriodicPreflight.name(scope)).update();
    assertFalse(reservations.confirmed(scope));
    String expiry=now.plusSeconds(7200).toString();
    var renewed=body.deepCopy().put("expiresAt",expiry).put("attestationExpiresAt",expiry);
    var next=PeriodicPreflight.of(renewed);
    assertTrue(reservations.receive(next,"part-0",until));
    assertTrue(reservations.confirmed(scope));
    assertFalse(reservations.receive(first,"part-0",until));
    assertEquals(next,reservations.read(scope,false));
    assertThrows(LotRuntime.Transient.class,()->reservations.read(scope,true));
    assertThrows(IllegalArgumentException.class,()->reservations.checked(active,until));
    reservations.checked(new CsvPublication(next,"part-0",binding),until);
    assertTrue(reservations.receive(next,"part-0",until));
    assertEquals(next,reservations.read(scope,true));
    assertEquals(active,reservations.csv(scope,"part-0"));
    var altered=PeriodicPreflight.of(renewed.deepCopy().put("candidateHash",h(binding)));
    assertFalse(reservations.receive(altered,"part-0",until));
    assertFalse(reservations.confirmed(scope));
  }

  @Test void previousReservationRequiresReconfirmationAndVetoSurvivesExpiry(@TempDir Path dir)throws Exception{
    var peers=new PeriodicPeers(dir);
    var candidate=CsvWorkersPostgresTest.candidate(CsvWorkersPostgresTest.csvBytes());
    var body=without(MappingExchange.grant(candidate,Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.SECONDS).toString()),"events")
        .put("onboardingClient",peers.identity.onboarding).put("gatewayCertificateSha256",peers.identity.certificate);
    var scope=body.withObject("/scope");
    String source="csv-"+UUID.randomUUID();
    scope.put("sourceId",source);
    var proof=PeriodicPreflight.of(body);
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",peers.tenant).put("sourceId",source)
        .put("bundleRef",str(scope,"bundleRef")).put("version",UUID.randomUUID().toString())
        .put("effectiveAt",Instant.now().toString()).put("sequence",1);
    assertThrows(IllegalArgumentException.class,()->reservations.receive(proof,"part-0",0));
    assertFalse(reservations.csvSource(peers.tenant,source));
    db.sql("""
        insert into ouf_ingestion.periodic_reservation
        (tenant_id,source_id,checksum,preflight_name,preflight_json,preflight_hash,expires_at,csv_partition)
        values(:tenant,:source,:checksum,:name,cast(:body as jsonb),:hash,clock_timestamp()+interval '1 hour','part-0')
        """).param("tenant",peers.tenant).param("source",source).param("checksum",proof.checksum())
        .param("name",PeriodicPreflight.name(scope)).param("body",body.toString()).param("hash",proof.hash()).update();
    assertTrue(reservations.csvReserved(scope));
    assertFalse(reservations.confirmed(scope));
    assertThrows(IllegalArgumentException.class,()->reservations.control(event,false));
    assertTrue(reservations.receive(proof,"part-0",System.currentTimeMillis()+25000));
    assertTrue(reservations.confirmed(scope));
    assertEquals(proof,reservations.control(event,false));
    assertThrows(IllegalArgumentException.class,()->reservations.control(event,true));
    assertThrows(IllegalArgumentException.class,()->reservations.control(event.deepCopy().put("bundleRef","other"),false));
    db.sql("update ouf_ingestion.periodic_reservation set expires_at=clock_timestamp() where source_id=:source")
        .param("source",source).update();
    assertFalse(reservations.confirmed(scope));
    assertEquals(proof,reservations.control(event,false));
    assertTrue(reservations.confirmedSource(peers.tenant,source));
  }

  @Test void sourceKeyAndNativeChecksumAreIndependent(@TempDir Path dir)throws Exception{
    var peers=new PeriodicPeers(dir);
    var candidate=MappingActivation.candidate(true);
    var nativeDoc=candidate.withObject("/publication");
    nativeDoc.put("bundleId",UUID.randomUUID().toString()).remove("checksum");
    nativeDoc.put("checksum",h(nativeDoc));
    var mapping=candidate.withObject("/mapping");
    var scope=mapping.withObject("/scope");
    scope.put("bundleRef",str(nativeDoc,"bundleId")+":"+str(nativeDoc,"bundleVersion")+":"+str(nativeDoc,"checksum"));
    mapping.put("bundleHash",h(without(mapping,"bundleHash")));
    candidate.withObject("/evidence").set("bundleHash",mapping.required("bundleHash"));
    // P binds the entire altered candidate, but its native checksum is now stale.
    nativeDoc.put("environment","changed");
    var expiry=Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.SECONDS).toString();
    var body=without(MappingExchange.grant(candidate,expiry),"events")
        .put("onboardingClient",peers.identity.onboarding).put("gatewayCertificateSha256",peers.identity.certificate);
    var proof=PeriodicPreflight.of(body);
    String source=str(scope,"sourceId"),client=peers.identity.onboarding;
    var gateway=new MappingActivation.Gateway(candidate,peers.tenant){
      @Override com.fasterxml.jackson.databind.JsonNode candidate(com.fasterxml.jackson.databind.JsonNode request,LotCredentials credentials){
        return CsvWorkersPostgresTest.approved(request);
      }
    };
    var installation=new MappingInstallation(gateway,new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"),dir.toString(),2000000,dir.toString(),CsvWorkersPostgresTest.apiDirectory(dir),
        "unused","",peers.tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",false);
    installation.configureCsv("test-partition",CsvWorkersPostgresTest.csvDirectory(dir),"https://exchange.invalid");
    installation.configurePeriodic(PeriodicProfile.empty(),reservations,peers.identity,null,"",false,true,false);
    var http=new PeriodicIngress(peers,installation);
    http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,null,404);
    installation.configurePeriodic(PeriodicProfile.empty(),reservations,peers.identity,null,"",false,true,true);
    http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,PeriodicIngress.Fault.SOURCE,403);
    http.sendFor(source,"lot-preflights",body.deepCopy().put("generation","changed"),proof.hash(),
        client,MappingAuthority.PREFLIGHT,null,403);
    assertFalse(reservations.csvReserved(scope));
    var ack=http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,null,200,java.util.Map.of(),"OWNER");
    assertEquals(obj().put("preflightHash",proof.hash()),ack);
    http.sendFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,PeriodicIngress.Fault.SOURCE,403);
    http.sendFor(source,"mapping-compatibility",candidate,h(candidate),client,MappingAuthority.CHECK,null,403,java.util.Map.of(),"OWNER");
    http.sendFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,null,403,java.util.Map.of(),"OWNER");
    assertThrows(RuntimeException.class,()->installation.csv(scope));
    assertTrue(installation.authority.commands().isEmpty());
  }
}
