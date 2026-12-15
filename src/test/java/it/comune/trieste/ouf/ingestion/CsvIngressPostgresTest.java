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
    var gateway=new MappingActivation.Gateway(candidate,peers.tenant);
    var installation=new MappingInstallation(gateway,null,dir.toString(),2000000,dir.toString(),dir.toString(),
        "unused","",peers.tenant,"reader-i","reader-u","/api/internal/v1/onboarding/ingestion-decision",
        "/api/internal/v1/authorization/ingestion-decision",false);
    installation.configureCsv("test-partition");
    installation.configurePeriodic(PeriodicProfile.empty(),reservations,peers.identity,null,"",false,true,false);
    var http=new PeriodicIngress(peers,installation);
    http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,null,404);
    installation.configurePeriodic(PeriodicProfile.empty(),reservations,peers.identity,null,"",false,true,true);
    http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,PeriodicIngress.Fault.SOURCE,403);
    http.sendFor(source,"lot-preflights",body.deepCopy().put("generation","changed"),proof.hash(),
        client,MappingAuthority.PREFLIGHT,null,403);
    assertFalse(reservations.csvReserved(scope));
    var ack=http.sendFor(source,"lot-preflights",body,proof.hash(),client,MappingAuthority.PREFLIGHT,null,200);
    assertEquals(obj().put("preflightHash",proof.hash()),ack);
    http.sendFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,PeriodicIngress.Fault.SOURCE,403);
    http.sendFor(source,"mapping-compatibility",candidate,h(candidate),client,MappingAuthority.CHECK,null,403);
    http.sendFor(source,"mapping-compatibility",candidate,null,client,MappingAuthority.CHECK,null,403);
    assertThrows(RuntimeException.class,()->installation.csv(scope));
    assertTrue(installation.authority.commands().isEmpty());
  }
}
