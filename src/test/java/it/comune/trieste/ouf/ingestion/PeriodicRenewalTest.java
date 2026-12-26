package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;
import org.springframework.transaction.annotation.Transactional;

/**
 * The messages that Onboarding writes for one renewal, given to the readers of Ingestion. All data is synthetic.
 * They come from RowPeriodicRecheckTest of Onboarding, a lot that starts again after 25 hours.
 */
@SpringBootTest
class PeriodicRenewalTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcClient db;
  @Autowired PeriodicReservationRepository reservations;
  private Instant now;
  private final Clock clock=new Clock(){
    public Instant instant(){return now;}
    public ZoneId getZone(){return ZoneOffset.UTC;}
    public Clock withZone(ZoneId zone){return this;}
  };
  static JsonNode messages() throws Exception {
    try(var input=PeriodicRenewalTest.class.getResourceAsStream("/periodic-renewal.json")){
      assertNotNull(input);
      return parse(input.readAllBytes());
    }
  }

  @Test @Transactional
  void ingestionReadsTheRenewalOfOnboarding(@TempDir Path dir) throws Exception {
    var m=messages();
    var first=PeriodicPreflight.parseWire(canonical(m.required("first")),false);
    // The day of the recorded messages is over: only its end moves, for the clock of the database.
    var later=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS).plusSeconds(80000);
    assertTrue(first.sameMandate(PeriodicPreflight.parseWire(canonical(m.required("renewed")),false)));
    var renewed=PeriodicPreflight.parseWire(canonical(m.required("renewed")),false).until(later.toString());
    var candidate=m.required("check");
    var published=m.required("evidence");
    var grant=m.required("grant");
    assertEquals(str(renewed.body(),"candidateHash"),h(candidate));
    MappingAuthority.candidateArchive(candidate,renewed.body());

    // The reservation of the first day, as its CHECK left it.
    var scope=first.scope();
    db.sql("""
        insert into ouf_ingestion.periodic_reservation(tenant_id,source_id,checksum,preflight_name,preflight_json,
          preflight_hash,expires_at,checked_at) values(:t,:s,:h,:n,cast(:b as jsonb),:d,:e,:e-interval '1 day')
        """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("h",first.checksum())
        .param("n",PeriodicPreflight.name(scope)).param("b",new String(canonical(first.body()),StandardCharsets.UTF_8))
        .param("d",first.hash()).param("e",first.expiresAt().atOffset(ZoneOffset.UTC)).update();
    var journal=new LotJournal(dir,4000000);
    var authority=new MappingAuthority(dir,journal,clock,str(scope,"tenant"),"reader-i","reader-u",(owner,s)->m.get(owner));
    now=first.expiresAt().minusSeconds(3600);
    var before=authority.attest(candidate,first.body());
    assertEquals(published.at("/attestations/0"),before);
    var publication=PeriodicAssent.id(grant,"publicationId");
    authority.verify(published,grant,publication);

    // Repeating a message changes nothing.
    for(int i=0;i<2;i++)assertTrue(reservations.receive(renewed));
    assertEquals(renewed.hash(),reservations.read(scope,false).hash());
    assertThrows(LotRuntime.Transient.class,()->reservations.read(scope,true),"no CHECK yet");
    now=Instant.now();
    assertThrows(LotRuntime.Transient.class,()->authority.verifyPeriodicAttestations(published,renewed),"no CHECK yet");
    var again=authority.attest(candidate,renewed.body());
    assertEquals(again,authority.attest(candidate,renewed.body()));
    reservations.checked(renewed);
    // Onboarding compares the two answers: only the validity is new.
    assertEquals(without(before,"expiresAt"),without(again,"expiresAt"));
    assertEquals(later,Instant.parse(str(again,"expiresAt")));
    assertEquals(later,authority.verifyPeriodicAttestations(published,renewed));
    assertEquals(renewed.hash(),reservations.read(scope,true).hash());
    // Discovery for a new slot has no grant yet. The installed UDP identity is still binding.
    com.fasterxml.jackson.databind.node.ObjectNode changed=published.deepCopy();
    changed.withObject("/attestations/1").put("attestationRef",java.util.UUID.randomUUID().toString());
    assertThrows(IllegalArgumentException.class,()->authority.verifyPeriodicAttestations(changed,renewed));
    authority.verify(published,grant,publication);
    assertEquals(before,journal.control(scope,s->s.at("/previousAttestations/0")));
    assertEquals(again,journal.control(scope,s->s.required("attestation")));

    now=Instant.parse(str(m.required("AUTHORIZATION"),"effectiveAt")).plusMillis(5);
    assertFalse(now.isBefore(Instant.parse(str(grant,"expiresAt"))));
    journal.control(scope,s->s.put("grantHash",h(grant)).withObject("/lotGrants")
        .putObject(h(grant.required("lot"))).put("grant",h(grant)));
    var until=new MappingDecisions((owner,s)->m.get(owner),clock,journal).check(grant,true);
    assertEquals(Instant.parse(str(m.required("AUTHORIZATION"),"expiresAt")),until);
  }
}
