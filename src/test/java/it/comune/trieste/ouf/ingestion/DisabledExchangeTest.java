package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Frozen SQL from sprint-05/task-243-costo-riga. Compare what actually reaches JdbcClient. */
class DisabledExchangeTest {
  private final JdbcClient db=mock(JdbcClient.class,RETURNS_DEEP_STUBS);
  private final PeriodicPreflight proof=PeriodicPreflight.of(CodelistExchangeTest.fixture("PREFLIGHT").at("/request/body"));
  private final RunStateRepository.ScheduleClaim claim=new RunStateRepository.ScheduleClaim(
      UUID.randomUUID(),str(proof.scope(),"tenant"),str(proof.scope(),"sourceId"),60,"worker",
      UUID.randomUUID(),proof.checksum(),OffsetDateTime.now(),1);
  private final PeriodicSlotRepository.Attempt attempt=new PeriodicSlotRepository.Attempt(
      claim,null,1,null,Instant.now(),null,proof.hash(),128,false);
  private static final class Captured extends RuntimeException {}
  private void expect(String sql,Runnable action){
    doAnswer(i->{
      assertEquals(sql,i.getArgument(0,String.class));
      throw new Captured();
    }).when(db).sql(startsWith(sql.lines().findFirst().orElseThrow()));
    assertThrows(Captured.class,action::run);
  }

  @Test void samePrecisionAtIngressAndAtRestart(){
    var body=proof.body().<com.fasterxml.jackson.databind.node.ObjectNode>deepCopy();
    String nanos="2026-03-02T10:00:00.123456789Z";
    body.put("expiresAt",nanos).put("attestationExpiresAt",nanos);
    assertThrows(IllegalArgumentException.class,()->PeriodicPreflight.parseWire(canonical(body)));
    assertEquals(body,PeriodicPreflight.parseWire(canonical(body),true).body());
  }

  @Test void spentJournalWithoutProbesKeepsQuarterHour(){
    var job=obj().put("codelistV1",true).put("attempts",128).put("start",1);
    LotRetry.claim(job,"worker",2,90,false);
    assertFalse(job.has("probeAfter"));
    LotRetry.pause(job,LotFailure.of(null),3,false);
    assertEquals(903,job.path("due").asLong());
  }

  @Test void slotClaimRenewAndFailure(){
    var runs=mock(RunStateRepository.class);
    when(runs.claimPeriodicDue(eq("worker"),any())).thenReturn(Optional.of(new RunStateRepository.PeriodicClaim(claim)));
    var slots=new PeriodicSlotRepository(db,runs,JSON);
    expect("""
        update ouf_ingestion.ing_schedule s set periodic_attempts=periodic_attempts+1,
          periodic_started_at=coalesce(periodic_started_at,clock_timestamp()),periodic_retry_at=null
        from ouf_ingestion.api_time_zero z, ouf_ingestion.periodic_reservation pr
        where s.schedule_id=:id and s.lock_version=:v and s.lease_owner=:worker and s.lease_until>clock_timestamp()
          and z.tenant_id=s.tenant_id and z.source_id=s.source_id and z.publication_id=s.publication_id
          and pr.tenant_id=s.tenant_id and pr.source_id=s.source_id and pr.checksum=s.publication_checksum
          and s.periodic_attempts<:limit and coalesce(s.periodic_started_at,clock_timestamp())+interval '24 hours'>clock_timestamp()
        returning s.discovered_bundle::text,s.publication_sequence,z.receipt_id,z.periodic_t0,z.run_id,
          pr.preflight_hash,s.periodic_attempts
        """,()->slots.claim("worker"));
    expect("""
        update ouf_ingestion.ing_schedule s set lease_until=least(clock_timestamp()+:ms*interval '1 millisecond',
          periodic_started_at+interval '24 hours',periodic_verified_until)
        from ouf_ingestion.api_time_zero z, ouf_ingestion.periodic_reservation pr
        where s.schedule_id=:id and s.lease_owner=:w and s.lock_version=:v and s.lease_until>clock_timestamp()
          and s.periodic_owned and s.state='VERTICAL_ACTIVE' and not s.activation_blocked and s.publication_enabled
          and s.periodic_attempts=:attempt and s.periodic_started_at+interval '24 hours'>clock_timestamp()
          and s.periodic_block_code is null and s.periodic_verified_until>clock_timestamp()
          and s.discovery_verified_at>clock_timestamp()-interval '5 minutes'
          and s.tenant_id=:tenant and s.source_id=:source and s.publication_id=:pub
          and s.publication_sequence=:seq and s.publication_checksum=:checksum
          and s.interval_seconds=:cadence and s.next_run_at=:due and s.discovered_bundle=cast(:frozen as jsonb)
          and z.tenant_id=s.tenant_id and z.source_id=s.source_id and z.publication_id=s.publication_id
          and z.collection=s.discovered_bundle#>>'{configuration,extractionProfile,runtime,execution,readParameters,api,collection}'
          and z.publication_ref=:ref and z.receipt_id=:receipt and z.periodic_t0=:origin
          and z.run_id is not distinct from :first and (z.run_id is null)=(z.completed_at is null)
          and pr.tenant_id=s.tenant_id and pr.source_id=s.source_id and pr.checksum=s.publication_checksum
          and pr.preflight_hash=:hash and pr.checked_at is not null and pr.conflict_hash is null
          and pr.verification_block_code is null and pr.expires_at>clock_timestamp() and not pr.observed_disabled
          and pr.observed_sequence=s.publication_sequence and pr.observed_publication=s.publication_id
          and not exists(select 1 from ouf_ingestion.periodic_reservation other
            where other.tenant_id=s.tenant_id and other.source_id=s.source_id and other.checksum<>pr.checksum
              and other.observed_sequence>=pr.observed_sequence)
          and not %s
        returning clock_timestamp()
        """.formatted(RecoveryPredicates.SCHEDULE_INCIDENT),()->slots.renew(attempt,proof));
    expect("""
        update ouf_ingestion.ing_schedule set lease_until=null,lease_owner=null,lock_version=lock_version+1,
          periodic_retry_at=case when :retry then clock_timestamp()+:delay*interval '1 second' end,
          periodic_block_code=case when not :retry then :code
            when periodic_attempts>=:limit or clock_timestamp()+:delay*interval '1 second'
              >=least(periodic_started_at+interval '24 hours',periodic_verified_until)
            then 'ING_PERIODIC_SLOT_EXHAUSTED' end
        where schedule_id=:id and lease_owner=:worker and lock_version=:v and lease_until>clock_timestamp()
        """,()->slots.failed(attempt,new LotRuntime.Transient(null)));
  }

  @Test void verificationClaimAndFailure(){
    var reservations=new PeriodicReservationRepository(db);
    expect("""
        update ouf_ingestion.periodic_reservation set verification_generation=verification_generation+1,
          verification_attempts=verification_attempts+1,
          verification_until=least(expires_at,clock_timestamp()+interval '2 minutes')
        where preflight_name=:name and preflight_hash=:hash and checked_at is not null
          and observed_publication is not null and not observed_disabled
          and conflict_hash is null and expires_at>clock_timestamp() and verification_block_code is null
          and verification_attempts<:limit and coalesce(verification_until,'-infinity')<=clock_timestamp()
          and coalesce(verification_retry_at,'-infinity')<=clock_timestamp()
        returning verification_generation,verification_attempts
        """,()->reservations.beginVerification(proof,false));
    expect("""
        update ouf_ingestion.periodic_reservation set verification_until=null,
          verification_retry_at=case when :retry then clock_timestamp()+:delay*interval '1 second' end,
          verification_block_code=case
            when :retry and verification_attempts<:limit and clock_timestamp()+:delay*interval '1 second'<expires_at then null
            when :retry then 'ING_PERIODIC_VERIFICATION_EXHAUSTED' else :code end
        where preflight_name=:name and verification_generation=:generation and verification_until>clock_timestamp()
        """,()->new PeriodicScheduleRepository(db,JSON).failed(mock(PublishedActivation.class),proof,
            new PeriodicReservationRepository.Verification(1,128,false),new LotRuntime.Transient(null)));
  }

  @Test void disabledSlotRetainsPermanentStatusAndTimeCeiling(){
    var slots=new PeriodicSlotRepository(db,null,JSON);
    var update=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(contains("periodic_retry_at"))).thenReturn(update);
    slots.failed(attempt,RuntimePorts.GatewayFailure.http("ING_ACTIVATION_GATEWAY_",507,null,null));
    verify(update).param("retry",false);
    verify(update).param("delay",0L);
    verify(update).param("code","ING_ACTIVATION_GATEWAY_507");
    slots.failed(attempt,new LotRuntime.Transient(Duration.ofHours(30)));
    verify(update).param("retry",true);
    verify(update).param("delay",86400L);
    verify(update,times(2)).param("limit",128);
  }
}
