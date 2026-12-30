package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

@Repository
class PeriodicScheduleRepository {
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(PeriodicScheduleRepository.class);
  private final JdbcClient db;
  private final ObjectMapper json;

  PeriodicScheduleRepository(JdbcClient db,ObjectMapper json) {
    this.db=db;
    this.json=json;
  }

  static void enableWorker(JdbcClient db) {
    RunStateRepository.enableTimeZeroWorker(db);
    db.sql("select set_config('ouf_ingestion.periodic_worker','on',true)").query(String.class).single();
  }

  /** The key of the events of one reserved publication. Reads look it up with the tenant and the source they may see. */
  static final String WAIT_KEY="'periodic:'||tenant_id||':'||source_id||':'||";

  /** Visible at the first failure, not after a day of them: source, reason, attempt. Never a value of the data. */
  static void recordFailure(JdbcClient db,String tenant,String source,String checksum,String operation,
      int attempt,RuntimeException failure) {
    boolean stopped=LotFailure.of(failure).definitive();
    String code=RunCoordinator.classify(failure).code();
    db.sql("""
        insert into ouf_ingestion.operational_event(occurred_at,severity,event_type,correlation_id,source_id,
          resource_type,resource_id,error_code,detail_json)
        select clock_timestamp(),:severity,:event,%scast(:checksum as text),source_id,'PERIODIC_SOURCE',source_id,:code,
          jsonb_build_object('operation',cast(:operation as text),'attempt',cast(:attempt as int))
        from (select cast(:tenant as text) tenant_id,cast(:source as text) source_id) owner
        """.formatted(WAIT_KEY)).param("severity",stopped?"ERROR":"WARN")
        .param("event",stopped?"PERIODIC_STOPPED":"PERIODIC_RETRY_WAIT").param("checksum",checksum)
        .param("code",code).param("operation",operation).param("attempt",attempt)
        .param("tenant",tenant).param("source",source).update();
    LOG.atWarn().addKeyValue("event",stopped?"INGESTION_PERIODIC_STOPPED":"INGESTION_PERIODIC_RETRY_WAIT")
        .addKeyValue("sourceId",source).addKeyValue("operation",operation).addKeyValue("attempt",attempt)
        .addKeyValue("errorCode",code).log("Ingestion periodic source did not advance");
  }

  @Transactional
  public void reconcile(PublishedActivation activation,PeriodicPreflight proof,
      PeriodicReservationRepository.Verification verification,Instant attestationExpiry) {
    require(activation.enabled() && !activation.once() && activation.verticalCollection()!=null
        && activation.timeZeroReceipt()!=null && activation.intervalSeconds()>0
        && activation.execution().checksum().equals(proof.checksum())
        && activation.tenantId().equals(str(proof.scope(),"tenant"))
        && activation.sourceId().equals(str(proof.scope(),"sourceId"))
        && CanonicalRecordPipeline.bundleRef(activation.execution()).equals(str(proof.scope(),"bundleRef")));
    RunStateRepository.lockAdmission(db);
    enableWorker(db);
    var validity=db.sql("""
        update ouf_ingestion.periodic_reservation set
          verification_started_at=null,verification_attempts=0,verification_until=null,verification_retry_at=null
        where preflight_name=:name and preflight_hash=:hash and checked_at is not null
          and conflict_hash is null and least(expires_at,:attestationExpiry)>clock_timestamp()
          and observed_publication=:publication and observed_sequence=:sequence and not observed_disabled
          and not exists(select 1 from ouf_ingestion.periodic_reservation other
            where other.tenant_id=periodic_reservation.tenant_id and other.source_id=periodic_reservation.source_id
              and other.checksum<>periodic_reservation.checksum and other.observed_sequence>=:sequence)
          and verification_generation=:generation and verification_until>clock_timestamp()
        returning least(expires_at,:attestationExpiry)
        """)
        .param("name",PeriodicPreflight.name(proof.scope())).param("hash",proof.hash())
        .param("publication",activation.publicationId()).param("sequence",activation.sequence())
        .param("attestationExpiry",OffsetDateTime.ofInstant(attestationExpiry,ZoneOffset.UTC))
        .param("generation",verification.generation())
        .query(OffsetDateTime.class).optional();
    if(validity.isEmpty())throw new IllegalStateException("ING_PERIODIC_FENCE_LOST");

    // Lock the source schedule before recording its first eligible DB instant.
    var schedule=db.sql("""
        select tenant_id,publication_id,publication_sequence,publication_checksum,periodic_owned,
               lease_until>clock_timestamp() as busy,to_jsonb(s)->>'periodic_block_code' as slot_block
        from ouf_ingestion.ing_schedule s where source_id=:s for update
        """).param("s",activation.sourceId()).query().listOfRows().stream().findFirst();
    if(schedule.isPresent()){
      var row=schedule.orElseThrow();
      boolean same=activation.publicationId().equals(row.get("publication_id"))
          && activation.execution().checksum().equals(row.get("publication_checksum"));
      require(activation.tenantId().equals(row.get("tenant_id"))
          && (same || !(row.get("publication_sequence") instanceof Number sequence)
              || activation.sequence()>sequence.longValue())
          && (same && Boolean.TRUE.equals(row.get("periodic_owned")) || !Boolean.TRUE.equals(row.get("busy"))));
    }

    var timeZero=db.sql("""
        insert into ouf_ingestion.api_time_zero
          (tenant_id,source_id,collection,publication_id,publication_ref,receipt_id,periodic_t0)
        select :t,:s,:c,:p,:ref,:receipt,clock_timestamp()
        where not exists(select 1 from ouf_ingestion.api_time_zero where source_id=:s
          and (tenant_id<>:t or publication_id<>:p or periodic_t0 is null))
        on conflict (tenant_id,source_id,collection,publication_id) do update
          set periodic_t0=api_time_zero.periodic_t0
        where api_time_zero.publication_ref=excluded.publication_ref and api_time_zero.receipt_id=excluded.receipt_id
        returning periodic_t0
        """).param("t",activation.tenantId()).param("s",activation.sourceId())
        .param("c",activation.verticalCollection()).param("p",activation.publicationId())
        .param("ref",str(proof.scope(),"bundleRef")).param("receipt",activation.timeZeroReceipt())
        .query(OffsetDateTime.class).optional();
    require(timeZero.isPresent());

    var execution=activation.execution();
    int affected=db.sql("""
        insert into ouf_ingestion.ing_schedule
          (schedule_id,tenant_id,source_id,interval_seconds,next_run_at,state,publication_id,publication_sequence,
           publication_checksum,publication_enabled,sync_profile,discovered_bundle,discovery_verified_at,
           periodic_owned,periodic_verified_until)
        values (:id,:t,:s,:cadence,:t0,'ACTIVE',:p,:seq,:h,true,cast(:sync as jsonb),cast(:bundle as jsonb),
                clock_timestamp(),true,:until)
        on conflict(source_id) do update set
          periodic_owned=true,periodic_verified_until=excluded.periodic_verified_until,
          publication_enabled=case when ing_schedule.periodic_owned and ing_schedule.state='DISABLED'
            then false else true end,
          state=case when ing_schedule.periodic_owned or ing_schedule.state='PAUSED'
            then ing_schedule.state else 'ACTIVE' end,
          interval_seconds=excluded.interval_seconds,publication_id=excluded.publication_id,
          publication_sequence=excluded.publication_sequence,publication_checksum=excluded.publication_checksum,
          trigger_once=false,sync_profile=excluded.sync_profile,discovered_bundle=excluded.discovered_bundle,
          workload_class=case when ing_schedule.periodic_owned then ing_schedule.workload_class else 'BOOTSTRAP' end,
          discovery_verified_at=excluded.discovery_verified_at,
          next_run_at=case when ing_schedule.periodic_owned then ing_schedule.next_run_at else excluded.next_run_at end
        where ing_schedule.tenant_id=excluded.tenant_id and
          (not ing_schedule.periodic_owned or
            (ing_schedule.publication_id=excluded.publication_id and ing_schedule.publication_checksum=excluded.publication_checksum
             and ing_schedule.publication_sequence=excluded.publication_sequence
             and ing_schedule.interval_seconds=excluded.interval_seconds
             and ing_schedule.discovered_bundle=excluded.discovered_bundle))
        """).param("id",UUID.randomUUID()).param("t",activation.tenantId()).param("s",activation.sourceId())
        .param("cadence",activation.intervalSeconds()).param("t0",timeZero.orElseThrow()).param("p",activation.publicationId())
        .param("seq",activation.sequence()).param("h",execution.checksum()).param("until",validity.orElseThrow())
        .param("sync",encode(execution.configuration().get("syncProfile"))).param("bundle",encode(execution)).update();
    require(affected==1);
    // V31 has no slot columns. Only a fresh, fenced reconciliation may reopen a V32 slot.
    if(schedule.filter(row->row.get("slot_block")!=null).isPresent()){
      db.sql("""
          update ouf_ingestion.ing_schedule set periodic_block_code=null
          where source_id=:s and tenant_id=:t and publication_id=:p and periodic_owned
            and (periodic_block_code='ING_PERIODIC_SLOT_EXHAUSTED' or periodic_block_code ~ :recoverableBlock)
          """).param("recoverableBlock",PeriodicReservationRepository.RETRYABLE_BLOCK)
          .param("s",activation.sourceId()).param("t",activation.tenantId())
          .param("p",activation.publicationId()).update();
    }
  }

  @Transactional
  public void suspend(PublishedActivation observation) {
    RunStateRepository.lockAdmission(db);
    db.sql("""
        update ouf_ingestion.periodic_reservation set verification_generation=verification_generation+1,
          verification_until=null,
          verification_block_code=case when :disabled then 'ING_PERIODIC_PUBLICATION_DISABLED' else verification_block_code end
        where tenant_id=:t and source_id=:s and checksum=:h and (verification_until is not null or :disabled)
        """).param("disabled",!observation.enabled()).param("t",observation.tenantId()).param("s",observation.sourceId())
        .param("h",observation.execution().checksum()).update();
    suspendSchedule(observation);
  }

  @Transactional
  public void failed(PublishedActivation observation,PeriodicPreflight proof,
      PeriodicReservationRepository.Verification verification,RuntimeException failure) {
    RunStateRepository.lockAdmission(db);
    var reason=LotFailure.of(failure);
    long delay=reason.verificationDelay(verification.attempt(),CodelistExchange.PROBE_SECONDS);
    int affected=db.sql("""
        update ouf_ingestion.periodic_reservation set verification_until=null,
          verification_retry_at=case when :retry then clock_timestamp()+greatest(:delay,
            case when verification_started_at<=clock_timestamp()-interval '24 hours' then :probe else 0 end)*interval '1 second' end,
          verification_block_code=:block
        where preflight_name=:name and verification_generation=:generation and verification_until>clock_timestamp()
        """).param("retry",!reason.definitive()).param("delay",delay).param("probe",CodelistExchange.PROBE_SECONDS)
        .param("block",reason.definitive()?RunCoordinator.classify(failure).code():null)
        .param("name",PeriodicPreflight.name(proof.scope()))
        .param("generation",verification.generation()).update();
    if(affected==1){
      recordFailure(db,observation.tenantId(),observation.sourceId(),proof.checksum(),"VERIFICATION",verification.attempt(),failure);
      suspendSchedule(observation);
    }
  }

  private void suspendSchedule(PublishedActivation observation) {
    enableWorker(db);
    db.sql("""
        update ouf_ingestion.ing_schedule set publication_enabled=false,periodic_verified_until=null,
          state=case when :disabled then 'DISABLED' else state end
        where periodic_owned and tenant_id=:t and source_id=:s and publication_sequence<=:seq
        """).param("disabled",!observation.enabled()).param("t",observation.tenantId())
        .param("s",observation.sourceId()).param("seq",observation.sequence()).update();
  }

  private String encode(Object value) {
    try { return json.writeValueAsString(value); }
    catch(Exception e) { throw new IllegalArgumentException("ING_SCHEDULE_POLICY_INVALID"); }
  }
}
