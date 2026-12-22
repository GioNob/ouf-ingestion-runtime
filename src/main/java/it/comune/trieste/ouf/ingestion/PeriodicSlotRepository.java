package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.RecoveryPredicates.SCHEDULE_INCIDENT;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class PeriodicSlotRepository {
  private static final Duration LEASE = Duration.ofMinutes(2);
  private final JdbcClient db;
  private final RunStateRepository runs;
  private final ObjectMapper json;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-v1-enabled:false}")
  private boolean codelists;

  PeriodicSlotRepository(JdbcClient db, RunStateRepository runs, ObjectMapper json) {
    this.db = db;
    this.runs = runs;
    this.json = json;
  }

  record Attempt(RunStateRepository.ScheduleClaim claim, String frozen, long sequence,
                 UUID receipt, Instant origin, UUID firstRun, String proofHash, int number, boolean exchange) {}

  /** Debit before I/O, including attempts interrupted by process death. */
  @Transactional
  public Optional<Attempt> claim(String worker) {
    var claimed = runs.claimPeriodicDue(worker, LEASE);
    if (claimed.isEmpty()) return Optional.empty();
    var c = claimed.get().schedule();
    if(!codelists)return claimLegacy(c,worker);
    var attempt = db.sql("""
        update ouf_ingestion.ing_schedule s set periodic_attempts=periodic_attempts+1,
          periodic_started_at=coalesce(periodic_started_at,clock_timestamp()),
          periodic_retry_at=case when jsonb_exists(pr.preflight_json,'extensions')
            and (periodic_attempts>=128 or periodic_started_at<=clock_timestamp()-interval '24 hours')
            then clock_timestamp()+interval '1 hour' end
        from ouf_ingestion.api_time_zero z, ouf_ingestion.periodic_reservation pr
        where s.schedule_id=:id and s.lock_version=:v and s.lease_owner=:worker and s.lease_until>clock_timestamp()
          and z.tenant_id=s.tenant_id and z.source_id=s.source_id and z.publication_id=s.publication_id
          and pr.tenant_id=s.tenant_id and pr.source_id=s.source_id and pr.checksum=s.publication_checksum
          and (jsonb_exists(pr.preflight_json,'extensions') or
            s.periodic_attempts<128 and coalesce(s.periodic_started_at,clock_timestamp())+interval '24 hours'>clock_timestamp())
        returning s.discovered_bundle::text,s.publication_sequence,z.receipt_id,z.periodic_t0,z.run_id,
          pr.preflight_hash,s.periodic_attempts,jsonb_exists(pr.preflight_json,'extensions')
        """).param("id",c.scheduleId()).param("v",c.generation()).param("worker",worker)
        .query((rs,n) -> new Attempt(c,rs.getString(1),rs.getLong(2),rs.getObject(3,UUID.class),
            rs.getObject(4,OffsetDateTime.class).toInstant(),rs.getObject(5,UUID.class),rs.getString(6),rs.getInt(7),rs.getBoolean(8)))
        .optional();
    if (attempt.isEmpty()) pause(c,false,0,"ING_PERIODIC_SLOT_EXHAUSTED");
    return attempt;
  }

  private Optional<Attempt> claimLegacy(RunStateRepository.ScheduleClaim c,String worker){
    var attempt = db.sql("""
        update ouf_ingestion.ing_schedule s set periodic_attempts=periodic_attempts+1,
          periodic_started_at=coalesce(periodic_started_at,clock_timestamp()),periodic_retry_at=null
        from ouf_ingestion.api_time_zero z, ouf_ingestion.periodic_reservation pr
        where s.schedule_id=:id and s.lock_version=:v and s.lease_owner=:worker and s.lease_until>clock_timestamp()
          and z.tenant_id=s.tenant_id and z.source_id=s.source_id and z.publication_id=s.publication_id
          and pr.tenant_id=s.tenant_id and pr.source_id=s.source_id and pr.checksum=s.publication_checksum
          and s.periodic_attempts<:limit and coalesce(s.periodic_started_at,clock_timestamp())+interval '24 hours'>clock_timestamp()
        returning s.discovered_bundle::text,s.publication_sequence,z.receipt_id,z.periodic_t0,z.run_id,
          pr.preflight_hash,s.periodic_attempts
        """).param("id",c.scheduleId()).param("v",c.generation()).param("worker",worker)
        .param("limit",RetryPolicy.ATTEMPTS)
        .query((rs,n) -> new Attempt(c,rs.getString(1),rs.getLong(2),rs.getObject(3,UUID.class),
            rs.getObject(4,OffsetDateTime.class).toInstant(),rs.getObject(5,UUID.class),rs.getString(6),rs.getInt(7),false))
        .optional();
    if (attempt.isEmpty()) pause(c,false,0,"ING_PERIODIC_SLOT_EXHAUSTED");
    return attempt;
  }

  PublishedActivation publication(Attempt a) {
    var c = a.claim();
    ExecutionBundle stored;
    try { stored = json.readValue(a.frozen(), ExecutionBundle.class); }
    catch (Exception malformed) { throw invalid(); }
    // Untyped JSONB deserializes small sequence numbers as Integer. The publisher uses long.
    var config = new LinkedHashMap<>(stored.configuration());
    require(PublishedActivation.number(config,"publicationSequence")==a.sequence()
        && c.publicationId().toString().equals(config.get("publicationId"))
        && c.sourceId().equals(stored.sourceId()) && c.publicationChecksum().equals(stored.checksum())
        && "PULL".equals(stored.acquisitionMode()) && a.receipt()!=null);
    config.put("publicationSequence",a.sequence());
    var bundle = new ExecutionBundle(stored.bundleId(),stored.bundleVersion(),stored.checksum(),
        stored.sourceId(),stored.acquisitionMode(),stored.bindingRef(),config);
    return new PublishedActivation(c.publicationId(),a.sequence(),c.sourceId(),c.tenantId(),true,false,
        c.intervalSeconds(),bundle,a.receipt());
  }

  @Transactional
  public Instant renew(Attempt a, PeriodicPreflight proof) {
    PeriodicScheduleRepository.enableWorker(db);
    var c = a.claim();
    require(a.proofHash().equals(proof.hash()) && c.publicationChecksum().equals(proof.checksum())
        && c.tenantId().equals(str(proof.scope(),"tenant")) && c.sourceId().equals(str(proof.scope(),"sourceId")));
    return db.sql("""
        update ouf_ingestion.ing_schedule s set lease_until=least(clock_timestamp()+:ms*interval '1 millisecond',
          %speriodic_verified_until)
        from ouf_ingestion.api_time_zero z, ouf_ingestion.periodic_reservation pr
        where s.schedule_id=:id and s.lease_owner=:w and s.lock_version=:v and s.lease_until>clock_timestamp()
          and s.periodic_owned and s.state='VERTICAL_ACTIVE' and not s.activation_blocked and s.publication_enabled
          and s.periodic_attempts=:attempt%s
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
        """.formatted(a.exchange()?"":"periodic_started_at+interval '24 hours',",
            a.exchange()?"":" and s.periodic_started_at+interval '24 hours'>clock_timestamp()",SCHEDULE_INCIDENT)).param("id",c.scheduleId()).param("w",c.worker()).param("v",c.generation())
        .param("ms",LEASE.toMillis()).param("attempt",a.number()).param("tenant",c.tenantId()).param("source",c.sourceId())
        .param("pub",c.publicationId()).param("seq",a.sequence()).param("checksum",c.publicationChecksum())
        .param("cadence",c.intervalSeconds()).param("due",c.dueAt()).param("frozen",a.frozen())
        .param("ref",str(proof.scope(),"bundleRef")).param("receipt",a.receipt()).param("origin",utc(a.origin()))
        .param("first",a.firstRun(),java.sql.Types.OTHER).param("hash",a.proofHash())
        .query(OffsetDateTime.class).optional().orElseThrow(() -> new IllegalStateException("ING_PERIODIC_FENCE_LOST"))
        .toInstant();
  }

  @Transactional
  public void failed(Attempt a, RuntimeException error) {
    if(!a.exchange()){
      var failure = RunCoordinator.classify(error);
      boolean retry = error instanceof LotRuntime.Transient || DatabaseFailure.transientDatabase(error)
          || failure.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      Duration after = error instanceof LotRuntime.Transient t ? t.after : failure.retryAfter();
      long delay = retry ? Math.min(RetryPolicy.SECONDS,RetryPolicy.delay(a.number(),0,after)) : 0;
      pause(a.claim(),retry,delay,failure.code());
      return;
    }
    var failure=LotFailure.of(error);
    var c=a.claim();
    int spentDelay=CodelistExchange.PROBE_SECONDS;
    PeriodicScheduleRepository.enableWorker(db);
    db.sql("""
        update ouf_ingestion.ing_schedule set lease_until=null,lease_owner=null,lock_version=lock_version+1,
          periodic_retry_at=case when :retry then clock_timestamp()+greatest(:delay,
            case when periodic_started_at<=clock_timestamp()-interval '24 hours' then :spent else 0 end)*interval '1 second' end,
          periodic_block_code=case when not :retry then :code end
        where schedule_id=:id and lease_owner=:worker and lock_version=:v and lease_until>clock_timestamp()
        """).param("id",c.scheduleId()).param("worker",c.worker()).param("v",c.generation())
        .param("retry",!failure.definitive()).param("delay",failure.verificationDelay(a.number(),spentDelay))
        .param("spent",spentDelay).param("code",RunCoordinator.classify(error).code()).update();
  }

  private void pause(RunStateRepository.ScheduleClaim c, boolean retry, long delay, String code) {
    PeriodicScheduleRepository.enableWorker(db);
    db.sql("""
        update ouf_ingestion.ing_schedule set lease_until=null,lease_owner=null,lock_version=lock_version+1,
          periodic_retry_at=case when :retry then clock_timestamp()+:delay*interval '1 second' end,
          periodic_block_code=case when not :retry then :code
            when periodic_attempts>=:limit or clock_timestamp()+:delay*interval '1 second'
              >=least(periodic_started_at+interval '24 hours',periodic_verified_until)
            then 'ING_PERIODIC_SLOT_EXHAUSTED' end
        where schedule_id=:id and lease_owner=:worker and lock_version=:v and lease_until>clock_timestamp()
        """).param("id",c.scheduleId()).param("worker",c.worker()).param("v",c.generation())
        .param("retry",retry).param("delay",delay).param("code",code).param("limit",RetryPolicy.ATTEMPTS).update();
  }

  private static OffsetDateTime utc(Instant time) { return time.atOffset(ZoneOffset.UTC); }

  private void admission(Attempt a) {
    var c = a.claim();
    String pressure = runs.refreshPressure();
    if (!Set.of("NORMAL","SOFT_PRESSURE").contains(pressure)) throw new LotRuntime.Transient(null);
    boolean available = db.sql("""
        select (select count(distinct source_id) from (
            select source_id from ouf_ingestion.ing_run
              where state in ('READY','PREFLIGHT','RUNNING','DRAINING','VERTICAL_DRAINING')
            union all select source_id from ouf_ingestion.ing_schedule where lease_until>clock_timestamp()
          ) active) <= (select case when state='SOFT_PRESSURE' then greatest(1,global_running_limit/2)
                         else global_running_limit end from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL')
          and not exists(select 1 from ouf_ingestion.source_health h where h.source_id=:s and
            (h.retry_not_before>clock_timestamp() or h.circuit_open_until>clock_timestamp()
             or (h.recovery_probe_until>clock_timestamp() and h.recovery_probe_owner is distinct from :w)
             or (h.status='PAUSED' and (h.recovery_probe_owner is distinct from :w
                  or coalesce(h.recovery_probe_until,'-infinity')<=clock_timestamp()))))
          and not exists(select 1 from ouf_ingestion.ing_run r where r.source_id=:s
            and r.state not in ('SUCCEEDED','COMPLETED_WITH_WARNINGS'))
        """).param("s",c.sourceId()).param("w",c.worker()).query(Boolean.class).single();
    if (!available) throw new LotRuntime.Transient(null);
  }

  private PeriodicSlot.Checkpoint checkpoint(Attempt a, PublishedActivation activation, PeriodicPreflight proof) {
    var c = a.claim();
    if (a.firstRun()==null) {
      require(a.origin().equals(c.dueAt().toInstant()));
      require(db.sql("""
          select not exists(select 1 from ouf_ingestion.ing_run where source_id=:s)
            and not exists(select 1 from ouf_ingestion.api_cursor where source_id=:s)
            and not exists(select 1 from ouf_ingestion.periodic_slot where source_id=:s)
          """).param("s",c.sourceId()).query(Boolean.class).single());
      return new PeriodicSlot.Checkpoint(UUID.randomUUID(),0,0,null,null,null);
    }

    // Select the latest reservation BEFORE checking its barriers. Never fall back
    // to an older successful checkpoint if history or a confirmation is missing.
    var epoch = PublishedActivation.text(PublishedActivation.map(
        PublishedActivation.map(activation.execution().configuration(),"extractionProfile"),"sync"),"epoch");
    return db.sql("""
        with last_slot as (
          select * from ouf_ingestion.periodic_slot where schedule_id=:id order by due_at desc limit 1
        )
        select c.scope_id,c.snapshot_generation,l.sequence_no,l.lot_id,l.run_id,l.outcome_hash,
          l.request_body,l.request_hash,h.checkpoint_json->>'lotHash',(h.checkpoint_json->'head')::text
        from last_slot l
        join ouf_ingestion.ing_run r on r.run_id=l.run_id
        join ouf_ingestion.checkpoint_history h on h.run_id=l.run_id
          and h.partition_key=l.partition_key and h.sequence_no=l.sequence_no
        join ouf_ingestion.api_cursor c on c.scope_id=l.scope_id
        join ouf_ingestion.api_snapshot x on x.scope_id=c.scope_id and x.generation=c.snapshot_generation
        join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.confirmed_page
        join ouf_ingestion.ing_schedule s on s.schedule_id=l.schedule_id
        join ouf_ingestion.periodic_slot first_slot on first_slot.run_id=:first and first_slot.schedule_id=l.schedule_id
        join ouf_ingestion.api_time_zero z on z.run_id=first_slot.run_id
        where l.tenant_id=:t and l.source_id=:s and l.type_code=:type and l.partition_key=:pk
          and l.due_at+:interval_seconds*interval '1 second'=:next
          and first_slot.receipt_ack_at is not null and first_slot.reconciled_at is not null
          and first_slot.due_at=z.periodic_t0 and z.completed_at is not null
          and first_slot.scope_id=l.scope_id and first_slot.sequence_no=1
          and z.checkpoint_ref='api-position:'||c.scope_id||'/'||(
            select initial.checkpoint_json->>'page' from ouf_ingestion.checkpoint_history initial
              where initial.run_id=first_slot.run_id and initial.partition_key=l.partition_key and initial.sequence_no=1)
          and l.reconciled_at is not null and r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS')
          and r.schedule_id=l.schedule_id and r.schedule_due_at=l.due_at and r.publication_id=:pub
          and r.bundle_checksum=:checksum and c.tenant_id=l.tenant_id and c.source_id=l.source_id
          and c.collection=:collection and c.binding_ref=:binding and c.epoch=:epoch
          and c.snapshot_generation=l.snapshot_generation and c.snapshot_completed_at is not null
          and c.confirmed_page=c.last_page and c.confirmed_page>0
          and c.block_code is null and c.notice_id is null and c.incident_id is null and c.retry_run is null
          and c.exhausted_run is null and not c.bootstrap_pending and not c.recovery_snapshot
          and c.retry_started_at is null and c.retry_at is null and c.recovery_session is null
          and not exists(select 1 from ouf_ingestion.api_page later
            where later.scope_id=c.scope_id and later.page_no>c.confirmed_page)
          and p.run_id=l.run_id and p.snapshot_generation=x.generation and p.position_mode='SNAPSHOT'
          and p.publication_ref=x.publication_ref and not p.has_more and not p.cancelled
          and p.next_index=p.item_count and p.quarantine_id is null and p.confirmed_at is not null
          and p.rendered_schema=s.discovered_bundle#>>'{configuration,extractionProfile,runtime,execution,readParameters,api,schemaVersion}'
          and p.fields_sha256=s.discovered_bundle#>>'{configuration,extractionProfile,runtime,execution,readParameters,api,fieldsSha256}'
          and (c.lease_until is null or c.lease_until<=clock_timestamp())
          and x.state='COMPLETE' and x.publication_ref=:ref and x.epoch=c.epoch and x.applied_page=c.confirmed_page
          and h.checkpoint_json->>'basePage'=x.base_page::text
          and h.checkpoint_json->>'snapshotGeneration'=x.generation::text
          and h.checkpoint_json->>'scopeId'=c.scope_id::text and h.checkpoint_json->>'page'=c.confirmed_page::text
          and not exists(select 1 from ouf_ingestion.api_snapshot pending where pending.scope_id=c.scope_id
            and pending.state in ('READING','VALIDATED'))
          and not exists(select 1 from ouf_ingestion.ing_run other where other.source_id=l.source_id
            and (other.schedule_id is distinct from l.schedule_id or other.schedule_due_at>l.due_at))
        for update of c
        """).param("id",c.scheduleId()).param("first",a.firstRun()).param("t",c.tenantId()).param("s",c.sourceId())
        .param("type",str(proof.scope(),"typeCode")).param("pk",PeriodicSlot.PARTITION)
        .param("interval_seconds",c.intervalSeconds()).param("next",c.dueAt()).param("pub",c.publicationId())
        .param("checksum",c.publicationChecksum()).param("collection",activation.verticalCollection())
        .param("binding",activation.execution().bindingRef()).param("epoch",epoch).param("ref",str(proof.scope(),"bundleRef"))
        .query((rs,n) -> {
          var request = parse(rs.getBytes(7));
          var lot = request.required("lot");
          require(h(request).equals(rs.getString(8)) && h(lot).equals(rs.getString(9))
              && lot.required("scope").equals(proof.scope())
              && str(request,"scopeId").equals(rs.getString(1))
              && LotFeed.position(request.required("snapshotGeneration"))==rs.getLong(2)
              && LotFeed.position(lot.required("sequenceNo"))==rs.getLong(3)
              && str(lot,"lotId").equals(rs.getString(4)) && str(lot,"ingestionRunId").equals(rs.getString(5))
              && rs.getString(10)!=null && h(PeriodicAssent.result(lot,rs.getString(6))).equals(h(parse(rs.getBytes(10)))));
          return new PeriodicSlot.Checkpoint(rs.getObject(1,UUID.class),rs.getLong(2),rs.getLong(3),
              rs.getObject(4,UUID.class),rs.getObject(5,UUID.class),rs.getString(6));
        }).optional().orElseThrow(() -> new IllegalStateException("ING_PERIODIC_CHECKPOINT_UNPROVEN"));
  }

  @Transactional
  public UUID prepare(Attempt a, PeriodicPreflight proof, PublicationGatewayClient.VerifiedSlot verified) {
    if (!db.sql("select pg_try_advisory_xact_lock(hashtextextended('ouf-ingestion-admission',0))")
        .query(Boolean.class).single() || !db.sql("select pg_try_advisory_xact_lock(hashtextextended(:s,0))")
        .param("s",a.claim().sourceId()).query(Boolean.class).single()) throw new LotRuntime.Transient(null);
    Instant now = renew(a,proof);
    admission(a);
    if(!a.exchange())require(now.isBefore(verified.until()));
    else if(!now.isBefore(verified.until()))throw new LotRuntime.Transient(null);
    var c = a.claim();
    var activation = publication(a);
    var prior = checkpoint(a,activation,proof);
    var slot = PeriodicSlot.deadline(a.origin(),c.dueAt().toInstant(),c.intervalSeconds(),now);
    UUID run = UUID.randomUUID(), lot = UUID.randomUUID();
    var request = PeriodicSlot.request(proof,c.publicationId(),a.receipt(),slot.dueAt(),verified.revision(),
        prior,verified.head(),lot,run);
    var due = utc(slot.dueAt());
    var reserved = new RunStateRepository.ScheduleClaim(c.scheduleId(),c.tenantId(),c.sourceId(),
        c.intervalSeconds(),c.worker(),c.publicationId(),c.publicationChecksum(),due,c.generation());
    runs.insertPreflight(reserved,activation.execution(),UUID.randomUUID().toString(),run);
    if (a.firstRun()==null) {
      require(db.sql("""
          update ouf_ingestion.api_time_zero set run_id=:run where tenant_id=:t and source_id=:s
            and publication_id=:p and receipt_id=:receipt and periodic_t0=:due and run_id is null and completed_at is null
          """).param("run",run).param("t",c.tenantId()).param("s",c.sourceId()).param("p",c.publicationId())
          .param("receipt",a.receipt()).param("due",due).update()==1);
    }
    require(db.sql("""
        insert into ouf_ingestion.periodic_slot(run_id,schedule_id,due_at,skipped_intervals,
          tenant_id,source_id,type_code,partition_key,scope_id,snapshot_generation,sequence_no,lot_id,
          request_body,request_hash,command_hash)
        values(:run,:id,:due,:skipped,:t,:s,:type,:pk,:scope,:generation,:seq,:lot,:body,:hash,:command)
        """).param("run",run).param("id",c.scheduleId()).param("due",due).param("skipped",slot.skipped())
        .param("t",c.tenantId()).param("s",c.sourceId()).param("type",str(proof.scope(),"typeCode"))
        .param("pk",PeriodicSlot.PARTITION).param("scope",prior.scopeId()).param("generation",prior.generation()+1)
        .param("seq",prior.sequence()+1).param("lot",lot).param("body",canonical(request))
        .param("hash",h(request)).param("command",str(request,"commandHash")).update()==1);
    require(db.sql("""
        update ouf_ingestion.ing_schedule set next_run_at=:next,lease_until=null,lease_owner=null,
          lock_version=lock_version+1,periodic_attempts=0,periodic_started_at=null,periodic_retry_at=null
        where schedule_id=:id and lease_owner=:w and lock_version=:v and lease_until>clock_timestamp()
          and periodic_verified_until>clock_timestamp() and :until>clock_timestamp()
        """).param("next",due.plusSeconds(c.intervalSeconds())).param("id",c.scheduleId()).param("w",c.worker())
        .param("v",c.generation()).param("until",utc(verified.until())).update()==1);
    return run;
  }

  /** Restart lookup for the grant consumer. Loading a request does not authorize delivery. */
  Optional<JsonNode> pending(UUID schedule) {
    return db.sql("""
        select l.request_body,l.request_hash,l.command_hash,l.run_id,l.lot_id,l.scope_id,
               l.snapshot_generation,l.sequence_no,l.due_at
        from ouf_ingestion.periodic_slot l
        join ouf_ingestion.ing_run r on r.run_id=l.run_id and r.schedule_due_at=l.due_at and r.schedule_id=l.schedule_id
        join ouf_ingestion.ing_partition p on p.run_id=r.run_id and p.partition_key=l.partition_key
        join ouf_ingestion.runtime_configuration_snapshot x on x.run_id=r.run_id and x.bundle_checksum=r.bundle_checksum
        where l.schedule_id=:id and l.reconciled_at is null and r.state='PREFLIGHT' and p.state='PREFLIGHT'
        """).param("id",schedule).query((rs,n) -> {
          byte[] bytes = rs.getBytes(1);
          var request = parse(bytes);
          var lot = request.required("lot");
          require(digest(bytes).equals(rs.getString(2)) && Arrays.equals(canonical(request),bytes)
              && h(obj().set("lot",lot)).equals(rs.getString(3)) && str(request,"commandHash").equals(rs.getString(3))
              && str(lot,"ingestionRunId").equals(rs.getString(4)) && str(lot,"lotId").equals(rs.getString(5))
              && str(request,"scopeId").equals(rs.getString(6)) && LotFeed.position(request.required("snapshotGeneration"))==rs.getLong(7)
              && LotFeed.position(lot.required("sequenceNo"))==rs.getLong(8)
              && str(request,"dueAt").equals(rs.getObject(9,OffsetDateTime.class).toInstant().toString()));
          return request;
        }).optional();
  }
}
