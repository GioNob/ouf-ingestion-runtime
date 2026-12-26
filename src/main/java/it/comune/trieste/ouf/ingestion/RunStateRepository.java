package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import static it.comune.trieste.ouf.ingestion.RecoveryPredicates.*;

@Repository
public class RunStateRepository {
  private static final int CIRCUIT_THRESHOLD=5;
  private final JdbcClient sql;private final ObjectMapper json;
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.publication-checksums:}")
  private String mappingChecksums="";
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.recovery.probe-interval:PT1H}")
  private Duration probeInterval=Duration.ofHours(1);
  private PeriodicProfile periodicProfile=PeriodicProfile.empty();
  private boolean periodicEnabled;
  private String periodicCertificate="";
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.gateway-certificate-sha256:}")
  void periodicIdentity(String certificate){periodicCertificate=certificate;}
  public RunStateRepository(JdbcClient sql,ObjectMapper json){this.sql=sql;this.json=json;}

  @org.springframework.beans.factory.annotation.Autowired
  void configurePeriodic(PeriodicProfile profile,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.periodic-enabled:false}") boolean enabled,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.enabled:false}") boolean mapping,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.mapping-bundle.controls-enabled:false}") boolean controls,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.iam.enabled:false}") boolean iam,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.activation.enabled:false}") boolean activation,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.execution.enabled:false}") boolean execution,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.vertical.enabled:false}") boolean vertical){
    periodicProfile=profile;
    periodicEnabled=enabled && mapping && controls && iam && activation && execution && vertical;
  }

  static void enableTimeZeroWorker(JdbcClient db){
    db.sql("select set_config('ouf_ingestion.time_zero_worker','on',true)").query(String.class).single();
  }

  static void lockAdmission(JdbcClient db){
    db.sql("select pg_advisory_xact_lock(hashtextextended('ouf-ingestion-admission',0))").query().singleRow();
  }

  boolean legacyReserved(String tenant,String source,String checksum){
    return MappingReservation.reserved(mappingChecksums,checksum) || periodicProfile.contains(tenant,source)
        || sql.sql("select ouf_ingestion.periodic_reserved(:t,:s,:h)")
          .param("t",tenant).param("s",source).param("h",checksum,java.sql.Types.VARCHAR).query(Boolean.class).single();
  }

  @Transactional public Optional<ScheduleClaim> claimDue(String worker,Duration lease){
    return claimDue(worker,lease,false);
  }

  record PeriodicClaim(ScheduleClaim schedule) {}

  @Transactional public Optional<PeriodicClaim> claimPeriodicDue(String worker,Duration lease){
    if(!periodicEnabled)return Optional.empty();
    return claimDue(worker,lease,true).map(PeriodicClaim::new);
  }

  private Optional<ScheduleClaim> claimDue(String worker,Duration lease,boolean periodic){
    if(periodic)PeriodicScheduleRepository.enableWorker(sql);else enableTimeZeroWorker(sql);
    lockAdmission(sql);
    String pressure=refreshPressure();
    Optional<ScheduleClaim> claimed=sql.sql("""
      with policy as (
        select global_running_limit from ouf_ingestion.runtime_pressure_policy where policy_key='GLOBAL'
      ), admitted as (
        select count(distinct source_id) total from (
          select source_id from ouf_ingestion.ing_run where state in ('READY','PREFLIGHT','RUNNING','DRAINING','VERTICAL_DRAINING')
          union all select source_id from ouf_ingestion.ing_schedule where lease_until>transaction_timestamp()
        ) active
      ), tenant_head as (
        select distinct on(tenant_id) schedule_id,tenant_id,next_run_at,last_dispatched_at,workload_class
        from ouf_ingestion.ing_schedule s
        where %s
          and s.periodic_owned=:periodic
          and case when :periodic then
            s.tenant_id=:periodic_tenant and jsonb_exists(cast(:periodic_sources as jsonb),s.source_id)
            and s.discovered_bundle->>'bindingRef'=(cast(:periodic_sources as jsonb)->s.source_id)->>'bindingRef'
            and s.discovered_bundle#>>'{configuration,extractionProfile,runtime,execution,readParameters,api,collection}'
                =(cast(:periodic_sources as jsonb)->s.source_id)->>'collection'
            and s.discovered_bundle#>>'{configuration,publishedBundle,semanticMapping,sourceType,typeCode}'
                =(cast(:periodic_sources as jsonb)->s.source_id)->>'typeCode'
            and s.publication_enabled and s.periodic_verified_until>clock_timestamp()
            and not exists(select 1 from ouf_ingestion.source_health paused
              where paused.source_id=s.source_id and paused.status='PAUSED' and paused.circuit_open_until is null)
            and not s.activation_blocked and s.periodic_block_code is null
            and coalesce(s.periodic_retry_at,'-infinity')<=clock_timestamp()
            and exists(select 1 from ouf_ingestion.api_time_zero z
              where z.tenant_id=s.tenant_id and z.source_id=s.source_id and z.publication_id=s.publication_id
                and z.periodic_t0 is not null and z.receipt_id is not null
                and (z.run_id is null or (z.completed_at is not null and z.checkpoint_ref is not null
                  and exists(select 1 from ouf_ingestion.periodic_slot initial_slot
                    where initial_slot.run_id=z.run_id and initial_slot.reconciled_at is not null
                      and initial_slot.receipt_ack_at is not null))))
            and not exists(select 1 from ouf_ingestion.periodic_slot slot
              where slot.schedule_id=s.schedule_id and slot.reconciled_at is null)
            and not exists(select 1 from ouf_ingestion.ing_run prior where prior.source_id=s.source_id
              and prior.state not in ('SUCCEEDED','COMPLETED_WITH_WARNINGS'))
            and exists(select 1 from ouf_ingestion.periodic_reservation pr
              where pr.tenant_id=s.tenant_id and pr.source_id=s.source_id and pr.checksum=s.publication_checksum
                and pr.checked_at is not null and pr.conflict_hash is null and pr.expires_at>clock_timestamp()
                and pr.preflight_json->>'gatewayCertificateSha256'=:leaf
                and pr.verification_block_code is null and not pr.observed_disabled
                and pr.observed_publication=s.publication_id and pr.observed_sequence=s.publication_sequence
                and not exists(select 1 from ouf_ingestion.periodic_reservation other
                  where other.tenant_id=pr.tenant_id and other.source_id=pr.source_id and other.checksum<>pr.checksum
                    and other.observed_sequence>=pr.observed_sequence))
          else
            not (s.tenant_id=:periodic_tenant and jsonb_exists(cast(:periodic_sources as jsonb),s.source_id))
            and not coalesce(s.publication_checksum=any(string_to_array(:reserved,',')),false)
            and not ouf_ingestion.periodic_reserved(s.tenant_id,s.source_id,s.publication_checksum)
          end
          and (publication_id is null or discovery_verified_at>transaction_timestamp()-interval '5 minutes')
          and next_run_at<=clock_timestamp() and (lease_until is null or lease_until<transaction_timestamp())
          and not exists(select 1 from ouf_ingestion.api_time_zero z join ouf_ingestion.ing_run first_run on first_run.run_id=z.run_id
            where z.publication_id=s.publication_id and z.tenant_id=s.tenant_id and z.source_id=s.source_id
              and z.completed_at is null and first_run.state<>'PREFLIGHT')
          and (:pressure not in ('HARD_PRESSURE','RECOVERY') or workload_class<>'BOOTSTRAP')
          and ((select total from admitted)<(select case when :pressure='SOFT_PRESSURE' then greatest(1,global_running_limit/2)
                  when :pressure='RECOVERY' then 1 else global_running_limit end from policy)
              or exists(select 1 from ouf_ingestion.ing_run rp where rp.schedule_id=s.schedule_id and rp.state in ('PREFLIGHT','DRAINING','VERTICAL_DRAINING')))
          and not %s
          and not exists(select 1 from ouf_ingestion.source_health h where h.source_id=s.source_id
              and (h.retry_not_before>transaction_timestamp() or h.circuit_open_until>transaction_timestamp()
                   or h.recovery_probe_until>transaction_timestamp()))
          and %s
        order by tenant_id,case workload_class when 'DELTA_ORDINARY' then 0 when 'DELTA_RECOVERY' then 1 else 2 end,next_run_at,s.schedule_id
      ), candidate as (
        select s.schedule_id from ouf_ingestion.ing_schedule s join tenant_head h using(schedule_id)
        order by case h.workload_class when 'DELTA_ORDINARY' then 0 when 'DELTA_RECOVERY' then 1 else 2 end,
                 h.last_dispatched_at nulls first,h.next_run_at,h.tenant_id for update of s skip locked limit 1
      )
      update ouf_ingestion.ing_schedule s set lease_owner=:w,lease_until=transaction_timestamp()+(:ms*interval '1 millisecond'),
        last_dispatched_at=transaction_timestamp(),lock_version=lock_version+1 from candidate c where s.schedule_id=c.schedule_id
      returning s.schedule_id,s.tenant_id,s.source_id,s.interval_seconds,s.publication_id,s.publication_checksum,s.next_run_at,s.lock_version
      """.formatted(SCHEDULE_ACTIVE,SCHEDULE_INCIDENT,SCHEDULE_NO_ACTIVE_RUN))
      .param("periodic",periodic).param("periodic_tenant",periodicProfile.tenant()).param("periodic_sources",periodicProfile.assignments())
      .param("leaf",periodicCertificate)
      .param("reserved",String.join(",",MappingReservation.checksums(mappingChecksums)))
      .param("pressure",pressure).param("w",worker).param("ms",lease.toMillis()).query((rs,n)->new ScheduleClaim(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),rs.getInt(4),worker,rs.getObject(5,UUID.class),rs.getString(6),rs.getObject(7,OffsetDateTime.class),rs.getLong(8))).optional();
    claimed.ifPresent(c->sql.sql("update ouf_ingestion.source_health set recovery_probe_owner=:w,recovery_probe_until=transaction_timestamp()+(:ms*interval '1 millisecond') where source_id=:s and status='PAUSED' and circuit_open_until<=transaction_timestamp() and (recovery_probe_until is null or recovery_probe_until<=transaction_timestamp())").param("w",worker).param("ms",lease.toMillis()).param("s",c.sourceId()).update());
    return claimed;
  }
  @Transactional public void releaseSchedule(ScheduleClaim c,boolean advance){
    enableTimeZeroWorker(sql);
    int changed=sql.sql("update ouf_ingestion.ing_schedule set next_run_at=case when :a then transaction_timestamp()+(interval_seconds*interval '1 second') else transaction_timestamp()+interval '60 seconds' end,state=case when :a and trigger_once then 'DISABLED' else state end,consumed_publication_id=case when :a then publication_id else consumed_publication_id end,activation_failures=case when :a then 0 else activation_failures end,activation_first_failure_at=case when :a then null else activation_first_failure_at end,activation_blocked=case when :a then false else activation_blocked end,lease_owner=null,lease_until=null,lock_version=lock_version+1 where schedule_id=:i and lease_owner=:w and lock_version=:g and lease_until>transaction_timestamp()")
     .param("a",advance).param("i",c.scheduleId()).param("w",c.worker()).param("g",c.generation()).update();if(changed!=1)throw new IllegalStateException("ING_SCHEDULE_LEASE_LOST");
  }
  // Pin the verified discovery snapshot and debit MANAGED admission before remote I/O.
  @Transactional public UUID prepareManaged(ScheduleClaim c) {
    checkLease(c);
    String raw=sql.sql("select discovered_bundle::text from ouf_ingestion.ing_schedule where schedule_id=:i")
      .param("i",c.scheduleId()).query(String.class).single();
    ExecutionBundle bundle;
    try { bundle=json.readValue(raw,ExecutionBundle.class); }
    catch(Exception e){ throw new IllegalStateException("ING_BUNDLE_SNAPSHOT_INVALID"); }
    UUID run=createPreflightRun(c,bundle,UUID.randomUUID().toString());
    if (!managedBudgetFits(c,run,0,true)) {
      stopManaged(c,run,"ING_RECOVERY_BUDGET_EXHAUSTED",true);return null;
    }
    sql.sql("update ouf_ingestion.ing_schedule set activation_first_failure_at=coalesce(activation_first_failure_at,clock_timestamp()),activation_failures=activation_failures+1 where schedule_id=:s")
      .param("s",c.scheduleId()).update();
    sql.sql("update ouf_ingestion.run_recovery_session set attempts=attempts+1 where run_id=:r and state='ACTIVE'").param("r",run).update();
    return run;
  }

  private boolean managedBudgetFits(ScheduleClaim c,UUID run,long delay,boolean anotherAttempt) {
    if(delay>2592000)return false; // Longest versioned HUMAN session.
    return sql.sql("""
      select (not :another or %s) and clock_timestamp()+(:delay * interval '1 second') < %s
      from ouf_ingestion.ing_schedule s left join ouf_ingestion.run_recovery_session g
        on g.run_id=:r and g.state='ACTIVE' where s.schedule_id=:s
      """.formatted(MANAGED_ATTEMPTS_LEFT,MANAGED_DEADLINE))
      .param("s",c.scheduleId()).param("r",run).param("another",anotherAttempt).param("delay",delay).query(Boolean.class).single();
  }

  private void stopManaged(ScheduleClaim c,UUID run,String code,boolean exhausted) {
    transition(run,"PREFLIGHT","PAUSED",safe(code));
    sql.sql("update ouf_ingestion.ing_partition set state='PAUSED' where run_id=:r and state='PREFLIGHT'").param("r",run).update();
    sql.sql("update ouf_ingestion.ing_schedule set state='PAUSED',activation_blocked=true,lease_owner=null,lease_until=null,lock_version=lock_version+1 where schedule_id=:s")
      .param("s",c.scheduleId()).update();
    if(exhausted)RunRecoveryBudget.exhausted(sql,run);
  }

  @Transactional public void completePreflight(ScheduleClaim c,UUID run){checkLease(c);if(c.intervalSeconds()==0 && !managedBudgetFits(c,run,0,false))throw new IllegalStateException("ING_RECOVERY_BUDGET_EXHAUSTED");preflightSucceeded(run);sql.sql("update ouf_ingestion.ing_run set admission_pending=false where run_id=:r").param("r",run).update();releaseSchedule(c,true);}
  @Transactional public void failPreflight(ScheduleClaim c,UUID run,String code){checkLease(c);preflightFailed(run,code);}
  @Transactional public void failPreflight(ScheduleClaim c,UUID run,RunCoordinator.Failure failure){
    failPreflight(c,run,failure.code());recordReferenceFailure(sql,run,failure);
  }
  static void recordReferenceFailure(JdbcClient sql,UUID run,RunCoordinator.Failure failure){
    var pin=failure.reference();
    if(pin==null || run==null)return;
    sql.sql("""
      insert into ouf_ingestion.operational_event(severity,event_type,correlation_id,run_id,source_id,resource_type,resource_id,error_code,detail_json)
      select 'WARN','SEMANTIC_REFERENCE_FAILURE',correlation_id,run_id,source_id,'RUN',run_id::text,:code,
        jsonb_build_object('code',cast(:itemCode as text),'index',cast(:idx as int),'semanticId',cast(:id as text),'revisionId',cast(:rev as text))
      from ouf_ingestion.ing_run where run_id=:r
      """).param("r",run).param("code",failure.code()).param("itemCode",pin.itemCode).param("idx",pin.index).param("id",pin.semanticId).param("rev",pin.revisionId).update();
  }
  @Transactional public void activationFailed(ScheduleClaim c,UUID run,RunCoordinator.Failure failure){
    enableTimeZeroWorker(sql);
    checkLease(c);
    recordReferenceFailure(sql,run,failure);
    if(c.publicationId()!=null && c.intervalSeconds()==0){
      if(run==null)throw new IllegalStateException("ING_MANAGED_PREFLIGHT_RUN_REQUIRED");
      var policy=sql.sql("select activation_failures,coalesce((sync_profile->>'retryBackoffSeconds')::int,0) minimum from ouf_ingestion.ing_schedule where schedule_id=:s")
        .param("s",c.scheduleId()).query().singleRow();
      long delay=RetryPolicy.delay((int)policy.get("activation_failures"),(int)policy.get("minimum"),failure.retryAfter());
      boolean transientFailure=failure.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
      if(transientFailure && !RunRecoveryBudget.unproven(sql,run) && managedBudgetFits(c,run,delay,true)){
        sql.sql("update ouf_ingestion.ing_schedule set next_run_at=clock_timestamp()+(:d*interval '1 second'),lease_owner=null,lease_until=null,lock_version=lock_version+1 where schedule_id=:s")
          .param("d",delay).param("s",c.scheduleId()).update();
        sql.sql("update ouf_ingestion.ing_run set failure_code=:c,updated_at=clock_timestamp() where run_id=:r and state='PREFLIGHT'").param("c",safe(failure.code())).param("r",run).update();
      }else{
        boolean exhausted=transientFailure || "ING_RECOVERY_BUDGET_EXHAUSTED".equals(failure.code());
        if(failure.retryAfter()!=null){
          sql.sql("update ouf_ingestion.ing_schedule set next_run_at=case when :d>3155760000 then 'infinity'::timestamptz else clock_timestamp()+(:d*interval '1 second') end where schedule_id=:s")
            .param("d",RetryPolicy.seconds(failure.retryAfter())).param("s",c.scheduleId()).update();
        }
        stopManaged(c,run,exhausted?"ING_RECOVERY_BUDGET_EXHAUSTED":failure.code(),exhausted);
      }
      return;
    }
    var row=sql.sql("select sync_profile::text policy,activation_failures,activation_first_failure_at from ouf_ingestion.ing_schedule where schedule_id=:id").param("id",c.scheduleId()).query().singleRow();
    Map<String,Object> sync;try{sync=json.readValue((String)row.get("policy"),Map.class);}catch(Exception e){throw new IllegalStateException("ING_SCHEDULE_POLICY_INVALID");}
    Map<String,Object> policy=sync.get("operationalPolicy") instanceof Map<?,?> m?(Map<String,Object>)m:Map.of();
    int attempts=((Number)row.get("activation_failures")).intValue()+1;long maxAttempts=((Number)policy.getOrDefault("maxRetryAttempts",0)).longValue();long maxElapsed=((Number)policy.getOrDefault("maxRetryElapsedSeconds",0)).longValue();long delay=((Number)sync.getOrDefault("retryBackoffSeconds",0)).longValue();
    if(failure.retryAfter()!=null)delay=Math.max(delay,Math.min(maxElapsed+1,RetryPolicy.seconds(failure.retryAfter())));
    OffsetDateTime first=row.get("activation_first_failure_at") instanceof java.sql.Timestamp saved?saved.toInstant().atOffset(ZoneOffset.UTC):OffsetDateTime.now(ZoneOffset.UTC);
    boolean retry=failure.errorClass()==AdapterSpi.ErrorClass.TRANSIENT_SOURCE;
    // A spent budget slows the retries down to one probe per interval. Attempts and first failure stay readable.
    if(retry && !(attempts<=maxAttempts&&delay>0&&Duration.between(first,OffsetDateTime.now(ZoneOffset.UTC)).getSeconds()+delay<=maxElapsed))
      delay=Math.max(probeInterval.toSeconds(),failure.retryAfter()==null?0:RetryPolicy.seconds(failure.retryAfter()));
    if(run!=null){
      if(retry && sql.sql("select 1 from ouf_ingestion.api_time_zero where run_id=:r").param("r",run).query(Integer.class).optional().isPresent()){
        sql.sql("update ouf_ingestion.ing_run set failure_code=:code,updated_at=clock_timestamp() where run_id=:r and state='PREFLIGHT'")
          .param("r",run).param("code",safe(failure.code())).update();
      }else preflightFailed(run,failure.code());
    }
    sql.sql("update ouf_ingestion.ing_schedule set activation_failures=:attempts,activation_first_failure_at=:first,activation_blocked=:blocked,state=:state,next_run_at=case when :delay>3155760000 then 'infinity'::timestamptz else transaction_timestamp()+(:delay*interval '1 second') end,lease_owner=null,lease_until=null,lock_version=lock_version+1 where schedule_id=:id")
      .param("attempts",attempts).param("first",first).param("blocked",!retry).param("state",retry?"ACTIVE":"PAUSED").param("delay",Math.max(1,delay)).param("id",c.scheduleId()).update();
    sql.sql("insert into ouf_ingestion.source_health(source_id,status,last_error_code) values(:s,'DEGRADED',:code) on conflict(source_id) do update set status='DEGRADED',last_error_code=:code,updated_at=transaction_timestamp()").param("s",c.sourceId()).param("code",safe(failure.code())).update();
  }
  private void checkLease(ScheduleClaim c){if(c.generation()<0)return;boolean valid=sql.sql("select 1 from ouf_ingestion.ing_schedule where schedule_id=:i and lease_owner=:w and lock_version=:g and lease_until>transaction_timestamp() and not periodic_owned and not ouf_ingestion.periodic_reserved(tenant_id,source_id,publication_checksum) for no key update").param("i",c.scheduleId()).param("w",c.worker()).param("g",c.generation()).query(Integer.class).optional().isPresent();if(!valid)throw new IllegalStateException("ING_SCHEDULE_LEASE_LOST");}


  @Transactional public UUID createPreflightRun(ScheduleClaim claim,ExecutionBundle b,String correlation){checkLease(claim);if(!claim.sourceId().equals(b.sourceId()))throw new IllegalArgumentException("ING_BUNDLE_SOURCE_MISMATCH");
    var first=sql.sql("""
      select z.run_id,z.receipt_id,r.state from ouf_ingestion.api_time_zero z
      left join ouf_ingestion.ing_run r on r.run_id=z.run_id
      where z.tenant_id=:t and z.source_id=:s and z.publication_id=:p and z.completed_at is null
      for update of z
      """).param("t",claim.tenantId()).param("s",claim.sourceId()).param("p",claim.publicationId(),java.sql.Types.OTHER)
      .query().listOfRows().stream().findFirst();
    if(first.isPresent()){
      var gate=first.get();
      if(gate.get("receipt_id")==null)throw new IllegalStateException("ING_TIME_ZERO_CONFIRMATION_REQUIRED");
      if(gate.get("run_id") instanceof UUID run){
        if(!"PREFLIGHT".equals(gate.get("state")))throw new IllegalStateException("ING_TIME_ZERO_ALREADY_STARTED");
        return run;
      }
    }
    if(claim.publicationId()!=null){var existing=sql.sql("select run_id,state,bundle_checksum from ouf_ingestion.ing_run where schedule_id=:s and (schedule_due_at=:d or (:managed and publication_id=:pub and state='PREFLIGHT'))").param("s",claim.scheduleId()).param("d",claim.dueAt()).param("managed",claim.intervalSeconds()==0).param("pub",claim.publicationId()).query().listOfRows().stream().findFirst();if(existing.isPresent()){var row=existing.orElseThrow();if(!"PREFLIGHT".equals(row.get("state"))||!b.checksum().equals(row.get("bundle_checksum")))throw new IllegalStateException("ING_SCHEDULE_SLOT_ALREADY_USED");return (UUID)row.get("run_id");}}
    UUID run=UUID.randomUUID();
    insertPreflight(claim,b,correlation,run);
    if(first.isPresent())sql.sql("update ouf_ingestion.api_time_zero set run_id=:r where tenant_id=:t and source_id=:s and publication_id=:p")
      .param("r",run).param("t",claim.tenantId()).param("s",claim.sourceId()).param("p",claim.publicationId()).update();
    return run;
  }
  // Caller owns the fenced schedule and the surrounding transaction.
  void insertPreflight(ScheduleClaim claim,ExecutionBundle b,String correlation,UUID run){
    String phase=phase(b.acquisitionMode());
    sql.sql("insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id,tenant_id,phase,schedule_id,schedule_due_at,publication_id,admission_pending) values(:r,:s,:b,:v,:h,:m,'PREFLIGHT',:c,:t,:p,:schedule,:due,:pub,:pending)").param("r",run).param("s",claim.sourceId()).param("b",b.bundleId()).param("v",b.bundleVersion()).param("h",b.checksum()).param("m",mode(phase)).param("c",correlation).param("t",claim.tenantId()).param("p",phase).param("pending",claim.publicationId()!=null && claim.intervalSeconds()==0).param("pub",claim.publicationId(),java.sql.Types.OTHER).param("schedule",claim.publicationId()==null?null:claim.scheduleId(),java.sql.Types.OTHER).param("due",claim.publicationId()==null?null:claim.dueAt(),java.sql.Types.TIMESTAMP_WITH_TIMEZONE).update();
    sql.sql("insert into ouf_ingestion.runtime_configuration_snapshot(snapshot_id,run_id,bundle_id,bundle_version,bundle_checksum,snapshot_json) values(:i,:r,:b,:v,:h,cast(:j as jsonb))").param("i",UUID.randomUUID()).param("r",run).param("b",b.bundleId()).param("v",b.bundleVersion()).param("h",b.checksum()).param("j",encode(b)).update();
    sql.sql("insert into ouf_ingestion.ing_partition(run_id,partition_key,state) values(:r,'default','PREFLIGHT')").param("r",run).update();
  }
  @Transactional public void preflightSucceeded(UUID run){transition(run,"PREFLIGHT","RUNNING",null);sql.sql("update ouf_ingestion.ing_partition set state='RUNNING' where run_id=:r and state='PREFLIGHT'").param("r",run).update();}
  @Transactional public void preflightFailed(UUID run,String code){transition(run,"PREFLIGHT","FAILED",safe(code));sql.sql("update ouf_ingestion.ing_partition set state='FAILED' where run_id=:r and state='PREFLIGHT'").param("r",run).update();}
  @Transactional public void advancePhase(UUID run,String target){Map<String,Object> row=sql.sql("select phase,state from ouf_ingestion.ing_run where run_id=:r for update").param("r",run).query().singleRow();String current=String.valueOf(row.get("phase"));if(!"RUNNING".equals(row.get("state"))||!(current.equals("FULL_SNAPSHOT")&&target.equals("CATCH_UP")||current.equals("CATCH_UP")&&target.equals("DELTA")))throw new IllegalStateException("ING_PHASE_TRANSITION_INVALID");sql.sql("update ouf_ingestion.ing_run set phase=:p,updated_at=transaction_timestamp() where run_id=:r").param("p",target).param("r",run).update();}

  @Transactional public void recordSuccess(String source){
    lockSource(source);
    sql.sql("insert into ouf_ingestion.source_health(source_id,status,consecutive_failures,last_error_code) values(:s,'HEALTHY',0,null) on conflict(source_id) do update set status='HEALTHY',consecutive_failures=0,circuit_open_until=null,retry_not_before=null,recovery_probe_owner=null,recovery_probe_until=null,last_error_code=null,retry_window_started_at=null,retry_attempts_in_window=0,updated_at=transaction_timestamp()").param("s",source).update();
  }

  @Transactional public void recordFailure(String source,String code,AdapterSpi.ErrorClass errorClass,Duration retryAfter){
    recordFailure(source,code,errorClass,retryAfter,false);
  }
  @Transactional public long recordFailure(String source,String code,AdapterSpi.ErrorClass errorClass,Duration retryAfter,boolean progressed){
    Objects.requireNonNull(errorClass,"errorClass");lockSource(source);
    if(errorClass!=AdapterSpi.ErrorClass.TRANSIENT_SOURCE){
      sql.sql("insert into ouf_ingestion.source_health(source_id,status,consecutive_failures,last_error_code) values(:s,'DEGRADED',0,:c) on conflict(source_id) do update set status='DEGRADED',consecutive_failures=0,circuit_open_until=null,retry_not_before=null,recovery_probe_owner=null,recovery_probe_until=null,last_error_code=:c,updated_at=transaction_timestamp()").param("s",source).param("c",safe(code)).update();
      return 0;
    }
    List<Map<String,Object>> budgets=sql.sql("select consecutive_failures,retry_attempts_in_window,retry_window_started_at from ouf_ingestion.source_health where source_id=:s").param("s",source).query().listOfRows();Map<String,Object> budget=budgets.isEmpty()?Map.of():budgets.getFirst();
    int failures=progressed?0:((Number)budget.getOrDefault("consecutive_failures",0)).intValue()+1;
    boolean newWindow=budget.get("retry_window_started_at")==null||sql.sql("select retry_window_started_at+(retry_window_seconds*interval '1 second')<=transaction_timestamp() from ouf_ingestion.source_health where source_id=:s").param("s",source).query(Boolean.class).single();
    int attempts=newWindow?1:((Number)budget.getOrDefault("retry_attempts_in_window",0)).intValue()+1;
    if(retryAfter!=null && (retryAfter.isNegative() || retryAfter.isZero()))throw new IllegalArgumentException("ING_RETRY_AFTER_INVALID");
    int streak=Math.min(failures,attempts);
    long delay;
    if(progressed){
      delay=RetryPolicy.afterProgress(retryAfter);
    }else{
      long base=Math.min(900,5L<<Math.min(streak-1,7));
      long jitter=Math.floorMod(Objects.hash(source,safe(code),streak),Math.max(1,(int)(base/5)+1));
      delay=Math.max(base+jitter,retryAfter==null?0:RetryPolicy.seconds(retryAfter));
    }
    boolean open=streak>=CIRCUIT_THRESHOLD;
    sql.sql("insert into ouf_ingestion.source_health(source_id,status,consecutive_failures,circuit_open_until,retry_not_before,last_error_code,retry_window_started_at,retry_attempts_in_window,first_failure_at,last_failure_at) values(:s,:st,:n,case when :o then transaction_timestamp()+interval '15 minutes' end,case when :d>3155760000 then 'infinity'::timestamptz else transaction_timestamp()+(:d*interval '1 second') end,:c,transaction_timestamp(),:a,transaction_timestamp(),transaction_timestamp()) on conflict(source_id) do update set status=:st,consecutive_failures=:n,circuit_open_until=case when :o then transaction_timestamp()+interval '15 minutes' end,retry_not_before=case when :d>3155760000 then 'infinity'::timestamptz else transaction_timestamp()+(:d*interval '1 second') end,recovery_probe_owner=null,recovery_probe_until=null,last_error_code=:c,retry_window_started_at=case when :nw then transaction_timestamp() else source_health.retry_window_started_at end,retry_attempts_in_window=:a,first_failure_at=case when :nw then transaction_timestamp() else source_health.first_failure_at end,last_failure_at=transaction_timestamp(),updated_at=transaction_timestamp()")
      .param("s",source).param("st",open?"PAUSED":"DEGRADED").param("n",failures).param("o",open).param("d",delay).param("c",safe(code)).param("a",attempts).param("nw",newWindow).update();
    return Math.max(delay,progressed?0:RetryPolicy.delay(streak,0,retryAfter));
  }

  @Deprecated @Transactional public void recordHealth(String source,boolean success,String code){if(success)recordSuccess(source);else recordFailure(source,code,AdapterSpi.ErrorClass.CONFIGURATION,null);}
  public Map<String,Object> run(UUID run){
    Map<String,Object> result=sql.sql("select run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,ouf_ingestion.logical_run_state(state) state,phase,failure_code,tenant_id,correlation_id,created_at,updated_at from ouf_ingestion.ing_run where run_id=:r").param("r",run).query().singleRow();
    result.put("state",RunStateProjection.label((String)result.get("state"),run));
    return result;
  }
  private void lockSource(String source){sql.sql("select pg_advisory_xact_lock(hashtextextended(:s,0))").param("s",source).query().singleRow();}
  String refreshPressure(){return sql.sql("select ouf_ingestion.refresh_pressure_state()").query(String.class).single();}
  private void transition(UUID run,String from,String to,String code){int n=sql.sql("update ouf_ingestion.ing_run set state=:t,failure_code=:c,updated_at=transaction_timestamp() where run_id=:r and state=:f").param("t",to).param("c",code).param("r",run).param("f",from).update();if(n!=1)throw new IllegalStateException("ING_RUN_TRANSITION_INVALID");}
  private String encode(Object value){try{return json.writeValueAsString(value);}catch(Exception e){throw new IllegalArgumentException("ING_BUNDLE_SNAPSHOT_INVALID",e);}}
  private static String phase(String acquisition){return switch(acquisition){case "MANAGED",PublishedActivation.MANAGED_ROW_V1,"INTERNAL_MANAGED_CSV","INTERNAL_MANAGED_XLSX","INTERNAL_MANAGED_GEOPACKAGE"->"MANAGED_ONCE";case "REPLAY"->"REPLAY";default->"FULL_SNAPSHOT";};}
  private static String mode(String phase){return switch(phase){case "MANAGED_ONCE"->"MANAGED_ONCE";case "REPLAY"->"REPLAY";default->"FULL_SNAPSHOT";};}
  private static String safe(String code){return code!=null&&code.matches("[A-Z0-9_]{1,80}")?code:"ING_INTERNAL_FAILURE";}
  public record ScheduleClaim(UUID scheduleId,String tenantId,String sourceId,int intervalSeconds,String worker,UUID publicationId,String publicationChecksum,OffsetDateTime dueAt,long generation){
    public ScheduleClaim(UUID id,String tenant,String source,int interval,String worker){this(id,tenant,source,interval,worker,null,null,null,-1);}
  }
}
