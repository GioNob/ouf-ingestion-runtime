package it.comune.trieste.ouf.ingestion;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static it.comune.trieste.ouf.ingestion.RecoveryPredicates.*;

/** Read-only recovery projection over a bounded page of tenant-filtered runs or schedules. */
final class OperationalRecovery {
  private static final Logger LOG = LoggerFactory.getLogger(OperationalRecovery.class);
  static final List<String> KNOWN_SCHEDULE_STATES = List.of("ACTIVE","VERTICAL_ACTIVE","PAUSED","DISABLED");

  static final String SELECT = """
    select page.*, l.lake_cause_code, coalesce(l.lake_next_action,'NONE') lake_next_action,
      (ref.detail_json->>'index')::int reference_index, ref.detail_json->>'semanticId' reference_semantic_id,
      ref.detail_json->>'revisionId' reference_revision_id, ref.detail_json->>'code' reference_code,
      case when r.state='RUNNING' and page.run_state='RETRY_WAIT' then sh.consecutive_failures end retry_streak,
      ouf_ingestion.logical_run_state(r.state) persisted_state, r.control_version action_version, r.admission_pending,
      f.has_snapshot, f.quarantine_not_ready, f.handoff_recovery, f.handoff_renewable,
      f.publication_required, f.publication_current, f.publication_fresh,
      acquisition.retry_at acquisition_retry_at, acquisition.reconciling lake_reconciling,
      delivery.retry_at delivery_retry_at, delivery.reconciling handoff_reconciling,
      s.state projected_schedule_state, s.activation_blocked schedule_blocked,
      schedule.retry_at schedule_retry_at,
      coalesce(r.paused_at,r.created_at) run_paused_at, pause_budget.deadline run_budget_deadline,
      incident.started_at schedule_incident_at, incident.own schedule_incident_own, probe.next_at run_probe_at,
      probe.unverified run_unverified, acquisition.verified_first acquisition_verified_first,
      case when r.run_id is not null then exists(select 1 from ouf_ingestion.ing_schedule s where %s and (%s) is not true)
        else s.publication_id is not null and s.publication_enabled and (%s) is not true end publication_stale,
      s.paused_at schedule_paused_at,
      case when ack.confirmed then
        case when jsonb_typeof(snap.snapshot_json#>'{configuration,publishedBundle}')='object'
          then nullif(btrim(snap.snapshot_json#>>'{configuration,publishedBundle,semanticMapping,sourceType,typeCode}'),'')
          else nullif(btrim(snap.snapshot_json#>>'{configuration,typeCode}'),'') end
      end pinned_type,
      (select string_agg(c.value->>'classIri',' ' order by c.ordinality)
         from jsonb_array_elements(case when jsonb_typeof(snap.snapshot_json#>'{configuration,publishedBundle,semanticMapping,targetClasses}')='array'
           then snap.snapshot_json#>'{configuration,publishedBundle,semanticMapping,targetClasses}' else '[]'::jsonb end)
           with ordinality c(value,ordinality)
         where jsonb_typeof(c.value->'classIri')='string') canonical_types,
      coalesce(ack.confirmed,false) handoff_confirmed
    from page
    left join ouf_ingestion.ing_run r on r.run_id=page.job_ref and r.tenant_id=page.tenant_id
    left join lateral (
      select e.detail_json from ouf_ingestion.operational_event e
      where r.failure_code is not null
        and e.correlation_id=r.correlation_id and e.run_id=r.run_id and e.event_type='SEMANTIC_REFERENCE_FAILURE'
        and e.error_code=r.failure_code and e.occurred_at=r.updated_at order by e.occurred_at desc,e.event_id desc limit 1
    ) ref on true
    left join ouf_ingestion.run_lake_recovery l on l.run_id=r.run_id
    left join ouf_ingestion.runtime_configuration_snapshot snap on snap.run_id=r.run_id
    left join ouf_ingestion.ing_schedule s on page.project_schedule and s.tenant_id=page.tenant_id
      and s.source_id=page.source_ref and s.publication_id is not distinct from page.publication_id
    left join ouf_ingestion.source_health sh on sh.source_id=page.source_ref
    left join ouf_ingestion.run_recovery_session g on s.schedule_id is not null and r.admission_pending
      and g.run_id=r.run_id and g.state='ACTIVE'
    left join lateral (%s where r.state='PAUSED') f on true
    left join lateral (
      select min(coalesce(blocked.paused_at,blocked.created_at)) started_at,
        bool_and(blocked.run_id is not distinct from r.run_id) own
      %s and %s
    ) incident on true
    left join lateral (%s) probe on true
    left join lateral (
      select least(
        (select deadline_at from ouf_ingestion.run_recovery_session
          where run_id=r.run_id and state='ACTIVE' and attempts<max_attempts),
        (select min(%s) from ouf_ingestion.ing_partition p
          where p.run_id=r.run_id and p.state='PAUSED' and %s and not f.handoff_recovery),
        (select min(b.deadline) from ouf_ingestion.handoff_outbox h join ouf_ingestion.handoff_delivery_budget b using(handoff_id)
          where h.run_id=r.run_id and h.state in ('READY','DELIVERING','FAILED_RETRYABLE')
            and b.authorized and b.remaining>0 and %s and not (%s))
      ) deadline where r.state='PAUSED'
    ) pause_budget on true
    left join lateral (
      select coalesce(greatest(case when p.retry_at is not null then %s end,p.lease_until),statement_timestamp()) retry_at,
        %s reconciling, coalesce(%s>statement_timestamp(),false) verified_first
      from ouf_ingestion.ing_partition p
      left join lateral (select (%s) allowed,deadline_at from ouf_ingestion.run_recovery_session
        where run_id=r.run_id order by epoch desc limit 1) budget on true
      where p.run_id=r.run_id and %s
        and (p.retry_at is not null or (p.retry_started_at is not null or p.lease_until<=statement_timestamp()) and %s)
        and not %s
        and (p.retry_started_at is null or not (%s) and greatest(%s,statement_timestamp(),p.lease_until)
          < %s)
        and (budget.allowed is null or budget.allowed and greatest(%s,statement_timestamp(),p.lease_until)<budget.deadline_at)
        and (r.publication_id is null or exists(select 1 from ouf_ingestion.ing_schedule s where %s))
      order by retry_at, p.partition_key limit 1
    ) acquisition on true
    left join lateral (
      select case when h.state='DELIVERING' then h.lease_until else h.next_attempt_at end retry_at,
        %s reconciling
      from ouf_ingestion.handoff_outbox h join ouf_ingestion.handoff_delivery_budget b using(handoff_id)
      where h.run_id=r.run_id and %s and %s and not (%s) and (%s) is not true
        and (:rowEnabled or not jsonb_exists(h.payload_json, 'propertyProvenance'))
        and (h.state='FAILED_RETRYABLE' and (b.deadline is null or h.next_attempt_at<b.deadline)
          or h.state='DELIVERING' and h.lease_until<=statement_timestamp())
      order by retry_at,h.handoff_id limit 1
    ) delivery on true
    left join lateral (
      select greatest(s.next_run_at,s.lease_until,sh.retry_not_before,sh.circuit_open_until,sh.recovery_probe_until) retry_at
      where %s and incident.started_at is null and %s
        and (s.activation_failures>0 or r.admission_pending and r.state='PREFLIGHT' and g.session_id is not null
          or sh.retry_not_before>statement_timestamp() or sh.circuit_open_until>statement_timestamp())
        and (not s.trigger_once or s.publication_enabled and s.consumed_publication_id is distinct from s.publication_id
          and %s and greatest(clock_timestamp(),s.next_run_at,s.lease_until,sh.retry_not_before,
            sh.circuit_open_until,sh.recovery_probe_until)<%s)
    ) schedule on true
    left join lateral (
      select count(*)>0 and bool_and(h.state='ACKED' and nullif(btrim(h.downstream_receipt_ref),'') is not null
        and h.acked_at is not null) confirmed
      from ouf_ingestion.handoff_outbox h where h.run_id=r.run_id and r.state in ('SUCCEEDED','COMPLETED_WITH_WARNINGS')
    ) ack on true
    """.formatted(CURRENT_PUBLICATION, FRESH_DISCOVERY, FRESH_DISCOVERY, RESUME_FACTS, SCHEDULE_BLOCKERS, SCHEDULE_ACTIVE_STATE, NEXT_PROBE, PARTITION_DEADLINE, PARTITION_ATTEMPTS_LEFT,
      DELIVERY_HEAD, DELIVERY_SUPERSEDED,
      ACQUISITION_RETRY_AT, PENDING_LAKE_WRITE, PARTITION_DEADLINE, SESSION_ADMITS, ACQUISITION_LANE,
      PENDING_LAKE_WRITE, BLOCKED_LAKE_WRITE, PARTITION_EXHAUSTED, ACQUISITION_RETRY_AT, PARTITION_DEADLINE,
      ACQUISITION_RETRY_AT, CURRENT_PUBLICATION,
      DELIVERY_RECONCILING, DELIVERY_LANE, DELIVERY_HEAD, DELIVERY_SUPERSEDED, DELIVERY_EXPIRED,
      SCHEDULE_ACTIVE, SCHEDULE_NO_ACTIVE_RUN, MANAGED_ATTEMPTS_LEFT, MANAGED_DEADLINE);

  private static final List<String> INTERNAL_COLUMNS = List.of("tenant_id", "project_schedule", "persisted_state",
    "action_version", "admission_pending", "has_snapshot", "quarantine_not_ready", "handoff_recovery",
    "handoff_renewable", "publication_required", "publication_current", "publication_fresh", "acquisition_retry_at",
    "lake_reconciling", "delivery_retry_at", "handoff_reconciling", "projected_schedule_state", "schedule_blocked",
    "schedule_incident_at", "schedule_retry_at", "run_paused_at", "run_budget_deadline",
    "schedule_paused_at", "schedule_incident_own", "run_probe_at", "run_unverified", "acquisition_verified_first",
    "publication_stale", "pinned_type", "handoff_confirmed");

  /** The pace of the probe, or null where the activation loop is off and no run restarts by itself. */
  static Long probeSeconds(boolean probing, String interval) {
    return probing ? RetryPolicy.probeSeconds(Duration.parse(interval)) : null;
  }

  private final Duration humanDecisionWindow;

  OperationalRecovery(Duration humanDecisionWindow) {
    if (humanDecisionWindow.isZero() || humanDecisionWindow.isNegative()) {
      throw new IllegalArgumentException("ING_HUMAN_DECISION_WINDOW_INVALID");
    }
    this.humanDecisionWindow = humanDecisionWindow;
  }

  Map<String,Object> project(Map<String,Object> row) {
    String stored = (String) row.get("persisted_state");
    var state = RunStateProjection.read(stored,row.get("job_ref"));
    boolean unknownRun = stored != null && state == null;
    if (unknownRun) {
      row.put("run_state",RunStateProjection.UNKNOWN_LABEL);
      if ("HEALTHY".equals(row.get("health_state"))) row.put("health_state","UNKNOWN");
    }

    String storedSchedule = (String) row.get("projected_schedule_state");
    String scheduleState = scheduleState(storedSchedule);
    if (row.get("schedule_state") instanceof String displayedSchedule) {
      row.put("schedule_state",displayedSchedule.equals(storedSchedule) ? scheduleState : scheduleState(displayedSchedule));
    }
    var scheduleRetryAt = instant(row.get("schedule_retry_at"));
    // An admission first needs a publication verified a short time ago. Without it no hour can be promised.
    if (RecoveryAction.flag(row,"publication_stale")) scheduleRetryAt = null;
    var run = runRecovery(state,row,scheduleRetryAt);
    var schedule = unknownRun ? RecoveryAction.NONE : scheduleAction(scheduleState,state,run.action(),row);
    boolean restartsAlone = state == RecoveryAction.RunState.PAUSED && run.action() == RecoveryAction.AUTOMATIC_RETRY;
    // The schedule waits for this run, which has its own time.
    if (restartsAlone && schedule == RecoveryAction.AUTOMATIC_RETRY) scheduleRetryAt = run.retryAt();
    var recovery = stored == null ? new Decision(schedule,scheduleRetryAt) : run;
    boolean waitsPublication = recovery.action() == RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION
      || schedule == RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION;
    if (waitsPublication) {
      // A paused run may still need a person after the verification.
      boolean alone = state != RecoveryAction.RunState.PAUSED || RecoveryAction.flag(row,"run_unverified");
      if (alone) row.put("restartsAfterVerification",true);
      row.put("personMessage",RecoveryAction.notConfirmed(alone));
    } else if (RecoveryAction.refused(row.get("error_code")) && (recovery.action() == RecoveryAction.AUTOMATIC_RETRY
        || recovery.action() == RecoveryAction.AUTOMATIC_RECONCILIATION || schedule == RecoveryAction.AUTOMATIC_RETRY)) {
      row.put("personMessage",RecoveryAction.NOT_AUTHORIZED);
    }
    boolean confirmed = RecoveryAction.flag(row,"handoff_confirmed");
    Object typeCode = row.get("pinned_type");
    row.put("runState", state == RecoveryAction.RunState.SUCCEEDED && confirmed && typeCode != null
      ? "COMPLETED" : row.get("run_state"));
    row.put("recoveryAction",recovery.action().name());
    if (recovery.retryAt() != null) row.put("retryAt",recovery.retryAt().toString());
    Instant scheduleDeadline = schedule == RecoveryAction.HUMAN_SCHEDULE_REVIEW
      ? scheduleDeadline(row) : null;
    if (recovery.action().requiresHuman()) {
      Instant deadline = state == null ? scheduleDeadline : runDeadline(row,recovery.action());
      row.put("decisionDeadline",deadline.toString());
    }
    if (scheduleState != null) {
      row.put("scheduleRecoveryAction",schedule.name());
      if (scheduleRetryAt != null && schedule == RecoveryAction.AUTOMATIC_RETRY) row.put("scheduleRetryAt",scheduleRetryAt.toString());
      if (scheduleDeadline != null) row.put("scheduleDecisionDeadline",scheduleDeadline.toString());
    }
    if (stored != null) row.put("udpHandoffConfirmed",confirmed);
    if (confirmed && typeCode != null) row.put("typeCode",typeCode);
    // semanticMapping.targetClasses[].classIri of the run's pinned bundle (IRIs contain no whitespace).
    if (row.remove("canonical_types") instanceof String joined && !joined.isBlank()) {
      var types=List.of(joined.trim().split(" "));
      row.put("canonicalTypes",types);
      if (types.size()==1) row.put("canonicalType",types.get(0));
    }
    if (state == RecoveryAction.RunState.PAUSED) {
      row.put("runId",row.get("job_ref"));
      row.put("expectedVersion",((Number) row.get("action_version")).longValue());
      // A person may anticipate the probe or stop the run. Nobody has to.
      if (restartsAlone) row.put("optionalDecision","RESUME_OR_ABORT");
    }
    Object streak=row.remove("retry_streak");
    if(streak!=null && row.containsKey("consecutive_failures"))row.put("consecutive_failures",streak);
    Object index=row.remove("reference_index"), id=row.remove("reference_semantic_id"), revision=row.remove("reference_revision_id");
    Object code=row.remove("reference_code");
    if(index!=null){
      var detail=new java.util.LinkedHashMap<String,Object>();
      detail.put("index",index);detail.put("semanticId",id);detail.put("revisionId",revision);
      if(code!=null)detail.put("code",code);
      row.put("semanticReference",detail);
    }
    INTERNAL_COLUMNS.forEach(row::remove);
    return row;
  }

  private Instant runDeadline(Map<String,Object> row, RecoveryAction action) {
    Instant windowEnd = instant(row.get("run_paused_at")).plus(humanDecisionWindow);
    if (action == RecoveryAction.HUMAN_RESUME_OR_ABORT) {
      // Discovery freshness is a precondition renewed by the activation loop, not an expiry of the decision.
      return earlier(windowEnd,instant(row.get("run_budget_deadline")));
    }
    return windowEnd;
  }

  private Instant scheduleDeadline(Map<String,Object> row) {
    String anchor = "PAUSED".equals(row.get("projected_schedule_state")) ? "schedule_paused_at" : "schedule_incident_at";
    return instant(row.get(anchor)).plus(humanDecisionWindow);
  }

  private static Instant earlier(Instant first, Instant other) {
    return other != null && other.isBefore(first) ? other : first;
  }

  private record Decision(RecoveryAction action, Instant retryAt) {
    Decision(RecoveryAction action) { this(action,null); }
  }

  private static Decision runRecovery(RecoveryAction.RunState state, Map<String,Object> row, Instant scheduleRetryAt) {
    if (state == null) return new Decision(RecoveryAction.NONE);
    return switch (state) {
      case SUCCEEDED, COMPLETED_WITH_WARNINGS, FAILED, ABORTED -> new Decision(RecoveryAction.TERMINAL);
      case PAUSED -> {
        var action = RecoveryAction.paused(row);
        var probe = instant(row.get("run_probe_at"));
        if (action != RecoveryAction.HUMAN_RESUME_OR_ABORT) yield new Decision(action);
        if (RecoveryAction.flag(row,"run_unverified")) yield new Decision(RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION);
        yield probe != null ? new Decision(RecoveryAction.AUTOMATIC_RETRY,probe) : new Decision(action);
      }
      case READY -> new Decision(RecoveryAction.NONE);
      case PREFLIGHT -> scheduleRetryAt != null ? new Decision(RecoveryAction.AUTOMATIC_RETRY,scheduleRetryAt)
        : new Decision(row.get("schedule_retry_at") == null ? RecoveryAction.NONE : RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION);
      case RUNNING, DRAINING -> executionRecovery(row);
    };
  }

  private static Decision executionRecovery(Map<String,Object> row) {
    var acquisition = instant(row.get("acquisition_retry_at"));
    var delivery = instant(row.get("delivery_retry_at"));
    // The claim of a retry asks for a fresh verification until the deadline of the partition. A delivery does not.
    if (acquisition != null && RecoveryAction.flag(row,"publication_stale") && RecoveryAction.flag(row,"acquisition_verified_first")) {
      if (delivery == null) return new Decision(RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION);
      acquisition = null;
    }
    if (acquisition != null && (delivery == null || !acquisition.isAfter(delivery))) {
      return new Decision(automatic(RecoveryAction.flag(row,"lake_reconciling")),acquisition);
    }
    if (delivery != null) {
      return new Decision(automatic(RecoveryAction.flag(row,"handoff_reconciling")),delivery);
    }
    return new Decision(RecoveryAction.NONE);
  }

  private static RecoveryAction automatic(boolean reconciling) {
    return reconciling ? RecoveryAction.AUTOMATIC_RECONCILIATION : RecoveryAction.AUTOMATIC_RETRY;
  }

  private static String scheduleState(String stored) {
    if (stored == null) return null;
    if (KNOWN_SCHEDULE_STATES.contains(stored)) return stored;
    LOG.warn("ING_SCHEDULE_STATE_UNKNOWN");
    return "UNKNOWN";
  }

  private static RecoveryAction scheduleAction(String schedule, RecoveryAction.RunState state, RecoveryAction run, Map<String,Object> row) {
    if (schedule == null) return RecoveryAction.NONE;
    return switch (schedule) {
      case "DISABLED" -> RecoveryAction.TERMINAL;
      case "PAUSED" -> {
        if (state == RecoveryAction.RunState.PAUSED && RecoveryAction.flag(row,"admission_pending")) yield run;
        yield RecoveryAction.flag(row,"schedule_blocked") && row.get("publication_id") != null
          ? RecoveryAction.NEW_PUBLICATION_REQUIRED : RecoveryAction.HUMAN_SCHEDULE_REVIEW;
      }
      case "ACTIVE", "VERTICAL_ACTIVE" -> {
        if (row.get("schedule_incident_at") != null) {
          boolean restartsAlone = run == RecoveryAction.AUTOMATIC_RETRY
            || run == RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION && RecoveryAction.flag(row,"run_unverified");
          yield state == RecoveryAction.RunState.PAUSED && restartsAlone
            && RecoveryAction.flag(row,"schedule_incident_own") ? run : RecoveryAction.HUMAN_SCHEDULE_REVIEW;
        }
        // A source that has never started waits for the verification as well.
        if (row.get("schedule_retry_at") == null) yield state == null && RecoveryAction.flag(row,"publication_stale")
          ? RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION : RecoveryAction.NONE;
        yield RecoveryAction.flag(row,"publication_stale")
          ? RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION : RecoveryAction.AUTOMATIC_RETRY;
      }
      default -> RecoveryAction.NONE;
    };
  }

  private static Instant instant(Object value) {
    return value == null ? null : ((Timestamp) value).toInstant();
  }
}
