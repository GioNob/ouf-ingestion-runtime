package it.comune.trieste.ouf.ingestion;

/** SQL admission predicates shared by the owner commands and the operational projection. */
final class RecoveryPredicates {
  private RecoveryPredicates() {}

  static final String CURRENT_PUBLICATION = """
    s.schedule_id=r.schedule_id and s.tenant_id=r.tenant_id
    and s.publication_id=r.publication_id and s.publication_enabled
    """;
  static final String DISCOVERY_VALID_UNTIL = "s.discovery_verified_at+interval '5 minutes'";
  static final String FRESH_DISCOVERY = DISCOVERY_VALID_UNTIL + ">clock_timestamp()";
  static final String ADMISSION_PUBLICATION = CURRENT_PUBLICATION
    + " and s.consumed_publication_id is distinct from s.publication_id";

  static final String OPEN_QUARANTINE = "lifecycle_state in ('OPEN','RETRY_READY','REPROCESSING')";
  static final String BLOCKING_QUARANTINE = "blocking and "+OPEN_QUARANTINE;
  static final String QUARANTINE_NOT_READY = BLOCKING_QUARANTINE + " and lifecycle_state<>'RETRY_READY'";
  static final String HANDOFF_RECOVERY_PENDING = """
    (exists(select 1 from ouf_ingestion.handoff_outbox h where h.run_id=r.run_id
      and h.delivery_session_id is not null and h.state<>'ACKED') or exists(
      select 1 from ouf_ingestion.api_delivery d where d.owner_run=r.run_id and (d.delivery_session_id is not null or d.stop_code is not null) and d.receipt_ref is null))
    """;
  static final String RENEWABLE_HANDOFF = """
    ((state='FAILED_TERMINAL' and delivery_stop_reason='ING_HANDOFF_BUDGET_EXHAUSTED')
      or (delivery_session_id is not null and state in ('DELIVERING','FAILED_RETRYABLE')))
    """;

  // Called with r (run) and l (the V22 lake decision). No authorization or remote preflight is implied.
  static final String RESUME_FACTS = """
    select
      exists(select 1 from ouf_ingestion.runtime_configuration_snapshot x where x.run_id=r.run_id) has_snapshot,
      exists(select 1 from ouf_ingestion.ing_quarantine where run_id=r.run_id and %s) quarantine_not_ready,
      coalesce(r.failure_code='ING_HANDOFF_BLOCKED',false) or %s handoff_recovery,
      (select count(*) filter(where %s)=1
          and count(*) filter(where state='FAILED_TERMINAL' and (%s) is not true)=0
        from (select state,delivery_stop_reason,delivery_session_id from ouf_ingestion.handoff_outbox where run_id=r.run_id
          union all select case when stop_code is not null then 'FAILED_TERMINAL' else 'FAILED_RETRYABLE' end,
            stop_code,delivery_session_id from ouf_ingestion.api_delivery where owner_run=r.run_id and receipt_ref is null) deliveries) handoff_renewable,
      l.lake_next_action,
      coalesce((not r.admission_pending and r.failure_code='ING_ACTIVE_PUBLICATION_CHANGED'),false)
        or r.admission_pending or (r.publication_id is not null and
          (coalesce(r.failure_code='ING_HANDOFF_BLOCKED',false) or %s or l.lake_next_action='HUMAN_RESUME_REQUIRED'))
        as publication_required,
      exists(select 1 from ouf_ingestion.ing_schedule s where %s
        and (not r.admission_pending or s.consumed_publication_id is distinct from s.publication_id)) publication_current,
      exists(select 1 from ouf_ingestion.ing_schedule s where %s and %s) publication_fresh
    """.formatted(QUARANTINE_NOT_READY, HANDOFF_RECOVERY_PENDING, RENEWABLE_HANDOFF, RENEWABLE_HANDOFF,
      HANDOFF_RECOVERY_PENDING, CURRENT_PUBLICATION, CURRENT_PUBLICATION, FRESH_DISCOVERY);

  static final String ACQUISITION_LANE = "r.state='RUNNING' and p.state='RUNNING' and not " + HANDOFF_RECOVERY_PENDING;
  static final String ACQUISITION_RETRY_AT = "greatest(p.retry_at,sh.retry_not_before,sh.circuit_open_until)";
  static final String BLOCKED_LAKE_EFFECT = "(abort_required or human_review)";
  static final String PENDING_LAKE_WRITE = """
    exists(select 1 from ouf_ingestion.lake_write_evidence e
      where e.run_id=p.run_id and e.partition_key=p.partition_key
        and (e.receipt_ref is null or %s))
    """.formatted(BLOCKED_LAKE_EFFECT);
  static final String BLOCKED_LAKE_WRITE = """
    exists(select 1 from ouf_ingestion.lake_write_evidence e
      where e.run_id=p.run_id and e.partition_key=p.partition_key and %s)
    """.formatted(BLOCKED_LAKE_EFFECT);
  static final String PARTITION_ATTEMPTS_LEFT = "p.retry_attempts<" + RetryPolicy.ATTEMPTS;
  static final String PARTITION_DEADLINE = "p.retry_started_at+interval '24 hours'";
  static final String PARTITION_EXHAUSTED = "not (" + PARTITION_ATTEMPTS_LEFT + ") or " + PARTITION_DEADLINE + "<=clock_timestamp()";
  static final String SESSION_CAN_ATTEMPT = "state='ACTIVE' and attempts<max_attempts and deadline_at>clock_timestamp()";

  /** Called with p (partition) as well: a slice that only waits for its outcome continues on the debit already paid. */
  static final String SESSION_ADMITS = """
    state='ACTIVE' and deadline_at>clock_timestamp()
      and (attempts<max_attempts or attempts>0 and p.lease_owner is null and p.retry_code is null)
    """;

  static final String DELIVERY_LANE = "r.state in ('RUNNING','DRAINING','VERTICAL_DRAINING')";
  static final String DELIVERY_HEAD = """
    not exists(select 1 from ouf_ingestion.handoff_outbox prior
      where prior.run_id=h.run_id and prior.partition_key=h.partition_key
      and prior.sequence_no<h.sequence_no and prior.state<>'ACKED')
    """;
  static final String DELIVERY_EXPIRED = "b.remaining<=0 or not b.authorized or b.deadline<=clock_timestamp()";
  static final String DELIVERY_RECONCILING = """
    h.state='DELIVERING' or coalesce(h.last_error_code in
      ('ING_EXECUTION_GATEWAY_UNAVAILABLE','ING_EXECUTION_GATEWAY_202','ING_EXECUTION_GATEWAY_502','ING_EXECUTION_GATEWAY_504',
        'ING_ROW_ACK_UNCONFIRMED','ING_EXECUTION_GATEWAY_408'),false)
    """;
  static final String DELIVERY_SUPERSEDED = """
    h.delivery_session_id is not null and r.publication_id is not null and not exists(
      select 1 from ouf_ingestion.ing_schedule s where %s)
    """.formatted(CURRENT_PUBLICATION);

  /** Called with r (run) and a (its audit event): recorded after the last resume, each of which opened a session. */
  static final String SINCE_LAST_RESUME = """
    (a.detail_json->>'version')::bigint>coalesce((select max(g.expected_control_version)
      from ouf_ingestion.run_recovery_session g where g.run_id=r.run_id),-1)
    """;
  /**
   * Called with r (run). A run stopped only by a spent budget, whose publication is still the enabled one: it restarts
   * by itself. The budget can be the one of the run, of a delivery or of the reading of a source. A quarantine, an
   * effect to dispose of, a delivery refused or a position stopped for another reason, a replaced or withdrawn
   * publication and a pause asked by a person are not the scheduler's to resume. Decisions are ordered by the version
   * of the run, never by comparing instants: the clock of a host can step back.
   */
  static final String RESTARTS_ALONE = """
    r.state='PAUSED' and (r.failure_code in ('ING_RECOVERY_BUDGET_EXHAUSTED','ING_HANDOFF_BLOCKED','ING_RETRY_EXHAUSTED')
      or r.failure_code='ING_LAKE_RECONCILE_REQUIRED' and exists(
        select 1 from ouf_ingestion.lake_write_evidence e where e.run_id=r.run_id and e.receipt_ref is null
          and e.content_hash ~ '^sha256:[0-9a-f]{64}$'))
    and not ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum)
    and (r.publication_id is null or exists(select 1 from ouf_ingestion.ing_schedule s where %s))
    and not exists(select 1 from ouf_ingestion.ing_quarantine q where q.run_id=r.run_id and %s)
    and not exists(select 1 from ouf_ingestion.lake_write_evidence e where e.run_id=r.run_id and %s)
    and not exists(select 1 from ouf_ingestion.api_cursor c where c.exhausted_run=r.run_id
      and (coalesce(c.block_code,'RETRY_EXHAUSTED')<>'RETRY_EXHAUSTED'
        or r.failure_code<>'ING_RETRY_EXHAUSTED' and c.recovery_session is null))
    and (r.failure_code<>'ING_RETRY_EXHAUSTED'
      or exists(select 1 from ouf_ingestion.api_cursor c where c.exhausted_run=r.run_id))
    and not exists(select 1 from ouf_ingestion.api_delivery d where d.owner_run=r.run_id and d.receipt_ref is null
      and d.stop_code<>'ING_HANDOFF_BUDGET_EXHAUSTED')
    and not exists(select 1 from ouf_ingestion.handoff_outbox h where h.run_id=r.run_id
      and h.state='FAILED_TERMINAL' and h.delivery_stop_reason is distinct from 'ING_HANDOFF_BUDGET_EXHAUSTED')
    and (r.control_version=0 or not exists(select 1 from ouf_ingestion.audit_event a
      where a.event_type='RUN_PAUSED' and a.resource_type='RUN' and a.resource_id=r.run_id::text
        and %s))
    """.formatted(CURRENT_PUBLICATION, BLOCKING_QUARANTINE,
        "(abort_required or (human_review and (receipt_ref is not null or cause_code is null or cause_code not in "
          +"('ING_LAKE_OUTCOME_UNKNOWN','ING_LAKE_RECEIPT_STORE_UNCONFIRMED'))) or "
          +"(receipt_ref is null and content_hash !~ '^sha256:[0-9a-f]{64}$'))", SINCE_LAST_RESUME);
  /** Called with r (run). The latest wait asked by the source, by an acquisition, by a reading, by a delivery or by the admission. */
  static final String RESTART_WAIT = """
    greatest(r.recovery_retry_at,
      (select greatest(sh.retry_not_before,sh.circuit_open_until) from ouf_ingestion.source_health sh where sh.source_id=r.source_id),
      (select max(p.retry_at) from ouf_ingestion.ing_partition p where p.run_id=r.run_id and p.state='PAUSED'),
      (select max(h.next_attempt_at) from ouf_ingestion.handoff_outbox h where h.run_id=r.run_id and h.state<>'ACKED'),
      (select max(c.retry_at) from ouf_ingestion.api_cursor c where c.exhausted_run=r.run_id),
      (select max(d.retry_at) from ouf_ingestion.api_delivery d where d.owner_run=r.run_id and d.receipt_ref is null),
      (select s.next_run_at from ouf_ingestion.ing_schedule s where r.admission_pending and %s))
    """.formatted(CURRENT_PUBLICATION);
  /** Called with r (run). The waits have elapsed and the publication has just been verified. */
  static final String PROBE_ELIGIBLE = RESTARTS_ALONE + """
    and coalesce(%s<=clock_timestamp(),true)
    and (r.publication_id is null or exists(select 1 from ouf_ingestion.ing_schedule s where %s and %s))
    """.formatted(RESTART_WAIT, CURRENT_PUBLICATION, FRESH_DISCOVERY);
  /** Called with r (run). A definitive refusal answered to a probe after the last resume: only a person can go on. */
  static final String PROBE_REFUSED = """
    exists(select 1 from ouf_ingestion.audit_event a where a.correlation_id=r.correlation_id and a.resource_type='RUN'
      and a.resource_id=r.run_id::text and a.event_type='RUN_RECOVERY_REFUSED' and %s)
    """.formatted(SINCE_LAST_RESUME);
  /**
   * Called with r (run) and :probeSeconds, null when no probe runs here. No row: a person is needed. A row without a
   * time: the run restarts by itself, but only after its publication has been verified again, and nobody knows when.
   */
  static final String NEXT_PROBE = """
    select w.unverified, case when not w.unverified then greatest(statement_timestamp(),coalesce(r.paused_at,r.updated_at)+cast(:probeSeconds as bigint)*interval '1 second',
        (select max(a.created_at) from ouf_ingestion.audit_event a where a.correlation_id=r.correlation_id
          and a.resource_type='RUN' and a.resource_id=r.run_id::text and a.event_type='RUN_RECOVERY_PROBED')
          +cast(:probeSeconds as bigint)*interval '1 second',
        %s) end as next_at
      from (select r.publication_id is not null and not exists(
        select 1 from ouf_ingestion.ing_schedule s where %s and %s) as unverified) w
      where cast(:probeSeconds as bigint) is not null and %s and not %s
    """.formatted(RESTART_WAIT, CURRENT_PUBLICATION, FRESH_DISCOVERY, RESTARTS_ALONE, PROBE_REFUSED);

  static final String SCHEDULE_ACTIVE_STATE = "s.state in ('ACTIVE','VERTICAL_ACTIVE')";
  static final String SCHEDULE_ACTIVE = SCHEDULE_ACTIVE_STATE + " and (not s.trigger_once or s.discovered_bundle is not null)";
  static final String SCHEDULE_NO_ACTIVE_RUN = """
    not exists(select 1 from ouf_ingestion.ing_run r where r.source_id=s.source_id
      and (r.state in ('READY','RUNNING') or (r.state in ('DRAINING','VERTICAL_DRAINING') and not exists(
          select 1 where r.schedule_id=s.schedule_id and r.tenant_id=s.tenant_id and (
            exists(select 1 from ouf_ingestion.api_delivery d join ouf_ingestion.api_event e using(handoff_id)
              join ouf_ingestion.api_cursor c on c.scope_id=e.scope_id where d.owner_run=r.run_id and d.stop_code is null
                and d.receipt_ref is null and (s.publication_id<>r.publication_id or c.notice_id is not null))
            or exists(select 1 from ouf_ingestion.api_occurrence o join ouf_ingestion.ing_quarantine q using(quarantine_id)
              join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff where q.run_id=r.run_id and e.outcome is null))))
        or (r.state='PREFLIGHT' and r.schedule_id is distinct from s.schedule_id)))
    """;
  static final String SCHEDULE_BLOCKERS = """
    from ouf_ingestion.ing_run blocked
      where blocked.source_id=s.source_id and blocked.tenant_id=s.tenant_id
        and blocked.state not in ('ABORTED','SUCCEEDED','COMPLETED_WITH_WARNINGS')
        and (blocked.failure_code in ('ING_RECOVERY_BUDGET_EXHAUSTED','ING_HANDOFF_BLOCKED','ING_LAKE_RECONCILE_REQUIRED')
          or (blocked.state='PAUSED' and exists(select 1 from ouf_ingestion.run_recovery_session ledger
            where ledger.run_id=blocked.run_id and ledger.state='EXHAUSTED'))
          or exists(select 1 from ouf_ingestion.runtime_issue issue where issue.run_id=blocked.run_id
            and issue.issue_code='ING_RECOVERY_BUDGET_EXHAUSTED' and issue.status='OPEN'
            and not (blocked.state='PREFLIGHT' and blocked.schedule_id=s.schedule_id)))
    """;
  static final String SCHEDULE_INCIDENT = "exists(select 1 " + SCHEDULE_BLOCKERS + ")";
  static final String MANAGED_ATTEMPTS_LEFT = """
    s.activation_failures < coalesce(g.max_attempts,
      (s.sync_profile#>>'{operationalPolicy,maxRetryAttempts}')::int+1,%d)
    """.formatted(RetryPolicy.ATTEMPTS);
  static final String MANAGED_DEADLINE = """
    coalesce(g.deadline_at, coalesce(s.activation_first_failure_at,clock_timestamp())
      + coalesce((s.sync_profile#>>'{operationalPolicy,maxRetryElapsedSeconds}')::int,86400)*interval '1 second')
    """;
}
