package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class RuntimeIssueService {
  // Only owner codes are projected. A free-text resolution can contain protected information.
  static String codelistMessage(String code){
    return switch(code){
      case "ING_CODELIST_RECOVERY_WAIT" -> "La verifica del vocabolario riprenderà automaticamente.";
      case "ING_CODELIST_FIRST_LOT_WAIT" -> "La lettura del primo lotto riprenderà automaticamente.";
      case "ING_CODELIST_FIRST_LOT_ENDED" -> "La lettura del primo lotto è terminata.";
      case "ING_CODELIST_FIRST_LOT_RESUMED" -> "La lettura del primo lotto è ripresa.";
      case "ING_CODELIST_MANDATE_REVOKED" -> "Il mandato per il primo lotto è stato revocato.";
      case "ING_CODELIST_MANDATE_EXPIRED" -> "Il mandato per il primo lotto è scaduto.";
      case "ING_CODELIST_REVOKED" -> "Il vocabolario è stato ritirato.";
      case "ING_CODELIST_DELETED" -> "Il vocabolario è stato eliminato.";
      case "ING_CODELIST_SUPERSEDED" -> "Il vocabolario è stato sostituito.";
      case "ING_CODELIST_STALE_TARGET" -> "La versione richiesta del vocabolario non è più attuale.";
      case "ING_CODELIST_RECOVERY_ENDED" -> "La verifica del vocabolario è terminata.";
      default -> null;
    };
  }
  private final JdbcClient sql;private final ObjectMapper json;private final Long probeSeconds;
  public RuntimeIssueService(JdbcClient sql,ObjectMapper json){this(sql,json,false,"PT15M");}
  @org.springframework.beans.factory.annotation.Autowired
  public RuntimeIssueService(JdbcClient sql,ObjectMapper json,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.activation.enabled:false}") boolean probing,
      @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.recovery.probe-interval:PT15M}") String interval){
    this.sql=sql;this.json=json;this.probeSeconds=OperationalRecovery.probeSeconds(probing,interval);
  }
  static final String SEARCH="ouf.ingestion.issue.search";

  @Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public List<Map<String,Object>> search(String state,String severity,String source,UUID run,int limit,TrustedAuthorizationContext.Context actor){
    return searchPage(state,severity,source,run,limit,actor).items();
  }
  record IssuePage(List<Map<String,Object>> items,long total){
    Map<String,Object> response(){
      boolean truncated=total>items.size();
      return Map.of("items",items,"returned",items.size(),"total",total,"truncated",truncated,"partial",truncated);
    }
  }
  @Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public IssuePage searchPage(String state,String severity,String source,UUID run,int limit,TrustedAuthorizationContext.Context actor){
    validate(state,severity);
    return authorizedPage(actor,limit,offset->sql.sql("""
        select i.issue_id,i.run_id,i.source_id,i.type_code,i.severity,i.issue_code,i.evidence_ref,i.status,
          i.lock_version,i.quarantine_id,i.onboarding_review_ref,i.created_at,i.resolved_at
        from ouf_ingestion.runtime_issue i left join ouf_ingestion.ing_run r on r.run_id=i.run_id
        where coalesce(r.tenant_id,i.tenant_id)=:t and (cast(:s as text) is null or i.status=:s)
          and (cast(:v as text) is null or i.severity=:v) and (cast(:o as text) is null or i.source_id=:o)
          and (cast(:r as uuid) is null or i.run_id=:r)
        order by (i.status='OPEN') desc,(i.severity='ERROR') desc,i.created_at desc,i.issue_id limit 512 offset :offset
        """).param("t",actor.tenantId()).param("s",state).param("v",severity).param("o",source).param("r",run)
        .param("offset",offset).query().listOfRows());
  }

  private static IssuePage authorizedPage(TrustedAuthorizationContext.Context actor,int limit,
      java.util.function.LongFunction<List<Map<String,Object>>> batch){
    int size=Math.max(1,Math.min(limit,200));
    var items=new ArrayList<Map<String,Object>>();
    long total=0;
    for(long offset=0;;offset+=512){
      var rows=batch.apply(offset);
      for(var row:rows){
        if(!OperationalAwarenessService.visible(SEARCH,row,actor))continue;
        if(++total<=size)items.add(row);
      }
      if(rows.size()<512)return new IssuePage(items,total);
    }
  }
  public Map<String,Object> get(UUID id,TrustedAuthorizationContext.Context actor){List<Map<String,Object>> rows=sql.sql("select i.issue_id,i.run_id,i.source_id,i.type_code,i.severity,i.issue_code,i.evidence_ref,i.status,i.lock_version,i.quarantine_id,i.onboarding_review_ref,i.resolution_reason,i.created_at,i.resolved_at from ouf_ingestion.runtime_issue i left join ouf_ingestion.ing_run r on r.run_id=i.run_id where i.issue_id=:i and coalesce(r.tenant_id,i.tenant_id)=:t").param("i",id).param("t",actor.tenantId()).query().listOfRows();if(rows.isEmpty())throw new ResponseStatusException(HttpStatus.NOT_FOUND,"ING_ISSUE_NOT_FOUND");return rows.getFirst();}
  public Map<String,Object> explain(UUID id,TrustedAuthorizationContext.Context actor){Map<String,Object> issue=get(id,actor);String code=String.valueOf(issue.get("issue_code"));String action=switch(code){case "ING_SCHEMA_INCOMPATIBLE","ING_SCHEMA_UNKNOWN_VERSION"->"REQUEST_ONBOARDING_REVIEW";case "ING_HANDOFF_BLOCKED"->"INSPECT_HANDOFF_AND_ABORT_RUN";case "ING_RECOVERY_BUDGET_EXHAUSTED"->"RESUME_OR_ABORT_RUN";case "ING_CSV_RETRY_EXHAUSTED"->"WAIT_FOR_AUTOMATIC_RESTART";case "ING_QUARANTINE_ITEM"->"INSPECT_QUARANTINE_AND_REPROCESS";default->"INSPECT_RUN_EVIDENCE";};Map<String,Object> result=new LinkedHashMap<>();result.put("issueId",issue.get("issue_id"));result.put("classification",code);result.put("severity",issue.get("severity"));result.put("status",issue.get("status"));result.put("evidenceRef",issue.get("evidence_ref"));result.put("quarantineId",issue.get("quarantine_id"));result.put("recommendedAction",action);result.put("explanationCode","EXPLAIN_"+code);
    String message=codelistMessage(code);
    if(message!=null){
      result.put("personMessage",message);
      result.put("impactSummary",message);
      result.put("recommendedAction","OPEN".equals(issue.get("status"))?"WAIT_FOR_AUTOMATIC_RESTART":"NONE");
    }
    if("ING_HANDOFF_BLOCKED".equals(code)){
      var blocked=sql.sql("""
        select h.handoff_id,h.attempts,h.delivery_stop_reason,
               case when h.last_error_code ~ '^ING_[A-Z0-9_]{1,76}$' then h.last_error_code else 'ING_HANDOFF_UNCONFIRMED' end cause,
               r.control_version from ouf_ingestion.handoff_outbox h join ouf_ingestion.ing_run r using(run_id)
        where r.tenant_id=:tenant and r.run_id=:r and h.delivery_stop_reason is not null
        order by h.partition_key,h.sequence_no,h.handoff_id limit 1
        """).param("tenant",actor.tenantId()).param("r",issue.get("run_id")).query().listOfRows();
      if(!blocked.isEmpty()){
        var row=blocked.getFirst();result.put("handoffId",row.get("handoff_id"));result.put("deliveryAttempts",row.get("attempts"));
        if("ING_HANDOFF_BUDGET_EXHAUSTED".equals(row.get("delivery_stop_reason")))result.put("recommendedAction","RESUME_OR_ABORT_RUN");
        result.put("deliveryStopReason",row.get("delivery_stop_reason"));result.put("deliveryErrorCode",row.get("cause"));
        result.put("runId",issue.get("run_id"));result.put("expectedVersion",row.get("control_version"));
      }
    }
    if("RESUME_OR_ABORT_RUN".equals(result.get("recommendedAction")) && "OPEN".equals(issue.get("status"))){
      var next=sql.sql("select probe.next_at,probe.unverified from ouf_ingestion.ing_run r cross join lateral (%s) probe where r.run_id=:r and r.tenant_id=:tenant"
          .formatted(RecoveryPredicates.NEXT_PROBE)).param("probeSeconds",probeSeconds,java.sql.Types.BIGINT)
          .param("r",issue.get("run_id")).param("tenant",actor.tenantId()).query().listOfRows();
      if(!next.isEmpty()){
        var probe=next.getFirst();
        if(probe.get("next_at") instanceof java.sql.Timestamp at){
          result.put("recommendedAction","WAIT_FOR_AUTOMATIC_RESTART");result.put("retryAt",at.toInstant().toString());
        }else{
          result.put("recommendedAction",RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION.name());
          result.put("restartsAfterVerification",true);result.put("personMessage",RecoveryAction.notConfirmed(true));
        }
      }
    }
    return result;}
  @Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public IssuePage observationPage(String source,String outcome,int limit,TrustedAuthorizationContext.Context actor){
    if(outcome!=null&&!Set.of("MATCH","COMPATIBLE_ADDITIVE","UNKNOWN_VERSION","INCOMPATIBLE").contains(outcome))
      throw new IllegalArgumentException("ING_SCHEMA_OUTCOME_INVALID");
    return authorizedPage(actor,limit,offset->sql.sql("""
        select o.observation_id,o.run_id,o.source_id,o.type_code,o.schema_checksum,o.outcome,o.expected_schema_version,
          o.observed_schema_version,o.field_names,o.observation_count,o.first_observed_at,o.last_observed_at
        from ouf_ingestion.schema_observation o join ouf_ingestion.ing_run r on r.run_id=o.run_id
        where r.tenant_id=:t and (cast(:s as text) is null or o.source_id=:s) and (cast(:o as text) is null or o.outcome=:o)
        order by o.last_observed_at desc,o.observation_id limit 512 offset :offset
        """).param("t",actor.tenantId()).param("s",source).param("o",outcome).param("offset",offset).query().listOfRows());
  }
  @Transactional public void close(UUID id,String target,String reason,long expectedVersion,TrustedAuthorizationContext.Context actor,String correlation){if(!Set.of("RESOLVED","DISMISSED").contains(target)||reason==null||reason.isBlank()||reason.length()>1000)throw new IllegalArgumentException("ING_ISSUE_RESOLUTION_INVALID");int n=sql.sql("update ouf_ingestion.runtime_issue i set status=:s,resolution_reason=:x,resolution_actor=:a,authorization_decision_ref=:d,resolved_at=transaction_timestamp(),lock_version=lock_version+1 where i.issue_id=:i and coalesce((select r.tenant_id from ouf_ingestion.ing_run r where r.run_id=i.run_id),i.tenant_id)=:t and i.status='OPEN' and i.issue_code not in ('ING_CODELIST_RECOVERY_WAIT','ING_CODELIST_FIRST_LOT_WAIT') and (i.issue_code not in ('ING_HANDOFF_BLOCKED','ING_RECOVERY_BUDGET_EXHAUSTED') or exists(select 1 from ouf_ingestion.ing_run r where r.run_id=i.run_id and r.state in ('FAILED','ABORTED','SUCCEEDED','COMPLETED_WITH_WARNINGS'))) and i.lock_version=:v").param("s",target).param("x",reason).param("a",actor.subject()).param("d",actor.decisionRef()).param("i",id).param("t",actor.tenantId()).param("v",expectedVersion).update();if(n!=1)throw new ResponseStatusException(HttpStatus.CONFLICT,"ING_ISSUE_STATE_CONFLICT");audit("RUNTIME_ISSUE_"+target,actor,id,correlation,Map.of("reason",reason,"expectedVersion",expectedVersion));}
  @Transactional public UUID requestOnboardingReview(UUID id,long expectedVersion,TrustedAuthorizationContext.Context actor,String correlation){Map<String,Object> issue=get(id,actor);if(!"OPEN".equals(issue.get("status"))||number(issue.get("lock_version"))!=expectedVersion)throw new ResponseStatusException(HttpStatus.CONFLICT,"ING_ISSUE_STATE_CONFLICT");UUID request=UUID.randomUUID();String key="ingestion-issue:"+id+":"+expectedVersion;UUID queued=sql.sql("insert into ouf_ingestion.onboarding_review_outbox(request_id,issue_id,idempotency_key,correlation_id) values(:r,:i,:k,:c) on conflict(idempotency_key) do update set correlation_id=onboarding_review_outbox.correlation_id returning request_id").param("r",request).param("i",id).param("k",key).param("c",correlation).query(UUID.class).single();audit("ONBOARDING_REVIEW_QUEUED",actor,id,correlation,Map.of("requestId",queued));return queued;}
  private void audit(String type,TrustedAuthorizationContext.Context a,UUID id,String correlation,Map<String,Object> detail){try{sql.sql("insert into ouf_ingestion.audit_event(event_id,event_type,actor_subject,actor_type,resource_type,resource_id,correlation_id,detail_json,tenant_id,authorization_decision_ref) values(:i,:e,:a,:t,'RUNTIME_ISSUE',:r,:c,cast(:j as jsonb),:n,:d)").param("i",UUID.randomUUID()).param("e",type).param("a",a.subject()).param("t",a.actorType()).param("r",id.toString()).param("c",correlation).param("j",json.writeValueAsString(detail)).param("n",a.tenantId()).param("d",a.decisionRef()).update();}catch(Exception e){throw new IllegalStateException("ING_AUDIT_WRITE_FAILED",e);}}
  private static void validate(String state,String severity){if(state!=null&&!Set.of("OPEN","RESOLVED","DISMISSED").contains(state))throw new IllegalArgumentException("ING_ISSUE_STATE_INVALID");if(severity!=null&&!Set.of("WARNING","ERROR").contains(severity))throw new IllegalArgumentException("ING_ISSUE_SEVERITY_INVALID");}
  private static long number(Object v){return v instanceof Number n?n.longValue():Long.parseLong(String.valueOf(v));}
}
