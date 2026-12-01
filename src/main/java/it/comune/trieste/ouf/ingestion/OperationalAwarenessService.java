package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/** Safe, bounded projection of persisted ingestion operational state for MCP/Gateway consumers. */
@Service
public class OperationalAwarenessService {
  private static final String DEFAULT_HUMAN_DECISION_WINDOW = "PT24H";
  private final JdbcClient sql;
  private final OperationalRecovery recovery;
  private final boolean rowDeliveryEnabled;
  public OperationalAwarenessService(JdbcClient sql){this(sql,DEFAULT_HUMAN_DECISION_WINDOW,false);}
  @Autowired
  public OperationalAwarenessService(JdbcClient sql,
      @Value("${ouf.ingestion.recovery.human-decision-window:" + DEFAULT_HUMAN_DECISION_WINDOW + "}") String humanDecisionWindow,
      @Value("${ouf.ingestion.provenance.row.enabled:false}") boolean rowDeliveryEnabled){
    this.sql=sql;
    this.recovery=new OperationalRecovery(Duration.parse(humanDecisionWindow));
    this.rowDeliveryEnabled=rowDeliveryEnabled;
  }

  public List<Map<String,Object>> status(String source,int limit,TrustedAuthorizationContext.Context actor){
    var rows=sql.sql("""
      with page as materialized (
        select tenant_id,source_ref,publication_id,schedule_state,health_state,consecutive_failures,error_code,
               next_retry_at,circuit_open_until,job_ref,control_version,ouf_ingestion.logical_run_state(run_state) run_state,last_seen_at,correlation_id,
               true project_schedule
        from ouf_ingestion.current_source_status
        where tenant_id=:t and (cast(:s as text) is null or source_ref=:s)
        order by last_seen_at desc nulls last,source_ref limit :n
      )
      """+OperationalRecovery.SELECT+" order by page.last_seen_at desc nulls last,page.source_ref")
      .param("t",actor.tenantId()).param("s",source).param("n",bound(limit,100)).param("rowEnabled",rowDeliveryEnabled).query().listOfRows()
      .stream().map(recovery::project).toList();
    if(source!=null && rows.size()==1){
      var row=rows.getFirst();
      if(row.get("publication_id") instanceof UUID publication){
        var first=timeZero(source,publication,actor);
        if(!first.isEmpty() && Objects.equals(row.get("job_ref"),first.getFirst().get("job_ref")))return first;
      }
      var delta=delta(source,actor);
      if(delta.size()==1){
        var current=delta.getFirst();
        for(String field:List.of("nextAction","nextActor","reasonCode","workflowState","pollAfterSeconds",
            "collection","publicationId","runId","confirmedCheckpointRef","incidentKey","blockCode")){
          if(current.get(field)!=null)row.put(field,current.get(field));
        }
      }
    }
    return rows;
  }

  public List<Map<String,Object>> timeZero(String source,UUID publication,TrustedAuthorizationContext.Context actor){
    return sql.sql("""
      with page as materialized (
        select z.tenant_id,z.source_id source_ref,z.publication_id,z.publication_ref,z.collection,
          z.run_id job_ref,coalesce(ouf_ingestion.logical_run_state(r.state),case when z.receipt_id is null then 'DISABLED' else 'AWAITING_START' end) run_state,
          r.failure_code error_code,z.checkpoint_ref,s.state schedule_state,r.control_version,r.correlation_id,
          coalesce(r.updated_at,s.discovery_verified_at) last_seen_at,
          z.completed_at is not null as time_zero_complete,z.receipt_id is not null as time_zero_confirmed,
          s.publication_id=z.publication_id as current_publication,s.publication_enabled,
          s.activation_blocked,c.block_code,r.state is not null as run_exists,true project_schedule
        from ouf_ingestion.api_time_zero z
        left join ouf_ingestion.ing_run r on r.run_id=z.run_id
        left join ouf_ingestion.ing_schedule s on s.tenant_id=z.tenant_id and s.source_id=z.source_id
        left join ouf_ingestion.api_cursor c on c.tenant_id=z.tenant_id and c.source_id=z.source_id and c.collection=z.collection
        where z.tenant_id=:t and z.source_id=:s and z.publication_id=:p
      )
      """+OperationalRecovery.SELECT)
      .param("t",actor.tenantId()).param("s",source).param("p",publication)
      .param("rowEnabled",rowDeliveryEnabled).query().listOfRows().stream()
      .map(recovery::project).map(OperationalAwarenessService::timeZeroDecision).toList();
  }

  private static Map<String,Object> timeZeroDecision(Map<String,Object> row){
    boolean complete=Boolean.TRUE.equals(row.remove("time_zero_complete"));
    boolean confirmed=Boolean.TRUE.equals(row.remove("time_zero_confirmed"));
    boolean current=Boolean.TRUE.equals(row.remove("current_publication"));
    boolean enabled=Boolean.TRUE.equals(row.remove("publication_enabled"));
    boolean blocked=Boolean.TRUE.equals(row.remove("activation_blocked"));
    boolean started=Boolean.TRUE.equals(row.remove("run_exists"));
    Object block=row.remove("block_code");
    row.put("sourceId",row.get("source_ref"));
    row.put("publicationId",row.get("publication_id"));
    row.put("publicationRef",row.remove("publication_ref"));
    if(row.get("job_ref")!=null)row.put("runId",row.get("job_ref"));
    row.put("confirmedCheckpointRef",row.remove("checkpoint_ref"));
    if(complete){
      row.put("runState","COMPLETED");
      row.put("udpHandoffConfirmed",true);
      decision(row,"CALL_TOOL","SOURCE_API_TIME_ZERO_COMPLETE");
    }else if(!current || confirmed && !enabled){
      decision(row,"BLOCKED",current?"PUBLICATION_NOT_ENABLED":"NEW_PUBLICATION_REQUIRED");
    }else if(!confirmed){
      decision(row,"BLOCKED","SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED");
    }else if("SCHEMA_CHANGED".equals(block)){
      decision(row,"CALL_TOOL","SCHEMA_CHANGED");
    }else if(block!=null || blocked || started && Set.of("PAUSED","FAILED","ABORTED").contains(row.get("run_state"))){
      decision(row,"BLOCKED",block instanceof String code?code:"RUN_REVIEW_REQUIRED");
    }else{
      decision(row,"POLL","SOURCE_API_TIME_ZERO_RUNNING");
    }
    return row;
  }

  public List<Map<String,Object>> delta(String source,TrustedAuthorizationContext.Context actor){
    return sql.sql("""
      select c.source_id source_ref,c.collection,s.publication_id,s.publication_enabled,c.block_code,
        'api-position:'||c.scope_id||'/'||c.confirmed_page "confirmedCheckpointRef",
        n.incident_key "incidentKey", n.payload->>'observedSchemaRef' "observedSchemaRef",
        n.payload->>'frozenCheckpointRef' "frozenCheckpointRef",n.payload->>'configurationHash' "configurationHash",
        n.payload->>'publicationRef' "publicationRef",n.owner_notice_id "noticeId",n.suspended_mode is not null "schemaChangeV4",
        n.payload->>'positionExpiresAt' "positionExpiresAt",n.payload->>'parentVersionId' "parentVersionId",
        n.payload#>>'{unitProfileRef,profileId}' profile_id,
        n.payload#>>'{unitProfileRef,profileVersion}' profile_version,
        n.payload#>>'{unitProfileRef,unitRef}' unit_ref,n.payload#>>'{unitProfileRef,schemaHash}' schema_hash,
        n.payload->>'positionState' "positionState",n.payload->>'gapFromCheckpointRef' "gapFromCheckpointRef",n.resume_page,
        coalesce(n.observation_polls,0) "observationPolls",
        latest.job_ref,ouf_ingestion.logical_run_state(latest.run_state) run_state,p.confirmed_at is not null and not p.has_more definitive
      from ouf_ingestion.api_cursor c
      join ouf_ingestion.ing_schedule s on s.tenant_id=c.tenant_id and s.source_id=c.source_id
      left join ouf_ingestion.current_source_status latest on latest.tenant_id=c.tenant_id and latest.source_ref=c.source_id
      left join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page and p.run_id=latest.job_ref
      left join ouf_ingestion.api_schema_notice n on n.notice_id=c.notice_id
      where c.tenant_id=:t and c.source_id=:s
      order by c.collection limit 100
      """).param("t",actor.tenantId()).param("s",source).query().listOfRows().stream().map(row->{
        Object block=row.remove("block_code");
        boolean enabled=Boolean.TRUE.equals(row.remove("publication_enabled"));
        boolean definitive=Boolean.TRUE.equals(row.remove("definitive"));
        boolean hasNotice=row.remove("resume_page")!=null;
        boolean schemaChangeV4=Boolean.TRUE.equals(row.remove("schemaChangeV4"));
        Object profile=row.remove("profile_id"), version=row.remove("profile_version");
        Object unit=row.remove("unit_ref"), hash=row.remove("schema_hash");
        if(profile!=null && version instanceof String v && v.matches("[0-9]{1,9}") && unit!=null && hash!=null)
          row.put("unitProfileRef",Map.of("profileId",profile,"profileVersion",Integer.parseInt(v),"unitRef",unit,"schemaHash",hash));
        Object state=row.get("run_state");
        row.put("sourceId",row.get("source_ref"));
        row.put("publicationId",row.get("publication_id"));
        if(row.get("job_ref")!=null)row.put("runId",row.get("job_ref"));
        if(!enabled){
          decision(row,"BLOCKED","PUBLICATION_NOT_ENABLED");
        }else if("SCHEMA_CHANGED".equals(block)){
          row.put("blockCode",block);
          decision(row,"CALL_TOOL","NEW_PUBLICATION_REQUIRED");
          if(schemaChangeV4)row.put("workflowState","SCHEMA_CHANGED");
        }else if(block instanceof String code){
          row.put("blockCode",code);
          decision(row,"BLOCKED",schemaChangeV4 && "SOURCE_EPOCH_CHANGED".equals(code)?"POSITION_LOST":code);
        }else if(schemaChangeV4){
          decision(row,"POLL","SOURCE_API_DELTA_RUNNING");
          row.put("workflowState","RESUME_RUNNING");
        }else if(!hasNotice && definitive && ("SUCCEEDED".equals(state)||"COMPLETED_WITH_WARNINGS".equals(state))){
          decision(row,"DONE","SOURCE_API_DELTA_COMPLETE");
        }else if("PAUSED".equals(state)||"FAILED".equals(state)||"ABORTED".equals(state)){
          decision(row,"BLOCKED","RUN_REVIEW_REQUIRED");
        }else{
          decision(row,"POLL","SOURCE_API_DELTA_RUNNING");
        }
        return row;
      }).toList();
  }

  private static void decision(Map<String,Object> row,String action,String reason){
    row.put("workflowState",reason);
    row.put("reasonCode",reason);
    row.put("nextAction",action);
    if("BLOCKED".equals(action))row.put("nextActor","HUMAN_THS");
    if("POLL".equals(action))row.put("pollAfterSeconds",5);
  }

  public List<Map<String,Object>> history(String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    return sql.sql("""
      with page as materialized (
        select history.*, is_current_publication project_schedule from (
          select r.tenant_id,r.run_id job_ref,r.source_id source_ref,r.publication_id,ouf_ingestion.logical_run_state(r.state) run_state,r.failure_code error_code,
            r.correlation_id,r.created_at first_seen_at,r.updated_at last_seen_at,
            r.publication_id is not null and r.publication_id is not distinct from s.publication_id is_current_publication
          from ouf_ingestion.ing_run r left join ouf_ingestion.ing_schedule s
            on s.tenant_id=r.tenant_id and s.source_id=r.source_id
          where r.tenant_id=:t and (cast(:s as text) is null or r.source_id=:s)
          union all
          select tenant_id,job_ref,source_ref,publication_id,run_state,error_code,correlation_id,null,last_seen_at,true
          from ouf_ingestion.current_source_status where tenant_id=:t and job_ref is null
            and publication_id is not null and (cast(:s as text) is null or source_ref=:s)
        ) history where (cast(:since as timestamptz) is null or last_seen_at>=:since)
        order by is_current_publication desc,last_seen_at desc,source_ref,job_ref desc limit :n
      )
      """+OperationalRecovery.SELECT+" order by page.is_current_publication desc,page.last_seen_at desc,page.source_ref,page.job_ref desc")
      .param("t",actor.tenantId()).param("s",source).param("since",since).param("n",bound(limit,200)).param("rowEnabled",rowDeliveryEnabled).query().listOfRows()
      .stream().map(recovery::project).toList();
  }

  public List<Map<String,Object>> incidents(String state,String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    if(state!=null&&!Set.of("OPEN","RECOVERING","RESOLVED").contains(state))throw new IllegalArgumentException("ING_OPERATIONAL_STATE_INVALID");
    return sql.sql("select i.issue_id as incident_id,'INGESTION' as module,i.issue_code as event_type,case when i.status='OPEN' then 'OPEN' else 'RESOLVED' end as lifecycle_state,case when i.severity='ERROR' then 'ERROR' else 'WARNING' end as severity,i.created_at as first_seen_at,i.last_updated_at as last_seen_at,i.resolved_at,i.run_id as job_ref,i.source_id as source_ref,i.issue_code as error_code,r.correlation_id,case when i.status='OPEN' then true else false end as action_required,i.evidence_ref,concat('Ingestion ',lower(i.status),' issue ',i.issue_code) as impact_summary,concat(i.source_id,':',i.issue_code) as dedup_key,'TENANT_OPERATIONAL' as visibility_class from ouf_ingestion.runtime_issue i join ouf_ingestion.ing_run r on r.run_id=i.run_id where r.tenant_id=:t and (cast(:s as text) is null or i.source_id=:s) and (cast(:since as timestamptz) is null or i.last_updated_at>=:since) and (cast(:st as text) is null or (case when i.status='OPEN' then 'OPEN' else 'RESOLVED' end)=:st) order by case when i.status='OPEN' then 0 else 1 end,case when i.severity='ERROR' then 2 else 1 end desc,i.last_updated_at desc,i.issue_id asc limit :n")
      .param("t",actor.tenantId()).param("s",source).param("since",since).param("st",state).param("n",bound(limit,100)).query().listOfRows();
  }

  public Map<String,Object> summary(String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    var result=envelope("operations.status.read",incidents(null,source,since,limit,actor),actor);
    @SuppressWarnings("unchecked") var items=(List<Map<String,Object>>)result.get("items");long open=items.stream().filter(x->"OPEN".equals(x.get("lifecycle_state"))).count();
    var out=new LinkedHashMap<>(result);out.put("module","INGESTION");boolean partial=Boolean.TRUE.equals(out.get("partial"));boolean degraded=open>0;
    boolean unknownState=false;
    if(!partial && !degraded){
      var unhealthy=sql.sql("""
        select source_ref,job_ref,degraded,unknown_run_state,unknown_schedule_state from (
          select source_ref,job_ref,
            (health_state in ('DEGRADED','PAUSED') or run_state in ('RETRY_WAIT','BLOCKED','PAUSED')) degraded,
            job_ref is not null and ouf_ingestion.logical_run_state(run_state) not in (:knownRunStates) unknown_run_state,
            schedule_state is not null and schedule_state not in (:knownScheduleStates) unknown_schedule_state
          from ouf_ingestion.current_source_status
          where tenant_id=:t and (cast(:s as text) is null or source_ref=:s)
        ) status
        where degraded or unknown_run_state or unknown_schedule_state
        order by degraded desc,source_ref limit 1
        """).param("t",actor.tenantId()).param("s",source).param("knownRunStates",RunStateProjection.STATUS_STATES)
        .param("knownScheduleStates",OperationalRecovery.KNOWN_SCHEDULE_STATES)
        .query().listOfRows();
      if(!unhealthy.isEmpty()){
        var row=unhealthy.getFirst();
        if(visible("operations.status.read",row,actor)){
          boolean unknownRunState=Boolean.TRUE.equals(row.get("unknown_run_state"));
          unknownState=unknownRunState || Boolean.TRUE.equals(row.get("unknown_schedule_state"));
          degraded=Boolean.TRUE.equals(row.get("degraded"));
          if(unknownRunState)RunStateProjection.warnUnknown(row.get("job_ref"));
        }else{partial=true;out.put("partial",true);out.put("authorization","REDACTED");}
      }
    }
    out.put("status",partial?"UNKNOWN":degraded?"DEGRADED":unknownState?"UNKNOWN":"HEALTHY");out.put("openIncidents",open);return out;
  }
  public Map<String,Object> envelope(String capability,List<Map<String,Object>> rows,TrustedAuthorizationContext.Context actor){
    var visible=new ArrayList<Map<String,Object>>();boolean partial=false;
    for(var row:rows){if(!visible(capability,row,actor)){partial=true;continue;}var safe=new LinkedHashMap<>(row);safe.remove("evidence_ref");safe.put("visibility_class","TENANT_OPERATIONAL");safe.put("authorization_decision_ref",actor.decisionRef()+":"+capability);visible.add(safe);}
    // An empty result must still be authorized for the requested operational collection.
    if(rows.isEmpty()&&!visible(capability,Map.of(),actor))partial=true;
    return Map.of("items",visible,"partial",partial,"authorization",partial?"REDACTED":"AUTHORIZED");
  }
  public void requireVisible(String capability,Map<String,Object> row,TrustedAuthorizationContext.Context actor){if(!visible(capability,row,actor))throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.FORBIDDEN,"ING_OPERATIONAL_NOT_AUTHORIZED");}
  private boolean visible(String capability,Map<String,Object> row,TrustedAuthorizationContext.Context actor){
    if(actor.owner()==null)return false;
    var attributes=new HashMap<String,String>();attributes.put("module","INGESTION");attributes.put("detailLevel","TENANT_OPERATIONAL");
    Object source=row.getOrDefault("source_ref",row.get("source_id")),job=row.getOrDefault("job_ref",row.get("run_id"));
    if(source!=null)attributes.put("sourceRef",source.toString());if(job!=null)attributes.put("jobRef",job.toString());
    Object id=row.getOrDefault("incident_id",row.getOrDefault("issue_id",job));
    var decision=actor.owner().decide(capability,new it.comune.trieste.ouf.authorization.ResourceContext("operational",id==null?null:id.toString(),actor.tenantId(),null,attributes));
    return decision.allowed()&&"TENANT_OPERATIONAL".equals(decision.permittedDetailLevel());
  }

  private static int bound(int value,int max){return Math.max(1,Math.min(value,max));}
}
