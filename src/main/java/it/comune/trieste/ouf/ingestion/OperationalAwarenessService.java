package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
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
  private final Long probeSeconds;
  @Autowired private org.springframework.beans.factory.ObjectProvider<MappingInstallation> installations;
  public OperationalAwarenessService(JdbcClient sql){this(sql,DEFAULT_HUMAN_DECISION_WINDOW,false,false,"PT15M");}
  @Autowired
  public OperationalAwarenessService(JdbcClient sql,
      @Value("${ouf.ingestion.recovery.human-decision-window:" + DEFAULT_HUMAN_DECISION_WINDOW + "}") String humanDecisionWindow,
      @Value("${ouf.ingestion.provenance.row.enabled:false}") boolean rowDeliveryEnabled,
      @Value("${ouf.ingestion.activation.enabled:false}") boolean probing,
      @Value("${ouf.ingestion.recovery.probe-interval:PT15M}") String probeInterval){
    this.sql=sql;
    this.recovery=new OperationalRecovery(Duration.parse(humanDecisionWindow));
    this.rowDeliveryEnabled=rowDeliveryEnabled;
    this.probeSeconds=OperationalRecovery.probeSeconds(probing,probeInterval);
  }

  @org.springframework.transaction.annotation.Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public List<Map<String,Object>> status(String source,int limit,TrustedAuthorizationContext.Context actor){
    if(source!=null){
      var view=periodic(source,null,false,false,actor);
      if(view.isPresent())return view.get();
      var waits=periodicWaits(source,null,false,1,actor);
      if(!waits.isEmpty())return waits;
    }
    int size=bound(limit,101);
    var rows=new ArrayList<Map<String,Object>>();
    if(source==null)fill(rows,size,actor,(offset,n)->periodicWaits(null,null,false,n,actor,offset));
    fill(rows,size,actor,(offset,n)->sql.sql("""
      with page as materialized (
        select tenant_id,source_ref,publication_id,schedule_state,health_state,consecutive_failures,error_code,
               next_retry_at,circuit_open_until,job_ref,control_version,ouf_ingestion.logical_run_state(run_state) run_state,last_seen_at,correlation_id,
               true project_schedule
        from ouf_ingestion.current_source_status current_status
        where tenant_id=:t and (cast(:s as text) is null or source_ref=:s)
          and not exists(select 1 from ouf_ingestion.ing_schedule sched where sched.tenant_id=current_status.tenant_id
            and sched.source_id=current_status.source_ref and sched.periodic_owned)
        order by last_seen_at desc nulls last,source_ref limit :n offset :offset
      )
      """+OperationalRecovery.SELECT+" order by page.last_seen_at desc nulls last,page.source_ref")
      .param("t",actor.tenantId()).param("s",source).param("n",n).param("offset",offset).param("rowEnabled",rowDeliveryEnabled).param("probeSeconds",probeSeconds,java.sql.Types.BIGINT).query().listOfRows()
      .stream().map(recovery::project).toList());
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

  private interface Batch {List<Map<String,Object>> read(long offset,int size);}

  // Keep the precedence of the two status producers. Only visible rows
  // consume the shared budget, including the extra row used for lookahead.
  private static void fill(List<Map<String,Object>> target,int size,TrustedAuthorizationContext.Context actor,Batch batch){
    long offset=0;
    while(target.size()<size){
      int n=offset==0?size-target.size():512;
      var rows=batch.read(offset,n);
      for(var row:rows){
        if(actor.owner()!=null && !visible("ingestion.operations.read",row,actor))continue;
        target.add(row);
        if(target.size()==size)return;
      }
      if(rows.size()<n)return;
      offset+=rows.size();
    }
  }

  // A reserved publication never falls back to a position from the legacy status view.
  private Optional<List<Map<String,Object>>> periodic(String source,UUID publication,boolean initial,boolean delta,
      TrustedAuthorizationContext.Context actor){
    var selected=sql.sql("""
        select s.source_id source_ref,s.publication_id,z.publication_ref,z.collection,
          pr.preflight_json::text proof,l.run_id job_ref,r.state run_state,l.sequence_no,l.request_hash,
          c.block_code,s.periodic_block_code,s.activation_blocked,
          s.publication_enabled and s.periodic_verified_until>clock_timestamp() and not pr.observed_disabled
            and s.discovery_verified_at>clock_timestamp()-interval '5 minutes'
            and pr.observed_sequence=s.publication_sequence and pr.checked_at is not null
            and pr.conflict_hash is null and pr.verification_block_code is null as permitted,
          h.checkpoint_json->>'page' as page,h.checkpoint_json->>'head' as head,l.scope_id,
          l.reconciled_at is not null and l.outcome_hash=h.checkpoint_json#>>'{head,outcomeHash}'
            and h.checkpoint_json#>>'{head,ingestionRunId}'=l.run_id::text
            and h.checkpoint_json#>>'{head,lotId}'=l.lot_id::text
            and h.checkpoint_json->>'scopeId'=l.scope_id::text and r.state='SUCCEEDED'
            and x.state='COMPLETE' and x.applied_page::text=h.checkpoint_json->>'page'
            and p.confirmed_at is not null and not p.has_more and not p.cancelled
            and case when l.sequence_no=1 then z.run_id=l.run_id and z.completed_at is not null
              and l.receipt_ack_at is not null and z.checkpoint_ref='api-position:'||l.scope_id||'/'||p.page_no
              else c.confirmed_page=p.page_no and c.last_page=p.page_no and c.snapshot_generation=l.snapshot_generation
            end as confirmed
        from ouf_ingestion.ing_schedule s
        left join ouf_ingestion.periodic_reservation pr on pr.tenant_id=s.tenant_id and pr.source_id=s.source_id
          and pr.checksum=s.publication_checksum and pr.observed_publication=s.publication_id
        left join ouf_ingestion.api_time_zero z on z.tenant_id=s.tenant_id and z.source_id=s.source_id
          and z.publication_id=s.publication_id and z.periodic_t0 is not null
        left join lateral (select * from ouf_ingestion.periodic_slot slot where slot.schedule_id=s.schedule_id
          and (not :initial or slot.run_id=z.run_id) and (not :delta or slot.sequence_no>1)
          order by slot.due_at desc limit 1) l on true
        left join ouf_ingestion.ing_run r on r.run_id=l.run_id and r.publication_id=s.publication_id
        left join ouf_ingestion.checkpoint_history h on h.run_id=l.run_id and h.partition_key=l.partition_key
          and h.sequence_no=l.sequence_no
        left join ouf_ingestion.api_cursor c on c.scope_id=l.scope_id and c.collection=z.collection
        left join ouf_ingestion.api_snapshot x on x.scope_id=c.scope_id and x.generation=l.snapshot_generation
        left join ouf_ingestion.api_page p on p.scope_id=x.scope_id and p.run_id=l.run_id and p.page_no=x.applied_page
        where s.tenant_id=:tenant and s.source_id=:source and s.periodic_owned
        """).param("tenant",actor.tenantId()).param("source",source).param("initial",initial).param("delta",delta)
        .query().listOfRows();
    if(selected.isEmpty())return Optional.empty();
    var row=selected.getFirst();
    var installation=installations==null?null:installations.getIfAvailable();
    if(selected.size()!=1 || installation==null || !Boolean.TRUE.equals(row.get("permitted"))
        || publication!=null && !publication.equals(row.get("publication_id")) || row.get("publication_ref")==null)
      return Optional.of(selected.size()!=1 || Boolean.TRUE.equals(row.get("permitted"))?List.of()
        :periodicWaits(source,publication,delta,1,actor));
    try{
      var p=PeriodicPreflight.parseWire(((String)row.get("proof")).getBytes(java.nio.charset.StandardCharsets.UTF_8),
          installation.exchangesEnabled());
      LotJson.require(p.hash().equals(installation.periodicProof(p.scope()).hash())
          && source.equals(LotJson.str(p.scope(),"sourceId"))
          && row.get("publication_ref").equals(LotJson.str(p.scope(),"bundleRef")));
      var journal=installation.journal;
      boolean active=journal.control(p.scope(),s->s.has("activeLot"));
      if(active){
        var grant=installation.authority.valid(p.scope());
        var lot=grant.required("lot");
        applyReading(row,lot,journal);
      }else LotJson.require(row.get("job_ref")==null || "PREFLIGHT".equals(row.get("run_state")));
      if(row.get("request_hash") instanceof String hash){
        for(String stage:List.of("periodic-start","periodic-close")){
          var job=journal.control(LotJson.arr().add(stage).add(hash),s->s.deepCopy());
          periodicJob(row,stage,job);
        }
      }
      installation.authority.preventive(p);
      var decision=periodicDecision(row,delta);
      // The next slot may be waiting. A completed or stopped answer keeps its own meaning.
      if("POLL".equals(decision.get("nextAction")) && !decision.containsKey("waitOperation"))
        periodicWaits(source,publication,delta,1,actor).stream()
        .filter(wait->wait.get("retryAt")!=null).findFirst().ifPresent(wait->{
          for(String field:List.of("recoveryAction","retryAt","error_code","waitOperation","waitAttempts","waitSince","personMessage"))
            if(wait.get(field)!=null)decision.put(field,wait.get(field));
        });
      return Optional.of(List.of(decision));
    }catch(RuntimeException denied){return Optional.of(List.of());}
  }

  /**
   * What each periodic source is waiting for, from its durable counters and from the first failure. It never carries a
   * position: an unverified publication shows only its reason and its next attempt, or that a person must look at it.
   */
  private List<Map<String,Object>> periodicWaits(String source,UUID publication,boolean delta,int limit,
      TrustedAuthorizationContext.Context actor){
    return periodicWaits(source,publication,delta,limit,actor,0);
  }
  private List<Map<String,Object>> periodicWaits(String source,UUID publication,boolean delta,int limit,
      TrustedAuthorizationContext.Context actor,long offset){
    return sql.sql("""
        with latest as (
          select distinct on (tenant_id,source_id) * from ouf_ingestion.periodic_reservation
          where tenant_id=:tenant and (cast(:source as text) is null or source_id=:source)
            and csv_partition is null and observed_publication is not null
          order by tenant_id,source_id,observed_sequence desc
        ), wait as (
          select pr.source_id source_ref,pr.observed_publication publication_id,pr.tenant_id,pr.source_id,pr.checksum,
            pr.preflight_json#>>'{scope,bundleRef}' publication_ref,z.collection,z.completed_at is null as first,
            case when pr.conflict_hash is not null then 'ING_PERIODIC_PREFLIGHT_CONFLICT'
              when pr.verification_block_code !~ :reopened then pr.verification_block_code
              when s.periodic_block_code !~ :reopened then s.periodic_block_code end stop_code,
            case when pr.checked_at is null then 'PREFLIGHT' when pr.expires_at<=clock_timestamp() then 'ATTESTATION'
              when pr.verification_retry_at is not null or pr.verification_block_code is not null then 'VERIFICATION'
              when s.periodic_attempts>0 and s.periodic_retry_at is not null or s.periodic_block_code is not null then 'SLOT'
              end operation,
            greatest(pr.verification_retry_at,pr.verification_until) verification_at,s.periodic_retry_at slot_at,
            pr.verification_attempts,pr.verification_started_at,s.periodic_attempts,s.periodic_started_at
          from latest pr
          left join ouf_ingestion.ing_schedule s on s.tenant_id=pr.tenant_id and s.source_id=pr.source_id
            and s.publication_id=pr.observed_publication and s.periodic_owned
          left join ouf_ingestion.api_time_zero z on z.tenant_id=pr.tenant_id and z.source_id=pr.source_id
            and z.publication_id=pr.observed_publication and z.periodic_t0 is not null
          where not pr.observed_disabled and s.state is distinct from 'DISABLED'
            and (cast(:publication as uuid) is null or pr.observed_publication=:publication)
        )
        select wait.source_ref,wait.publication_id,wait.publication_ref,wait.collection,wait.first,wait.stop_code,wait.operation,
          case wait.operation when 'VERIFICATION' then wait.verification_at when 'SLOT' then wait.slot_at end retry_at,
          case wait.operation when 'VERIFICATION' then wait.verification_attempts when 'SLOT' then wait.periodic_attempts end attempts,
          case wait.operation when 'VERIFICATION' then wait.verification_started_at when 'SLOT' then wait.periodic_started_at end since,
          (select e.error_code from ouf_ingestion.operational_event e where e.correlation_id=%swait.checksum
            and e.event_type='PERIODIC_RETRY_WAIT' and e.detail_json->>'operation'=wait.operation
            order by e.occurred_at desc,e.event_id desc limit 1) error_code
        from wait where wait.stop_code is not null or wait.operation is not null
        order by retry_at nulls last,wait.source_ref limit :n offset :offset
        """.formatted(PeriodicScheduleRepository.WAIT_KEY)).param("tenant",actor.tenantId()).param("source",source)
        .param("publication",publication,java.sql.Types.OTHER).param("n",limit).param("offset",offset)
        .param("reopened","("+PeriodicReservationRepository.RETRYABLE_BLOCK+")|^ING_PERIODIC_(VERIFICATION|SLOT)_EXHAUSTED$")
        .query().listOfRows().stream().map(row->periodicWait(row,delta)).toList();
  }

  private static Map<String,Object> periodicWait(Map<String,Object> row,boolean delta){
    var result=new LinkedHashMap<String,Object>();
    for(String name:List.of("source_ref","publication_id","collection"))if(row.get(name)!=null)result.put(name,row.get(name));
    result.put("sourceId",row.get("source_ref"));
    result.put("publicationId",row.get("publication_id"));
    if(row.get("publication_ref")!=null)result.put("publicationRef",row.get("publication_ref"));
    for(String fact:List.of("positionConfirmed","udpHandoffConfirmed","definitive"))result.put(fact,false);
    String stage=row.get("stop_code")!=null?"BLOCKED":"AWAITING_START";
    result.put("run_state",stage);
    result.put("runState",stage);
    if(row.get("stop_code")!=null){
      result.put("error_code",row.get("stop_code"));
      result.put("recoveryAction",RecoveryAction.NEW_PUBLICATION_REQUIRED.name());
      decision(result,"BLOCKED",String.valueOf(row.get("stop_code")));
      return result;
    }
    String operation=(String)row.get("operation");
    boolean timed=row.get("retry_at")!=null;
    result.put("waitOperation",operation);
    result.put("error_code",timed && row.get("error_code")!=null?row.get("error_code"):"ING_PERIODIC_"+operation+"_PENDING");
    if(row.get("attempts")!=null)result.put("waitAttempts",row.get("attempts"));
    if(row.get("since") instanceof java.sql.Timestamp since)result.put("waitSince",since.toInstant().toString());
    // Without a time of ours, the next move belongs to the owner that renews the evidence.
    result.put("recoveryAction",(timed?RecoveryAction.AUTOMATIC_RETRY:RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION).name());
    if(row.get("retry_at") instanceof java.sql.Timestamp at)result.put("retryAt",at.toInstant().toString());
    if(RecoveryAction.refused(result.get("error_code")))result.put("personMessage",RecoveryAction.NOT_AUTHORIZED);
    decision(result,"POLL",!delta && Boolean.TRUE.equals(row.get("first"))?"SOURCE_API_TIME_ZERO_RUNNING":"SOURCE_API_DELTA_RUNNING");
    return result;
  }

  static void applyReading(Map<String,Object> row,JsonNode lot,LotJournal journal){
    var current=journal.read(LotJournal.partition(lot));
    LotJson.require(!current.has("revoked"));
    if(Boolean.TRUE.equals(row.get("confirmed")) && !PeriodicAssent.id(lot,"ingestionRunId").equals(row.get("job_ref"))){
      var head=LotJson.parse(((String)row.get("head")).getBytes(java.nio.charset.StandardCharsets.UTF_8));
      LotJson.require(lot.required("scope").equals(head.required("scope"))
          && lot.required("partitionKey").equals(head.required("partitionKey"))
          && PeriodicAssent.id(head,"ingestionRunId").equals(row.get("job_ref"))
          && LotFeed.position(head.required("sequenceNo"))==((Number)row.get("sequence_no")).longValue());
      var archived=journal.promoted(head);
      var prior=archived.required("lot");
      var outcome=archived.required("outcome");
      String hash=LotJson.str(outcome,"outcomeHash");
      LotJson.require(archived.path("finished").asBoolean() && !archived.has("revoked")
          && archived.path("periodic").asBoolean() && PeriodicAssent.id(archived,"scopeId").equals(row.get("scope_id"))
          && prior.equals(outcome.required("lot")) && "COMPLETE".equals(LotJson.str(outcome,"status"))
          && hash.equals(LotJson.h(LotJson.without(outcome,"outcomeHash")))
          && PeriodicAssent.result(prior,hash).equals(head));
      applyJournal(row,prior,archived);
      return;
    }
    applyJournal(row,lot,current);
  }

  static void applyJournal(Map<String,Object> row,JsonNode lot,JsonNode current){
    if(!lot.equals(current.path("lot")) || !PeriodicAssent.id(lot,"ingestionRunId").equals(row.get("job_ref")))return;
    if(current.has("readCount"))row.put("rowCounts",LotRows.count(current));
    long unknown=current.at("/interrupted/unknownCounts").asLong()+(current.at("/incoming/position/unknownCount").asBoolean()?1:0);
    if(unknown>0)row.put("unknownPageCounts",unknown);
    if(current.has("uncertainDelete"))row.put("personMessage",explain("UNCERTAIN_DELETE",false));
    if(current.has("outcome")){
      LotJson.require(lot.equals(current.at("/outcome/lot")));
      var held=current.at("/outcome/heldRows");
      if(held.isObject()){
        long rows=LotFeed.position(held.required("rows")),unknownIds=LotFeed.position(held.required("withoutId"));
        LotJson.require(unknownIds<=rows);
        row.put("quarantinedRows",rows);
        row.put("unidentifiedRows",unknownIds);
      }
      if("BLOCKED".equals(current.at("/outcome/status").textValue()))
        row.put("periodic_block_code",current.at("/outcome/blocks/0/code").asText("QUALITY_FAILED"));
    }
    current.path("jobs").fields().forEachRemaining(e->periodicJob(row,e.getKey(),e.getValue()));
    if(current.has("reconciliationRequired"))row.put("periodic_block_code","JOURNAL_MISMATCH");
    if(current.path("revoked").asBoolean())row.put("periodic_block_code","ING_PERIODIC_RUN_REVOKED");
  }

  private static void periodicJob(Map<String,Object> row,String operation,JsonNode job){
    if(job.has("receipt") || job.has("done") || !job.has("reason") && !job.has("stop"))return;
    if(!operation.matches("periodic-start|periodic-close|verify|read|prepare|measure|udp|onboarding|feed|checkpoint|item-[0-9]+"))return;
    String reason=job.path("reason").asText("INTERNAL");
    var detail=job.has("stop")?reason:job.path("detail").asText(reason);
    String stage=operation.startsWith("item-")?"HANDOFF":operation.replace("periodic-","").toUpperCase(Locale.ROOT);
    String code="ING_PERIODIC_"+stage+"_"+detail;
    if(job.has("stop"))row.put("periodic_block_code",code);
    else if(row.containsKey("waitOperation") && (!job.has("alert") || row.containsKey("incidentKey")))return;
    row.put("waitOperation",operation);
    row.put("waitAttempts",job.path("attempts").asLong()+job.path("cumulative").asLong());
    row.put("error_code",code);
    if(job.has("since"))row.put("waitSince",java.time.Instant.ofEpochSecond(job.path("since").asLong()).toString());
    if(job.has("alert"))row.put("incidentKey","periodic:"+row.get("job_ref"));
    if(!job.has("stop")){
      long due=Math.max(job.path("due").asLong(),Math.max(job.path("notBefore").asLong(),job.path("probeAfter").asLong()));
      row.put("retryAt",java.time.Instant.ofEpochSecond(Math.min(java.time.Instant.MAX.getEpochSecond(),due)).toString());
      row.put("recoveryAction",RecoveryAction.AUTOMATIC_RETRY.name());
      row.put("personMessage",explain(detail,true));
    }else{
      row.remove("retryAt");
      row.remove("recoveryAction");
    }
  }

  private static String explain(String reason,boolean waiting){
    String message=switch(reason){
      case "JOURNAL_MISMATCH" -> "Il giornale non coincide con le prove del lotto.";
      case "PAGE_COUNT_MISMATCH" -> "Il numero di righe ricevute è diverso da quello dichiarato.";
      case "UNCERTAIN_DELETE" -> "Ritiro incerto. La riga è in quarantena e richiede una verifica.";
      case "SOURCE_SCHEMA_CHANGED" -> "La struttura della risposta non coincide con quella approvata.";
      case "CURSOR_EXPIRED","SNAPSHOT_CHANGED","SNAPSHOT_REUSED" -> "La posizione di lettura non è più valida.";
      case "UNREADABLE_PAGE" -> "La risposta della fonte è illeggibile.";
      case "ALL_ROWS_UNCERTAIN_DELETE" -> "Nessun ritiro è verificabile. Conserviamo le ultime versioni valide.";
      case "DATABASE" -> "La base dati non risponde.";
      case "ACCESS","TOKEN" -> "Il servizio non può ancora verificare il permesso.";
      case "PENDING" -> "Manca ancora una conferma.";
      default -> {
        if(reason.startsWith("ALL_ROWS_"))yield "Tutte le righe della pagina presentano lo stesso errore.";
        if(reason.endsWith("_REVOKED") || reason.endsWith("_EXPIRED"))yield "L’autorizzazione è terminata.";
        if(reason.startsWith("ING_PERIODIC_START_"))yield "Non è stato possibile confermare l’apertura del lotto.";
        if(reason.startsWith("ING_PERIODIC_CLOSE_"))yield "Non è stato possibile confermare la chiusura del lotto.";
        yield waiting?"Un servizio collegato non risponde.":"Le prove del lotto non consentono di confermare la pubblicazione.";
      }
    };
    return waiting?message+" Il controllo riprenderà automaticamente.":message;
  }

  static Map<String,Object> periodicDecision(Map<String,Object> row,boolean delta){
    var result=new LinkedHashMap<String,Object>();
    for(String name:List.of("source_ref","publication_id","collection","job_ref","run_state","rowCounts","unknownPageCounts","waitOperation",
        "waitAttempts","waitSince","retryAt","incidentKey","error_code","personMessage","recoveryAction"))
      if(row.get(name)!=null)result.put(name,row.get(name));
    result.put("sourceId",row.get("source_ref"));
    result.put("publicationId",row.get("publication_id"));
    result.put("publicationRef",row.get("publication_ref"));
    if(row.get("job_ref")!=null)result.put("runId",row.get("job_ref"));
    boolean first=!delta && (row.get("sequence_no")==null || ((Number)row.get("sequence_no")).longValue()==1);
    boolean blocked=Boolean.TRUE.equals(row.get("activation_blocked")) || row.get("periodic_block_code")!=null
        || row.get("block_code")!=null || Set.of("PAUSED","FAILED","ABORTED","BLOCKED").contains(String.valueOf(row.get("run_state")));
    boolean complete=!blocked && result.containsKey("runId") && Boolean.TRUE.equals(row.get("confirmed"))
        && "SUCCEEDED".equals(row.get("run_state")) && row.get("scope_id")!=null && row.get("page")!=null;
    result.put("positionConfirmed",complete);
    result.put("udpHandoffConfirmed",complete);
    result.put("definitive",complete);
    if(complete){
      result.put("confirmedCheckpointRef","api-position:"+row.get("scope_id")+"/"+row.get("page"));
      for(String field:List.of("quarantinedRows","unidentifiedRows"))
        if(row.get(field) instanceof Long count && count>=0)result.put(field,count);
    }
    if(blocked){
      String reason=row.get("block_code") instanceof String code?code:
          row.get("periodic_block_code") instanceof String periodic?periodic:"ING_PERIODIC_RUN_BLOCKED";
      result.put("personMessage",explain(reason,false));
      decision(result,"BLOCKED",reason);
    }
    else decision(result,complete?(first?"CALL_TOOL":"DONE"):"POLL",
        (first?"SOURCE_API_TIME_ZERO_":"SOURCE_API_DELTA_")+(complete?"COMPLETE":"RUNNING"));
    return result;
  }

  public List<Map<String,Object>> timeZero(String source,UUID publication,TrustedAuthorizationContext.Context actor){
    var view=periodic(source,publication,true,false,actor);
    if(view.isPresent())return view.get();
    var waits=periodicWaits(source,publication,false,1,actor);
    if(!waits.isEmpty())return waits;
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
        where z.tenant_id=:t and z.source_id=:s and z.publication_id=:p and z.periodic_t0 is null
      )
      """+OperationalRecovery.SELECT)
      .param("t",actor.tenantId()).param("s",source).param("p",publication)
      .param("rowEnabled",rowDeliveryEnabled).param("probeSeconds",probeSeconds,java.sql.Types.BIGINT).query().listOfRows().stream()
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
    }else if(block==null && (row.get("optionalDecision")!=null || row.get("restartsAfterVerification")!=null && "PAUSED".equals(row.get("run_state")))){
      decision(row,"POLL","SOURCE_API_TIME_ZERO_RUNNING"); // Paused by an outage: the probe restarts it.
    }else if(block!=null || blocked || started && Set.of("PAUSED","FAILED","ABORTED").contains(row.get("run_state"))){
      decision(row,"BLOCKED",block instanceof String code?code:"RUN_REVIEW_REQUIRED");
    }else{
      decision(row,"POLL","SOURCE_API_TIME_ZERO_RUNNING");
    }
    return row;
  }

  public List<Map<String,Object>> delta(String source,TrustedAuthorizationContext.Context actor){
    var view=periodic(source,null,false,true,actor);
    if(view.isPresent())return view.get();
    var waits=periodicWaits(source,null,true,1,actor);
    if(!waits.isEmpty())return waits;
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
        latest.job_ref,ouf_ingestion.logical_run_state(latest.run_state) run_state,p.confirmed_at is not null and not p.has_more definitive,
        probe.next_at probe_at,probe.unverified
      from ouf_ingestion.api_cursor c
      join ouf_ingestion.ing_schedule s on s.tenant_id=c.tenant_id and s.source_id=c.source_id
      left join ouf_ingestion.current_source_status latest on latest.tenant_id=c.tenant_id and latest.source_ref=c.source_id
      left join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page and p.run_id=latest.job_ref
      left join ouf_ingestion.api_schema_notice n on n.notice_id=c.notice_id
      left join ouf_ingestion.ing_run r on r.run_id=latest.job_ref and r.tenant_id=c.tenant_id
      left join lateral (%s) probe on true
      where c.tenant_id=:t and c.source_id=:s and not s.periodic_owned
      order by c.collection limit 100
      """.formatted(RecoveryPredicates.NEXT_PROBE)).param("probeSeconds",probeSeconds,java.sql.Types.BIGINT).param("t",actor.tenantId()).param("s",source).query().listOfRows().stream().map(row->{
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
        Object probe=row.remove("probe_at");
        boolean unverified=Boolean.TRUE.equals(row.remove("unverified"));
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
        }else if("PAUSED".equals(state) && probe instanceof java.sql.Timestamp at){
          row.put("recoveryAction",RecoveryAction.AUTOMATIC_RETRY.name());row.put("retryAt",at.toInstant().toString());
          decision(row,"POLL","SOURCE_API_DELTA_RUNNING");
        }else if("PAUSED".equals(state) && unverified){
          row.put("recoveryAction",RecoveryAction.WAITING_FOR_PUBLICATION_VERIFICATION.name());
          row.put("restartsAfterVerification",true);row.put("personMessage",RecoveryAction.notConfirmed(true));
          decision(row,"POLL","SOURCE_API_DELTA_RUNNING");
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

  @org.springframework.transaction.annotation.Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public List<Map<String,Object>> history(String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    var rows=new ArrayList<Map<String,Object>>();
    fill(rows,bound(limit,200),actor,(offset,n)->sql.sql("""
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
        order by is_current_publication desc,last_seen_at desc,source_ref,job_ref desc limit :n offset :offset
      )
      """+OperationalRecovery.SELECT+" order by page.is_current_publication desc,page.last_seen_at desc,page.source_ref,page.job_ref desc")
      .param("t",actor.tenantId()).param("s",source).param("since",since).param("n",n).param("offset",offset).param("rowEnabled",rowDeliveryEnabled).param("probeSeconds",probeSeconds,java.sql.Types.BIGINT).query().listOfRows()
      .stream().map(recovery::project).toList());
    return rows;
  }

  public List<Map<String,Object>> incidents(String state,String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    int size=bound(limit,100);
    return incidentBatch(state,source,since,size,actor,null).stream().limit(size).toList();
  }

  // The tenant can have one storage incident. Include it once, ahead of the ordered issues.
  List<Map<String,Object>> incidentBatch(String state,String source,OffsetDateTime since,int size,
      TrustedAuthorizationContext.Context actor,Map<String,Object> after){
    if(state!=null&&!Set.of("OPEN","RECOVERING","RESOLVED").contains(state))throw new IllegalArgumentException("ING_OPERATIONAL_STATE_INVALID");
    var rows=new ArrayList<Map<String,Object>>();
    if(after==null && (state==null || "OPEN".equals(state)))rows.addAll(storage(null,source,since,actor));
    var issues=sql.sql("""
        select i.issue_id as incident_id,'INGESTION' as module,i.issue_code as event_type,
          case when i.status='OPEN' then 'OPEN' else 'RESOLVED' end as lifecycle_state,
          case when i.severity='ERROR' then 'ERROR' else 'WARNING' end as severity,
          i.created_at as first_seen_at,i.last_updated_at as last_seen_at,i.resolved_at,
          i.run_id as job_ref,i.source_id as source_ref,i.issue_code as error_code,
          coalesce(r.correlation_id,i.correlation_id) as correlation_id,
          i.status='OPEN' and probe.next_at is null as action_required,i.evidence_ref,
          concat('Ingestion ',lower(i.status),' issue ',i.issue_code) as impact_summary,
          concat(i.source_id,':',i.issue_code) as dedup_key,'TENANT_OPERATIONAL' as visibility_class
        from ouf_ingestion.runtime_issue i left join ouf_ingestion.ing_run r on r.run_id=i.run_id
        left join lateral (%s) probe on i.issue_code in ('ING_RECOVERY_BUDGET_EXHAUSTED','ING_HANDOFF_BLOCKED')
        where coalesce(r.tenant_id,i.tenant_id)=:t and (cast(:s as text) is null or i.source_id=:s)
          and (cast(:since as timestamptz) is null or i.last_updated_at>=:since)
          and (cast(:st as text) is null or (case when i.status='OPEN' then 'OPEN' else 'RESOLVED' end)=:st)
          and (cast(:id as uuid) is null or
            (i.status<>'OPEN',i.severity<>'ERROR',-extract(epoch from i.last_updated_at),i.issue_id)
              > (:closed,:warning,-extract(epoch from cast(:at as timestamptz)),cast(:id as uuid)))
        order by (i.status<>'OPEN'),(i.severity<>'ERROR'),i.last_updated_at desc,i.issue_id
        limit :n
        """.formatted(RecoveryPredicates.NEXT_PROBE))
        .param("probeSeconds",probeSeconds,java.sql.Types.BIGINT)
        .param("t",actor.tenantId()).param("s",source).param("since",since).param("st",state)
        .param("id",after==null?null:after.get("incident_id")).param("at",after==null?null:after.get("last_seen_at"))
        .param("closed",after!=null && !"OPEN".equals(after.get("lifecycle_state")))
        .param("warning",after!=null && !"ERROR".equals(after.get("severity")))
        .param("n",size).query().listOfRows();
    rows.addAll(issues);
    return rows;
  }

  // Authorization is per resource. A tenant-wide SQL count would leak hidden incidents.
  // Read one stable snapshot in bounded batches and retain only the requested visible rows.
  @org.springframework.transaction.annotation.Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public Map<String,Object> liveIncidents(String capability,String state,String source,OffsetDateTime since,int limit,
      TrustedAuthorizationContext.Context actor){
    int size=bound(limit,100);
    int batch=size+1;
    var items=new ArrayList<Map<String,Object>>();
    long total=0,open=0;
    Map<String,Object> after=null;
    while(true){
      var rows=incidentBatch(state,source,since,batch,actor,after);
      for(var row:rows){
        if(!visible(capability,row,actor))continue;
        total++;
        if("OPEN".equals(row.get("lifecycle_state")))open++;
        if(items.size()<size)items.add(project(capability,row,actor));
      }
      if(rows.size()<batch)break;
      after=rows.getLast();
      batch=512;
    }
    boolean redacted=limited(capability,source,actor);
    boolean truncated=total>items.size();
    return Map.of("items",items,"returned",items.size(),"total",total,"openIncidents",open,
        "partial",redacted || truncated,"truncated",truncated,"authorization",redacted?"REDACTED":"AUTHORIZED");
  }

  /** The indexes in force fill the space of the Ente. It belongs to no run and is open only while somebody waits. */
  private List<Map<String,Object>> storage(UUID id,String source,OffsetDateTime since,TrustedAuthorizationContext.Context actor){
    return sql.sql("""
        select * from (select cast(md5(a.tenant||':'||a.reason||':'||a.started_at) as uuid) as incident_id,'INGESTION' as module,
          a.reason as event_type,'OPEN' as lifecycle_state,'ERROR' as severity,a.started_at as first_seen_at,a.last_seen_at,
          cast(null as timestamptz) as resolved_at,cast(null as uuid) as job_ref,cast(null as text) as source_ref,
          a.reason as error_code,cast(null as text) as correlation_id,true as action_required,cast(null as text) as evidence_ref,
          format('Published indexes in force use %s of %s bytes: %s practices wait for space',a.used_bytes,a.limit_bytes,a.affected)
            as impact_summary,
          a.reason as dedup_key,'TENANT_OPERATIONAL' as visibility_class
        from ouf_ingestion.codelist_storage_alert a where a.tenant=:t and (cast(:s as text) is null or exists(
          select 1 from ouf_ingestion.codelist_practice p
          where p.tenant=a.tenant and p.source_id=:s and p.waiting_since is not null))) incident
        where (cast(:id as uuid) is null or incident_id=:id) and (cast(:since as timestamptz) is null or last_seen_at>=:since)
        """).param("t",actor.tenantId()).param("s",source).param("id",id).param("since",since).query().listOfRows();
  }
  public Optional<Map<String,Object>> storageIncident(UUID id,TrustedAuthorizationContext.Context actor){
    return storage(id,null,null,actor).stream().findFirst();
  }

  @org.springframework.transaction.annotation.Transactional(readOnly=true,isolation=org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
  public Map<String,Object> summary(String source,OffsetDateTime since,int limit,TrustedAuthorizationContext.Context actor){
    var result=liveIncidents("operations.status.read",null,source,since,limit,actor);
    long open=(long)result.get("openIncidents");
    var out=new LinkedHashMap<>(result);out.put("module","INGESTION");
    boolean partial="REDACTED".equals(out.get("authorization")),degraded=open>0;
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
    if(!partial && !degraded){
      var waits=periodicWaits(source,null,false,1,actor);
      degraded=!waits.isEmpty() && visible("operations.status.read",waits.getFirst(),actor);
    }
    out.put("status",partial?"UNKNOWN":degraded?"DEGRADED":unknownState?"UNKNOWN":"HEALTHY");out.put("openIncidents",open);return out;
  }
  // Completeness is measured on what was asked. The caller chose the source, so
  // the answer never tells whether something else exists.
  private static boolean limited(String capability,String source,TrustedAuthorizationContext.Context actor){
    return actor.limited() || !visible(capability,source==null?Map.of():Map.of("source_ref",source),actor);
  }

  Map<String,Object> listPage(String source,List<Map<String,Object>> rows,int limit,TrustedAuthorizationContext.Context actor){
    String capability="ingestion.operations.read";
    var items=new ArrayList<Map<String,Object>>();
    boolean truncated=false;
    for(var row:rows){
      if(!visible(capability,row,actor))continue;
      if(items.size()==limit){truncated=true;break;}
      items.add(project(capability,row,actor));
    }
    boolean limited=limited(capability,source,actor);
    return Map.of("items",items,"returned",items.size(),"truncated",truncated,
        "partial",limited || truncated,"authorization",limited?"REDACTED":"AUTHORIZED");
  }

  public Map<String,Object> envelope(String capability,String source,List<Map<String,Object>> rows,TrustedAuthorizationContext.Context actor){
    var visible=new ArrayList<Map<String,Object>>();boolean partial=false;
    for(var row:rows){
      if(!visible(capability,row,actor)){partial=true;continue;}
      visible.add(project(capability,row,actor));
    }
    // An empty result must still be authorized for the requested operational collection.
    if(rows.isEmpty() && limited(capability,source,actor))partial=true;
    return Map.of("items",visible,"partial",partial,"authorization",partial?"REDACTED":"AUTHORIZED");
  }
  private static Map<String,Object> project(String capability,Map<String,Object> row,TrustedAuthorizationContext.Context actor){
    var safe=new LinkedHashMap<>(row);
    safe.remove("evidence_ref");
    safe.put("visibility_class","TENANT_OPERATIONAL");
    safe.put("authorization_decision_ref",actor.decisionRef()+":"+capability);
    // The live list and immutable cursor pages both pass here, before the page digest.
    if(row.get("incident_id")!=null && row.get("error_code") instanceof String code){
      String message=RuntimeIssueService.codelistMessage(code);
      if(message!=null){
        safe.put("impact_summary",message);
        safe.put("action_required",false);
        safe.put("dedup_key","codelist:"+row.get("incident_id"));
      }
    }
    return safe;
  }
  public void requireVisible(String capability,Map<String,Object> row,TrustedAuthorizationContext.Context actor){if(!visible(capability,row,actor))throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.FORBIDDEN,"ING_OPERATIONAL_NOT_AUTHORIZED");}
  static boolean visible(String capability,Map<String,Object> row,TrustedAuthorizationContext.Context actor){
    if(actor.owner()==null)return false;
    var attributes=new HashMap<String,String>();attributes.put("module","INGESTION");
    boolean ordinary=RuntimeIssueService.SEARCH.equals(capability);
    if(!ordinary)attributes.put("detailLevel","TENANT_OPERATIONAL");
    Object source=row.getOrDefault("source_ref",row.get("source_id")),job=row.getOrDefault("job_ref",row.get("run_id"));
    if(source!=null)attributes.put("sourceRef",source.toString());if(job!=null)attributes.put("jobRef",job.toString());
    Object id=row.getOrDefault("incident_id",row.getOrDefault("issue_id",row.getOrDefault("observation_id",job)));
    var decision=actor.owner().decide(capability,new it.comune.trieste.ouf.authorization.ResourceContext("operational",id==null?null:id.toString(),actor.tenantId(),null,attributes));
    return decision.allowed() && (ordinary || "TENANT_OPERATIONAL".equals(decision.permittedDetailLevel()));
  }

  record OpenQuarantine(String sourceId,String reasonCode,
      @com.fasterxml.jackson.annotation.JsonFormat(shape=com.fasterxml.jackson.annotation.JsonFormat.Shape.STRING)
      java.time.Instant oldestAt,long count){
    OpenQuarantine merge(OpenQuarantine other){
      return new OpenQuarantine(sourceId,reasonCode,oldestAt.isBefore(other.oldestAt)?oldestAt:other.oldestAt,
          Math.addExact(count,other.count));
    }
  }

  // Counts only: the reminder of Onboarding must not open status and history.
  static final String QUARANTINES="ouf.ingestion.onboarding.quarantines.read";
  public Map<String,Object> quarantines(String source,TrustedAuthorizationContext.Context actor){
    String capability=QUARANTINES;
    requireVisible(capability,Map.of("source_ref",source),actor);
    var groups=new TreeMap<String,OpenQuarantine>();
    boolean partial=false;
    // Keep run identity only until the job-level decision, never in the response.
    var rows=sql.sql("""
        select r.source_id,r.run_id,q.reason_code,min(q.created_at) oldest_at,count(*) total
        from ouf_ingestion.ing_quarantine q join ouf_ingestion.ing_run r on r.run_id=q.run_id
        where r.tenant_id=:tenant and r.source_id=:source
          and q.%s
        group by r.source_id,r.run_id,q.reason_code
        """.formatted(RecoveryPredicates.OPEN_QUARANTINE))
        .param("tenant",actor.tenantId()).param("source",source).query().listOfRows();
    for(var row:rows){
      if(!visible(capability,row,actor)){partial=true;continue;}
      String code=QuarantineService.safe((String)row.get("reason_code"));
      var oldest=((java.sql.Timestamp)row.get("oldest_at")).toInstant();
      groups.merge(code,new OpenQuarantine(source,code,oldest,((Number)row.get("total")).longValue()),OpenQuarantine::merge);
    }
    return Map.of("contract","ouf.ingestion-quarantine-summary.v1","items",groups.values(),
        "partial",partial,"authorization",partial?"REDACTED":"AUTHORIZED");
  }

  private static int bound(int value,int max){return Math.max(1,Math.min(value,max));}
}
