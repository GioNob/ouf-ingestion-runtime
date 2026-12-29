package it.comune.trieste.ouf.ingestion;

import it.comune.trieste.ouf.authorization.ResourceContext;
import java.sql.Types;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.web.server.ResponseStatusException;

/** One bounded repeatable-read snapshot. No payloads, source keys, file paths or credentials. */
public class AcquisitionEvidenceService {
  public static final Set<String> CAPABILITIES=Set.of("ingestion.run.read","ingestion.contract.read","ingestion.lineage.read");
  private final JdbcClient sql;
  private static final ObjectMapper JSON=new ObjectMapper();
  private final TransactionTemplate snapshot;
  private final AcquisitionLotEvidence lots;

  public AcquisitionEvidenceService(JdbcClient sql,PlatformTransactionManager tx,
      @Value("${ouf.ingestion.mapping-bundle.directory:}") String directory,
      @Value("${ouf.ingestion.mapping-bundle.max-partition-bytes:33554432}") long limit){
    this.sql=sql;
    snapshot=new TransactionTemplate(tx);
    snapshot.setReadOnly(true);
    snapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    snapshot.setTimeout(6);
    lots=directory.isBlank()?null:new AcquisitionLotEvidence(java.nio.file.Path.of(directory),limit);
  }

  record Evidence(Map<String,Object> run,Map<String,Object> counts,List<Map<String,Object>> rows,
                  List<Map<String,Object>> partitions,boolean truncated,JsonNode csvLabels){
    Evidence(Map<String,Object> run,Map<String,Object> counts,List<Map<String,Object>> rows,
        List<Map<String,Object>> partitions,boolean truncated){
      this(run,counts,rows,partitions,truncated,null);
    }
  }

  public Map<String,Object> read(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor){
    require(q,actor,"OPEN");
    Evidence evidence=snapshot.execute(status->database(q,actor));
    // Never hold a PostgreSQL snapshot while inspecting the separately committed lot journal.
    if(lots!=null && (evidence==null || evidence.run.get("lot_id")!=null || Boolean.TRUE.equals(evidence.run.get("time_zero"))))
      evidence=lots.read(q,actor.tenantId(),evidence);
    if(evidence==null)throw new ResponseStatusException(HttpStatus.NOT_FOUND,"ING_ACQUISITION_NOT_VISIBLE");
    return project(q,actor,evidence);
  }

  private Evidence database(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor){
    // The run, tenant and source are always selected together; no cross-tenant lookup first.
    var runs=sql.sql("""
      select r.run_id,r.source_id,r.bundle_id,r.bundle_version,r.bundle_checksum,r.mode,r.state,r.phase,
        exists(select from ouf_ingestion.api_time_zero z where z.run_id=r.run_id
          and z.tenant_id=r.tenant_id and z.source_id=r.source_id) time_zero,
        cp.state copy_state,cp.page_count copy_pages,cp.item_count copy_items,cp.purged_at is not null copy_purged,
        r.failure_code,ps.lot_id,ps.type_code _type,ps.partition_key _partition,ps.outcome_hash,ps.receipt_ack_at,ps.reconciled_at,
        r.created_at,r.updated_at,s.snapshot_id,transaction_timestamp() snapshot_observed_at,
        current_setting('transaction_read_only')='on' read_only_snapshot,
        s.snapshot_json#>>'{configuration,publicationId}' publication_id,
        s.snapshot_json#>>'{configuration,publishedBundle,extractionProfile,runtime,contentHash}' managed_content_hash,
        s.bundle_id=r.bundle_id and s.bundle_version=r.bundle_version and s.bundle_checksum=r.bundle_checksum snapshot_matches_run
      from ouf_ingestion.ing_run r left join ouf_ingestion.runtime_configuration_snapshot s using(run_id)
      left join ouf_ingestion.periodic_slot ps on ps.run_id=r.run_id and ps.source_id=r.source_id and ps.tenant_id=r.tenant_id
      left join lateral (
        select x.state,x.page_count,x.item_count,x.purged_at
        from ouf_ingestion.api_copy x join ouf_ingestion.api_cursor c using(scope_id)
        where x.started_run=r.run_id and c.tenant_id=r.tenant_id and c.source_id=r.source_id
        order by x.started_at desc,x.copy_id limit 1
      ) cp on true
      where r.run_id=:r and r.source_id=:s and r.tenant_id=:t
      """).param("r",q.runId()).param("s",q.sourceId()).param("t",actor.tenantId()).query().listOfRows();
    if(runs.isEmpty())return null;
    var run=new LinkedHashMap<>(runs.getFirst());
    // Only allow well-formed opaque publication/hash references to leave this projection.
    safeReference(run,"publication_id","[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    safeReference(run,"managed_content_hash","(?:sha256:)?[0-9a-f]{64}");
    var rows=sql.sql("""
      with page as (
        select l.lineage_id,l.run_id,l.evidence_json
        from ouf_ingestion.ing_lineage l
        where l.run_id=:r and l.lineage_id>coalesce(cast(:a as uuid),'00000000-0000-0000-0000-000000000000'::uuid)
        order by l.lineage_id limit :n
      ), deliveries as (
        select l.*,coalesce(h.handoff_id::text,d.handoff_id) handoff_id,
          coalesce(h.state,case when d.receipt_ref is not null then 'ACKED' when d.stop_code is not null then 'PAUSED'
            when d.handoff_id is not null then 'PENDING' end) handoff_state,
          coalesce(h.downstream_receipt_ref,d.receipt_ref) downstream_receipt_ref,h.acked_at,
          coalesce(h.sequence_no,d.sequence_no) sequence_no,h.partition_key,
          h.candidate_watermark_json is not null candidate_watermark_recorded,
          coalesce(h.payload_json,case when d.handoff_id is not null then e.first_envelope end) payload,
          coalesce(e.rev4_outcome,e.outcome) delivery_outcome,
          d.handoff_id is not null api_delivery
        from page l
        left join ouf_ingestion.handoff_outbox h on h.lineage_id=l.lineage_id and h.run_id=l.run_id
        left join ouf_ingestion.api_event e on e.lineage_id=l.lineage_id and h.handoff_id is null
          and exists(select from ouf_ingestion.api_cursor c where c.scope_id=e.scope_id and c.tenant_id=:t and c.source_id=:s)
        left join ouf_ingestion.api_delivery d on d.handoff_id=e.handoff_id and d.run_id=l.run_id
      )
      select lineage_id,handoff_id,handoff_state,downstream_receipt_ref,acked_at,sequence_no,partition_key,
        candidate_watermark_recorded,api_delivery,delivery_outcome,
        case when payload->>'operation' in ('TOMBSTONE','UPSERT') then payload->>'operation' end operation,
        payload->>'ingestionRunId'=run_id::text payload_run_matches,
        payload->>'handoffId'=handoff_id payload_handoff_matches,
        payload->>'lineageId'=lineage_id::text payload_lineage_matches,
        payload#>>'{sourceIdentity,sourceId}'=:s payload_source_matches,
        evidence_json#>>'{data,rawHash}' raw_hash,evidence_json->>'itemSha256' item_sha256,
        coalesce(evidence_json#>>'{data,outputHash}',payload->>'contentHash') output_hash,
        payload->'dataAccessLabels' _labels,
        (select coalesce(jsonb_agg(jsonb_build_object('propertyIri',p.key,'valueState',
          case when p.value='null'::jsonb then 'NULL'
            when p.value='""'::jsonb then 'EMPTY_STRING'
            when jsonb_typeof(p.value)='string' and btrim(p.value#>>'{}')='' then 'WHITESPACE_ONLY'
            else 'VALUE' end) order by p.key),'[]'::jsonb)
          from (select key,value from jsonb_each(case when jsonb_typeof(payload->'canonicalPayload')='object'
            then payload->'canonicalPayload' else '{}'::jsonb end) order by key limit 201) p) _properties
      from deliveries order by lineage_id limit :n
      """).param("r",q.runId()).param("s",q.sourceId()).param("t",actor.tenantId())
      .param("a",q.afterLineageId(),Types.OTHER).param("n",q.limit()+1).query().listOfRows();
    var partitions=sql.sql("""
      select p.partition_key,p.state,
        case when h.run_id=:r then h.payload_json->'dataAccessLabels' end _labels,
        w.committed_handoff_id is not null watermark_present,
        coalesce(h.run_id=:r,false) watermark_belongs_to_requested_run,
        case when h.run_id=:r then h.handoff_id end committed_handoff_id,
        case when h.run_id=:r then h.sequence_no end committed_sequence_no,
        case when h.run_id=:r then h.state='ACKED' and h.acked_at is not null
          and nullif(btrim(h.downstream_receipt_ref),'') is not null end committed_handoff_has_ack,
        case when h.run_id=:r then w.watermark_json=h.candidate_watermark_json end watermark_matches_candidate,
        case when h.run_id=:r then w.committed_at>=h.acked_at end watermark_not_before_ack,
        case when h.run_id=:r then not exists(select 1 from ouf_ingestion.handoff_outbox prior
          where prior.run_id=:r and prior.partition_key=p.partition_key and prior.sequence_no<=h.sequence_no
          and (prior.state<>'ACKED' or prior.acked_at is null or nullif(btrim(prior.downstream_receipt_ref),'') is null)) end complete_ack_prefix
      from ouf_ingestion.ing_partition p join ouf_ingestion.ing_run r using(run_id)
        left join ouf_ingestion.ing_watermark w on w.source_id=r.source_id and w.partition_key=p.partition_key
        left join ouf_ingestion.handoff_outbox h on h.handoff_id=w.committed_handoff_id and h.partition_key=p.partition_key
          and h.run_id=:r
      where p.run_id=:r and r.tenant_id=:t and r.source_id=:s order by p.partition_key limit 101
      """).param("r",q.runId()).param("s",q.sourceId()).param("t",actor.tenantId()).query().listOfRows();
    boolean partitionTruncated=partitions.size()>100;if(partitionTruncated)partitions=partitions.subList(0,100);
    var counts=sql.sql("""
      select (select count(*) from ouf_ingestion.processing_attempt where run_id=:r) attempts,
        (select count(*) from ouf_ingestion.processing_attempt where run_id=:r and state='FAILED') failed_attempts,
        (select count(*) from ouf_ingestion.ing_lineage where run_id=:r) lineage_records,
        (select count(*) from ouf_ingestion.handoff_outbox where run_id=:r)
          +(select count(*) from ouf_ingestion.api_delivery where run_id=:r) handoffs,
        (select count(*) from ouf_ingestion.processing_attempt where run_id=:r and state='QUARANTINED') quarantined_attempts,
        (select count(*) from ouf_ingestion.ing_quarantine where run_id=:r and lifecycle_state not in ('RESOLVED','DISMISSED','SUPERSEDED')) unresolved_quarantines
      """).param("r",q.runId()).query().singleRow();
    return new Evidence(run,counts,rows,partitions,partitionTruncated);
  }

  Map<String,Object> project(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor,Evidence evidence){
    var rows=evidence.rows;
    boolean more=rows.size()>q.limit(),propertiesTruncated=false;
    var visible=new ArrayList<Map<String,Object>>();
    var redactionReasons=new TreeSet<String>();
    int remaining=768*1024;
    for(var row:rows.subList(0,Math.min(rows.size(),q.limit()))){
      String hidden=labelRedactionReason(q,actor,row.get("_labels"));
      if(hidden!=null){redactionReasons.add(hidden);continue;}
      var item=new LinkedHashMap<>(row);
      item.remove("_labels");
      safeReference(item,"handoff_id","(?:api:[0-9a-f]{64}|[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12})");
      var props=(List<?>)decode(item.remove("_properties"));
      int size=Math.min(props.size(),200);
      while(size>0 && bytes(props.subList(0,size))>remaining)size/=2;
      if(size<props.size()){
        propertiesTruncated=true;
        item.put("propertiesTruncated",true);
      }
      item.put("mappedProperties",props.subList(0,size));
      safeReference(item,"item_sha256","(?:sha256:)?[0-9a-f]{64}");
      safeReference(item,"raw_hash","sha256:[0-9a-f]{64}");
      safeReference(item,"output_hash","sha256:[0-9a-f]{64}");
      receipt(item,item.remove("downstream_receipt_ref"));
      item.put("durableAckRecorded","ACKED".equals(row.get("handoff_state"))
          && (row.get("acked_at")!=null || Boolean.TRUE.equals(row.get("api_delivery")))
          && Boolean.TRUE.equals(item.get("downstreamReceiptRecorded")));
      remaining-=bytes(item);
      if(remaining<0 && !visible.isEmpty()){more=true;break;}
      visible.add(item);
    }
    var partitions=new ArrayList<Map<String,Object>>();
    for(var p:evidence.partitions){
      var part=new LinkedHashMap<>(p);
      var labels=part.remove("_labels");
      if(part.get("committed_handoff_id")!=null || part.containsKey("elements")){
        String hidden=labelRedactionReason(q,actor,labels);
        if(hidden!=null){redactionReasons.add(hidden);continue;}
      }
      partitions.add(part);
    }
    boolean redacted=!redactionReasons.isEmpty();
    var out=new LinkedHashMap<String,Object>();
    out.put("schema","ouf.ingestion.acquisition-evidence.v1");
    var run=new LinkedHashMap<>(evidence.run);
    run.remove("_type");
    run.remove("_partition");
    out.put("run",run);
    var counts=new LinkedHashMap<>(evidence.counts);
    // Aggregates cover the entire approved file, including rows outside this page.
    // The label set is fixed before delivery, regardless of which occurrences are held.
    if(evidence.csvLabels==null)counts.remove("held_relations");
    else if(evidence.csvLabels.isMissingNode() || labelRedactionReason(q,actor,evidence.csvLabels)!=null)
      counts.keySet().removeAll(Set.of("held_relations","held_rows","elements_rejected"));
    out.put("counts",counts);
    out.put("items",visible);
    out.put("partitions",partitions);
    out.put("partitionTruncated",evidence.truncated);
    out.put("nextLineageId",more&&!redacted&&!visible.isEmpty()?visible.getLast().get("lineage_id"):null);
    out.put("partial",redacted||more||propertiesTruncated||evidence.truncated);
    out.put("redactionReasons",List.copyOf(redactionReasons));
    out.put("authorization",redacted?"REDACTED":"AUTHORIZED");
    out.put("authorizationDecisionRef",actor.owner().decisionRef());
    out.put("downstreamMaterializationProven",false);
    if(bytes(out)>(1<<20))throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE,"ING_ACQUISITION_TOO_LARGE");
    require(q,actor,"OPEN");
    return out;
  }

  private static int bytes(Object value){
    try{return JSON.writeValueAsBytes(value).length;}
    catch(java.io.IOException invalid){throw new IllegalStateException("ING_ACQUISITION_STORED_METADATA_INVALID");}
  }
  static void receipt(Map<String,Object> item,Object receipt){
    boolean recorded=receipt instanceof String s&&!s.isBlank();
    item.put("downstreamReceiptRecorded",recorded);
    if(recorded && ((String)receipt).length()<=4096)item.put("downstreamReceiptHash",hash((String)receipt));
  }
  // Fixed diagnostic categories only: never serialize denied labels, row IDs or counts.
  private String labelRedactionReason(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor,Object raw){
    Object labels=decode(raw);
    if(!(labels instanceof List<?> list)||list.isEmpty())return "DATA_LABEL_METADATA_INVALID";
    for(Object entry:list){
      if(!(entry instanceof Map<?,?> m)||!(m.get("labelId") instanceof String label)
          ||!Set.of("OPEN","ANONYMOUS","PERSONAL","SENSITIVE","RESTRICTED").contains(label))
        return "DATA_LABEL_METADATA_INVALID";
      if(!permitted(q,actor,label))return "DATA_LABEL_NOT_AUTHORIZED";
    }
    return null;
  }
  private void require(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor,String label){
    if(!permitted(q,actor,label))throw new ResponseStatusException(HttpStatus.FORBIDDEN,"ING_ACQUISITION_NOT_AUTHORIZED");
  }
  private boolean permitted(AcquisitionEvidenceApi.Query q,TrustedAuthorizationContext.Context actor,String label){
    if(actor.owner()==null || !"HUMAN".equals(actor.actorType()) || !actor.capabilities().containsAll(CAPABILITIES))return false;
    var attrs=new HashMap<String,String>();attrs.put("module","INGESTION");attrs.put("sourceRef",q.sourceId());attrs.put("jobRef",q.runId().toString());attrs.put("detailLevel","TENANT_OPERATIONAL");
    if(label!=null)attrs.put("dataAccessLabel",label);
    var resource=new ResourceContext("operational",q.runId().toString(),actor.tenantId(),null,attrs);
    return CAPABILITIES.stream().allMatch(cap->{var d=actor.owner().decide(cap,resource);return d.allowed()&&"TENANT_OPERATIONAL".equals(d.permittedDetailLevel());});
  }
  private static Object decode(Object raw){
    if(raw==null || raw instanceof List<?>)return raw;
    try{return JSON.readValue(raw.toString(),Object.class);}
    catch(Exception invalid){throw new IllegalStateException("ING_ACQUISITION_STORED_METADATA_INVALID");}
  }
  private static String hash(String value){return LotJson.digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));}
  private static void safeReference(Map<String,Object> row,String field,String pattern){Object value=row.get(field);if(value!=null&&(!(value instanceof String s)||!s.matches(pattern)))row.put(field,null);}
}
