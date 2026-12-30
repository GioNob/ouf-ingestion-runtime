package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.PeriodicAssent.id;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** V32 owns the immutable request. Only the DB transition consumes its command. */
@Repository
class PeriodicRunRepository {
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-v1-enabled:false}")
  private boolean codelists;
  private final JdbcClient db;
  PeriodicRunRepository(JdbcClient db){this.db=db;}

  record Slot(JsonNode request,String state,PeriodicPreflight preflight,String outcome,String checkpoint,
              long basePage,String priorSnapshot,List<PeriodicPreflight> previous) {
    Slot(JsonNode request,String state,PeriodicPreflight preflight,String outcome,String checkpoint,
         long basePage,String priorSnapshot){
      this(request,state,preflight,outcome,checkpoint,basePage,priorSnapshot,List.of());
    }

    // Only the SQL history of POSTs for this exact request can supply a historical identity.
    PeriodicPreflight issuer(JsonNode grant){
      String cert=str(grant,"gatewayCertificateSha256");
      if(preflight.certificate().equals(cert))return preflight;
      return previous.stream().filter(p->p.certificate().equals(cert) && p.sameMandate(preflight))
          .max(Comparator.comparing(PeriodicPreflight::expiresAt)).orElseThrow(LotJson::invalid);
    }
    void checkJournal(JsonNode journal,PeriodicGeneration assigned){
      require(lot().equals(journal.required("lot")) && assigned.basePage()==basePage
          && Objects.equals(priorSnapshot,journal.path("priorSnapshot").textValue())
          && assigned.scopeId().equals(id(request,"scopeId"))
          && assigned.generation()==LotFeed.position(request.required("snapshotGeneration")));
    }
    String preflightHash(){return preflight.hash();}
    JsonNode lot(){return request.required("lot");}
    boolean first(){return LotFeed.position(lot().required("sequenceNo"))==1;}
    boolean complete(){return "SUCCEEDED".equals(state);}
  }

  // Discovery only supplies the immutable identity. Read live state under the operation's claim.
  Optional<JsonNode> next(PeriodicProfile.Source source,boolean closeOnly){
    return db.sql("""
        select request_body,request_hash,run_id from ouf_ingestion.periodic_slot
        where reconciled_at is null and tenant_id=:tenant and source_id=:source
          and type_code=:type and partition_key=:partition
          and (not :closeOnly or outcome_hash is not null)
        """).param("tenant",source.tenant()).param("source",source.id()).param("type",source.typeCode())
        .param("partition",PeriodicSlot.PARTITION).param("closeOnly",closeOnly).<JsonNode>query((rs,n)->{
          byte[] bytes=rs.getBytes(1);
          var request=PeriodicPreflight.parseObject(bytes);
          require(Arrays.equals(bytes,canonical(request)) && digest(bytes).equals(rs.getString(2))
              && id(request.required("lot"),"ingestionRunId").equals(rs.getObject(3,UUID.class)));
          return request;
        }).optional();
  }

  // A committed close is no longer returned by read(). Absence alone is never an ACK.
  boolean reconciled(JsonNode request,String proof,String outcome){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_slot l
          join ouf_ingestion.checkpoint_history c on c.run_id=l.run_id
            and c.partition_key=l.partition_key and c.sequence_no=l.sequence_no
          where l.run_id=:run and l.request_hash=:hash and l.outcome_hash=:outcome
            and c.checkpoint_json->>'proof'=:proof and l.reconciled_at is not null
            and (l.sequence_no>1 or l.receipt_ack_at is not null))
        """).param("run",id(request.required("lot"),"ingestionRunId")).param("hash",h(request))
        .param("outcome",outcome).param("proof",proof).query(Boolean.class).single();
  }

  boolean closing(PublishedActivation publication){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_slot l
          join ouf_ingestion.ing_run r on r.run_id=l.run_id
          where l.tenant_id=:tenant and l.source_id=:source and r.publication_id=:pub
            and l.reconciled_at is null and l.outcome_hash is not null and r.state='SUCCEEDED')
        """).param("tenant",publication.tenantId()).param("source",publication.sourceId())
        .param("pub",publication.publicationId()).query(Boolean.class).single();
  }

  Slot read(UUID run){return read(db,run,false,codelists);}

  // Debited before the POST. A lost reply can belong to any generation that sent this request.
  @Transactional
  public void requesting(Slot expected){
    current(expected,()->require(db.sql("""
        update ouf_ingestion.periodic_reservation set grant_request_hash=:request
        where preflight_name=:name and preflight_hash=:hash
        """).param("name",PeriodicPreflight.name(expected.preflight.scope()))
        .param("hash",expected.preflightHash()).param("request",h(expected.request)).update()==1));
  }

  // Only short local writes and asynchronous submission here. Never wait for the remote reply.
  @Transactional
  public void current(Slot expected,Runnable action){
    var live=read(db,id(expected.lot(),"ingestionRunId"),true,codelists);
    if(!live.preflightHash().equals(expected.preflightHash()) || !live.request.equals(expected.request))
      throw new LotRuntime.Transient(null);
    action.run();
  }

  static void requireReady(boolean verified,Boolean discoveryFresh,OffsetDateTime retry){
    if(verified){
      // ActivationLoop may refresh after DB recovery. Missing evidence is not a stale observation.
      require(discoveryFresh!=null);
      if(!discoveryFresh)throw new LotRuntime.Transient(null);
      return;
    }
    require(retry!=null);
    var remaining=Duration.between(Instant.now(),retry.toInstant());
    throw new LotRuntime.Transient(remaining.isNegative()?Duration.ZERO:remaining);
  }

  private static Slot read(JdbcClient db,UUID run,boolean lock,boolean codelists){
    return db.sql("""
        select l.request_body,l.request_hash,l.command_hash,l.lot_id,l.scope_id,l.snapshot_generation,
          l.sequence_no,l.due_at,l.tenant_id,l.source_id,l.type_code,l.partition_key,r.publication_id,
          z.receipt_id,z.publication_ref,r.state,pr.preflight_hash,l.outcome_hash,z.checkpoint_ref,
          pr.preflight_json::text,
          (select g.state from ouf_ingestion.periodic_preflight_state g
             where g.preflight_hash=pr.preflight_hash and g.preflight_name=pr.preflight_name) as proof_state,
          s.publication_enabled and s.periodic_verified_until>clock_timestamp() as verified,
          s.discovery_verified_at>clock_timestamp()-interval '5 minutes' as discovery_fresh,
          case when not s.publication_enabled and s.periodic_verified_until is null
            and pr.verification_attempts>0 then pr.verification_retry_at end as retry_at,
          predecessor.applied_page,predecessor.snapshot_id,
          (select coalesce(jsonb_object_agg(h.preflight_hash,h.preflight_json),'{}'::jsonb)::text
             from ouf_ingestion.periodic_preflight_state h
             where h.state='PREVIOUS' and h.request_hash=l.request_hash and h.preflight_name=pr.preflight_name) as history
        from ouf_ingestion.periodic_slot l
        join ouf_ingestion.ing_run r on r.run_id=l.run_id and r.schedule_id=l.schedule_id
          and r.schedule_due_at=l.due_at and r.source_id=l.source_id and r.tenant_id=l.tenant_id
        join ouf_ingestion.ing_partition p on p.run_id=l.run_id and p.partition_key=l.partition_key
        join ouf_ingestion.ing_schedule s on s.schedule_id=l.schedule_id and s.publication_id=r.publication_id
          and s.publication_checksum=r.bundle_checksum and s.tenant_id=l.tenant_id and s.source_id=l.source_id
        join ouf_ingestion.runtime_configuration_snapshot x on x.run_id=r.run_id
          and x.bundle_checksum=r.bundle_checksum and x.snapshot_json=s.discovered_bundle
        join ouf_ingestion.periodic_reservation pr on pr.tenant_id=l.tenant_id and pr.source_id=l.source_id
          and pr.checksum=r.bundle_checksum and pr.observed_publication=r.publication_id
          and pr.observed_sequence=s.publication_sequence
        join ouf_ingestion.api_time_zero z on z.publication_id=r.publication_id
          and z.tenant_id=l.tenant_id and z.source_id=l.source_id
        left join ouf_ingestion.api_snapshot predecessor on l.sequence_no>1 and predecessor.scope_id=l.scope_id
          and predecessor.generation=l.snapshot_generation-1 and predecessor.state='COMPLETE'
        where l.run_id=:run and l.reconciled_at is null and r.phase='FULL_SNAPSHOT'
          and r.state=p.state and r.state in ('PREFLIGHT','RUNNING','SUCCEEDED')
          and (l.outcome_hash is not null)=(r.state='SUCCEEDED')
          and s.periodic_owned and s.state='VERTICAL_ACTIVE' and not s.activation_blocked
          and s.periodic_block_code is null
          and pr.checked_at is not null and pr.conflict_hash is null and pr.verification_block_code is null
          and pr.expires_at>clock_timestamp() and not pr.observed_disabled
          and not exists(select 1 from ouf_ingestion.periodic_reservation newer where newer.tenant_id=l.tenant_id
            and newer.source_id=l.source_id and newer.checksum<>pr.checksum and newer.observed_sequence>=pr.observed_sequence)
          and not exists(select 1 from ouf_ingestion.ing_partition extra where extra.run_id=l.run_id
            and extra.partition_key<>l.partition_key)
          and ((l.sequence_no=1 and z.run_id=l.run_id and z.periodic_t0=l.due_at
              and (z.completed_at is not null)=(r.state='SUCCEEDED'))
            or (l.sequence_no>1 and z.completed_at is not null and exists(
              select 1 from ouf_ingestion.periodic_slot prior join ouf_ingestion.periodic_slot initial
                on initial.run_id=z.run_id and initial.receipt_ack_at is not null and initial.reconciled_at is not null
              where prior.schedule_id=l.schedule_id and prior.scope_id=l.scope_id and prior.reconciled_at is not null
                and prior.sequence_no=l.sequence_no-1 and prior.snapshot_generation=l.snapshot_generation-1
                and prior.due_at+(1+l.skipped_intervals)*s.interval_seconds*interval '1 second'=l.due_at)))
          and not %s
        """.formatted(RecoveryPredicates.SCHEDULE_INCIDENT)+(lock?" for update of l,s,r,p,z,pr":""))
        .param("run",run).query((rs,n)->{
          byte[] bytes=rs.getBytes(1);
          var request=PeriodicPreflight.parseObject(bytes);
          var lot=request.required("lot");
          var scope=lot.required("scope");
          require(Arrays.equals(canonical(request),bytes) && digest(bytes).equals(rs.getString(2))
              && h(obj().set("lot",lot)).equals(rs.getString(3)) && str(request,"commandHash").equals(rs.getString(3))
              && run.equals(id(lot,"ingestionRunId")) && str(lot,"lotId").equals(rs.getString(4))
              && str(request,"scopeId").equals(rs.getString(5))
              && LotFeed.position(request.required("snapshotGeneration"))==rs.getLong(6)
              && LotFeed.position(lot.required("sequenceNo"))==rs.getLong(7)
              && str(request,"dueAt").equals(rs.getObject(8,OffsetDateTime.class).toInstant().toString())
              && str(scope,"tenant").equals(rs.getString(9)) && str(scope,"sourceId").equals(rs.getString(10))
              && str(scope,"typeCode").equals(rs.getString(11)) && str(lot,"partitionKey").equals(rs.getString(12))
              && str(request,"publicationId").equals(rs.getString(13)) && str(request,"receiptId").equals(rs.getString(14))
              && str(scope,"bundleRef").equals(rs.getString(15)));
          var proof=PeriodicPreflight.parseWire(rs.getString(20).getBytes(java.nio.charset.StandardCharsets.UTF_8),codelists);
          require(proof.hash().equals(rs.getString(17)) && proof.scope().equals(scope));
          var retry=rs.getObject("retry_at",OffsetDateTime.class);
          boolean verified="CURRENT".equals(rs.getString("proof_state")) && rs.getBoolean("verified");
          if(!verified && retry==null)throw new LotRuntime.Transient(null);
          requireReady(verified,rs.getObject("discovery_fresh",Boolean.class),retry);
          var history=parse(rs.getString("history").getBytes(java.nio.charset.StandardCharsets.UTF_8));
          var previous=new ArrayList<PeriodicPreflight>();
          for(var entry:history.properties()){
            var old=PeriodicPreflight.of(entry.getValue(),codelists);
            require(old.hash().equals(entry.getKey()) && proof.sameMandate(old));
            previous.add(old);
          }
          return new Slot(request,rs.getString(16),proof,rs.getString(18),rs.getString(19),
              rs.getLong("applied_page"),rs.getString("snapshot_id"),List.copyOf(previous));
        }).optional().orElseThrow(()->new LotRuntime.Transient(null));
  }

  static Slot fence(JdbcClient db,JsonNode grant,boolean lock){
    var slot=read(db,id(grant.required("lot"),"ingestionRunId"),lock,ExchangeScope.active());
    if(!slot.previous().isEmpty())PeriodicAttempt.slot();
    PeriodicAttempt.observe(slot);
    PeriodicAssent.bind(slot.issuer(grant),slot.request,grant,Instant.now());
    return slot;
  }

  void active(JsonNode grant,boolean reconciliation){
    var slot=fence(db,grant,false);
    require("RUNNING".equals(slot.state) || reconciliation && slot.complete());
  }

  // The head alone cannot prove that the local journal and SQL contain the same committed prefix.
  void provePrevious(JsonNode previous){
    var receipt=PeriodicGeneration.saved(previous).receipt(previous,str(previous.at("/jobs/checkpoint"),"receipt"));
    require(db.sql("""
        select exists(select 1 from ouf_ingestion.checkpoint_history h
          join ouf_ingestion.periodic_slot l on l.run_id=h.run_id and l.partition_key=h.partition_key
            and l.sequence_no=h.sequence_no
          join ouf_ingestion.api_cursor c on c.scope_id=l.scope_id and c.snapshot_generation=l.snapshot_generation
          join ouf_ingestion.api_snapshot x on x.scope_id=l.scope_id and x.generation=l.snapshot_generation
          where l.run_id=:run and l.reconciled_at is not null and h.checkpoint_json=cast(:receipt as jsonb)
            and h.checkpoint_json->>'page'=c.confirmed_page::text and c.last_page=c.confirmed_page
            and h.checkpoint_json->>'basePage'=x.base_page::text and x.applied_page=c.confirmed_page
            and x.state='COMPLETE' and x.snapshot_id=:snapshot and x.snapshot_at=:at)
        """).param("run",id(previous.required("lot"),"ingestionRunId")).param("receipt",receipt.toString())
        .param("snapshot",str(previous.at("/pages/0/position/snapshot"),"snapshotId"))
        .param("at",str(previous.at("/pages/0/position/snapshot"),"snapshotAt")).query(Boolean.class).single());
  }

  void prove(Slot slot,JsonNode grant,String proof){
    require(slot.complete() && slot.equals(fence(db,grant,false)));
    var head=PeriodicAssent.result(slot.lot(),slot.outcome);
    require(db.sql("""
        select exists(select 1 from ouf_ingestion.checkpoint_history h
          join ouf_ingestion.periodic_slot l on l.run_id=h.run_id
            and l.partition_key=h.partition_key and l.sequence_no=h.sequence_no
          join ouf_ingestion.api_cursor c on c.scope_id=l.scope_id and c.snapshot_generation=l.snapshot_generation
          join ouf_ingestion.api_snapshot x on x.scope_id=c.scope_id and x.generation=c.snapshot_generation
          join ouf_ingestion.api_page p on p.run_id=l.run_id and p.scope_id=c.scope_id and p.page_no=c.confirmed_page
          where h.run_id=:run and h.checkpoint_json=jsonb_build_object(
            'schema','ouf.delta-position.v1','scopeId',l.scope_id::text,'lotHash',cast(:lotHash as text),
            'grantHash',cast(:grant as text),'proof',cast(:proof as text),'head',cast(:head as jsonb),
            'page',c.confirmed_page,'basePage',x.base_page,'snapshotGeneration',x.generation)
            and c.block_code is null and c.notice_id is null and c.incident_id is null
            and c.last_page=c.confirmed_page and x.state='COMPLETE' and x.applied_page=c.confirmed_page
            and x.epoch=c.epoch and p.snapshot_generation=x.generation and p.position_mode='SNAPSHOT'
            and p.publication_ref=x.publication_ref and p.next_index=p.item_count and p.quarantine_id is null
            and p.confirmed_at is not null and not p.has_more and not p.cancelled
            and (l.sequence_no>1 or :ref='api-position:'||c.scope_id||'/'||c.confirmed_page))
        """).param("run",id(slot.lot(),"ingestionRunId")).param("grant",h(grant)).param("proof",proof)
        .param("head",head.toString()).param("lotHash",h(slot.lot())).param("ref",slot.checkpoint).query(Boolean.class).single());
  }

  @Transactional
  public void start(JsonNode grant){
    var slot=fence(db,grant,true);
    if("RUNNING".equals(slot.state))return;
    require("PREFLIGHT".equals(slot.state));
    PeriodicScheduleRepository.enableWorker(db);
    UUID run=id(slot.lot(),"ingestionRunId");
    require(db.sql("""
        update ouf_ingestion.ing_run set state='RUNNING',updated_at=clock_timestamp()
        where run_id=:run and state='PREFLIGHT' and not admission_pending
        """).param("run",run).update()==1);
    require(db.sql("""
        update ouf_ingestion.ing_partition set state='RUNNING'
        where run_id=:run and state='PREFLIGHT' and lease_owner is null and retry_started_at is null
        """).param("run",run).update()==1);
  }

  /** No remote calls here. The first receipt is derivable solely from this transaction and immutable V32 bytes. */
  static void checkpoint(JdbcClient db,JsonNode grant,String outcome,long page){
    var lot=grant.required("lot");
    var run=id(lot,"ingestionRunId");
    require(db.sql("""
        update ouf_ingestion.periodic_slot set outcome_hash=:hash
        where run_id=:run and outcome_hash is null and reconciled_at is null
        """).param("hash",outcome).param("run",run).update()==1);
    if(LotFeed.position(lot.required("sequenceNo"))==1){
      require(db.sql("""
          update ouf_ingestion.api_time_zero set checkpoint_ref=:ref,completed_at=clock_timestamp()
          where run_id=:run and receipt_id=:receipt and completed_at is null and checkpoint_ref is null
          """).param("ref","api-position:"+id(grant,"scopeId")+"/"+page).param("run",run)
          .param("receipt",id(grant,"receiptId")).update()==1);
    }
    require(db.sql("""
        update ouf_ingestion.ing_schedule s set next_run_at=l.due_at+s.interval_seconds*interval '1 second'
        from ouf_ingestion.periodic_slot l where l.run_id=:run and s.schedule_id=l.schedule_id
          and s.periodic_owned and s.publication_enabled and s.periodic_verified_until>clock_timestamp()
        """).param("run",run).update()==1);
  }

  @Transactional
  public void reconcile(JsonNode grant,String proof,String outcome,JsonNode acknowledged){
    var slot=fence(db,grant,true);
    prove(slot,grant,proof);
    require(slot.complete() && outcome.equals(slot.outcome)
        && (slot.first()?PeriodicAssent.receipt(slot.request,slot.checkpoint).equals(acknowledged):acknowledged==null));
    require(db.sql("""
        update ouf_ingestion.periodic_slot l set reconciled_at=clock_timestamp(),
          receipt_ack_at=case when l.sequence_no=1 then clock_timestamp() end
        from ouf_ingestion.checkpoint_history c
        where l.run_id=:run and l.reconciled_at is null and l.receipt_ack_at is null
          and c.run_id=l.run_id and c.sequence_no=l.sequence_no and c.partition_key=l.partition_key
          and c.checkpoint_json->>'proof'=:proof and c.checkpoint_json->>'grantHash'=:grant
          and c.checkpoint_json#>>'{head,outcomeHash}'=l.outcome_hash
        """).param("run",id(slot.lot(),"ingestionRunId")).param("proof",proof).param("grant",h(grant)).update()==1);
  }
}
