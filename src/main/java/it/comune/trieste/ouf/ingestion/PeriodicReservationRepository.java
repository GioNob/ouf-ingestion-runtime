package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.HashSet;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class PeriodicReservationRepository {
  // Also recognize blocks written after V37 by a worker still on the previous version.
  static final String RETRYABLE_BLOCK=java.util.stream.IntStream.range(400,600)
      .filter(RetryPolicy::waitForService).mapToObj(status->Integer.toString(status))
      .collect(java.util.stream.Collectors.joining("|","^ING_ACTIVATION_GATEWAY_(",")$"));
  @org.springframework.beans.factory.annotation.Value("${ouf.ingestion.codelist-v1-enabled:false}")
  private boolean codelists;
  private final JdbcClient db;

  PeriodicReservationRepository(JdbcClient db) { this.db = db; }

  // SQL can wait for another writer. Recheck the live member inside the transaction after the wait,
  // so a policy change rolls the effects back, including an emission or a conflict.
  @Transactional
  public boolean receiveCsv(PeriodicPreflight proof,String partition,long until,boolean exchange,Runnable authorize){
    boolean accepted=exchange?exchange(proof,partition,until):receive(proof,partition,until);
    authorize.run();
    return accepted;
  }

  @Transactional
  public void checkedCsv(CsvPublication csv,long until,boolean exchange,Runnable authorize){
    if(exchange)checkedExchange(csv,until);
    else checked(csv,until);
    authorize.run();
  }

  @Transactional
  public void activateCsv(CsvPublication csv,Runnable authorize){
    activated(csv);
    authorize.run();
  }

  @Transactional
  public boolean exchange(PeriodicPreflight proof,String partition,long until){
    CodelistV2Exchange.preflight(proof.body());
    RunStateRepository.lockAdmission(db);
    String name=PeriodicPreflight.name(proof.scope());
    if(!receive(proof,partition,until))return false;
    db.sql("""
        insert into ouf_ingestion.codelist_emission(preflight_name,digest,body,ack)
        values(:name,:hash,cast(:body as jsonb),jsonb_build_object('preflightHash',cast(:hash as text)))
        on conflict do nothing
        """).param("name",name).param("hash",proof.hash()).param("body",proof.body().toString()).update();
    return true;
  }

  boolean replay(PeriodicPreflight proof,String installed){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_preflight_state h
          join ouf_ingestion.periodic_reservation r using(preflight_name)
          where h.state='PREVIOUS' and h.preflight_hash=:hash and h.preflight_name=:name
            and h.preflight_json=cast(:body as jsonb) and r.preflight_json->>'gatewayCertificateSha256'=:installed)
        """).param("name",PeriodicPreflight.name(proof.scope())).param("hash",proof.hash())
        .param("body",proof.body().toString()).param("installed",installed).query(Boolean.class).single();
  }

  // The caller holds the admission lock and the reservation row. CURRENT or VERIFYING
  // becomes PREVIOUS, and the replacement starts in VERIFYING. No retry clock moves.
  private boolean replace(String name,PeriodicPreflight old,PeriodicPreflight proof){
    if(proof.certificate().equals(old.certificate()) && replay(proof,old.certificate()))return true;
    switch(old.changeTo(proof)){
      case REPEAT -> {return true;}
      case CONFLICT -> {return false;}
      case ROTATE -> {
        if(db.sql("""
            select exists(select 1 from ouf_ingestion.periodic_preflight_history
              where preflight_name=:name and preflight_json->>'gatewayCertificateSha256'=:cert)
            """).param("name",name).param("cert",proof.certificate()).query(Boolean.class).single())return false;
      }
      case RENEW -> { }
    }
    int changed=db.sql("""
        with previous as (
          select preflight_name,preflight_hash,preflight_json,grant_request_hash
          from ouf_ingestion.periodic_reservation where preflight_name=:name and preflight_hash=:old
        ), changed as (
          update ouf_ingestion.periodic_reservation set preflight_json=cast(:body as jsonb),preflight_hash=:hash,
            expires_at=:expiry,checked_at=null,verification_generation=verification_generation+1,
            verification_block_code=null,verification_until=null,grant_request_hash=null
          where preflight_name=:name and preflight_hash=:old
            and :expiry>clock_timestamp() and :expiry<=clock_timestamp()+interval '24 hours'
            and conflict_hash is null and not observed_disabled
            and (verification_block_code is null or verification_block_code='ING_PERIODIC_VERIFICATION_EXHAUSTED'
              or verification_block_code ~ :recoverableBlock)
          returning preflight_name
        )
        insert into ouf_ingestion.periodic_preflight_history(preflight_name,preflight_hash,preflight_json,request_hash)
        select preflight_name,preflight_hash,preflight_json,grant_request_hash
        from previous join changed using(preflight_name)
        """).param("recoverableBlock",RETRYABLE_BLOCK).param("name",name).param("old",old.hash()).param("hash",proof.hash())
        .param("body",new String(canonical(proof.body()),StandardCharsets.UTF_8))
        .param("expiry",proof.expiresAt().atOffset(ZoneOffset.UTC)).update();
    if(changed==0)return false;
    PeriodicScheduleRepository.enableWorker(db);
    db.sql("""
        with disabled as (
          update ouf_ingestion.ing_schedule set publication_enabled=false,periodic_verified_until=null,
            lease_owner=null,lease_until=null,lock_version=lock_version+1
          where periodic_owned and tenant_id=:tenant and source_id=:source and publication_checksum=:checksum
          returning schedule_id
        ), active as (
          select run_id from ouf_ingestion.periodic_slot join disabled using(schedule_id)
          where reconciled_at is null
        ), released as (
          update ouf_ingestion.ing_partition set lease_until=clock_timestamp()
          where run_id in (select run_id from active) and lease_until>clock_timestamp()
        )
        update ouf_ingestion.api_cursor set lease_until=clock_timestamp()
        where writer_run in (select run_id from active) and lease_until>clock_timestamp()
        """).param("tenant",str(proof.scope(),"tenant")).param("source",str(proof.scope(),"sourceId"))
        .param("checksum",proof.checksum()).update();
    return true;
  }

  @Transactional
  public boolean receive(PeriodicPreflight preflight) {
    return receive(preflight,null,0);
  }

  @Transactional
  public boolean receive(PeriodicPreflight preflight,String partition,long validUntil) {
    var scope = preflight.scope();
    String tenant = str(scope, "tenant"), source = str(scope, "sourceId");
    RunStateRepository.lockAdmission(db);
    if(partition!=null){
      require(System.currentTimeMillis()<validUntil);
      require(db.sql("""
          select not exists(select 1 from ouf_ingestion.periodic_reservation
            where tenant_id=:t and source_id=:s and csv_partition is null)
          """).param("t",tenant).param("s",source).query(Boolean.class).single());
    }else {
      require(!csvSource(tenant,source));
      if(db.sql("""
          select exists(select 1 from ouf_ingestion.periodic_reservation
            where tenant_id=:t and source_id=:s and checksum<>:checksum and preflight_hash is not null)
          """).param("t",tenant).param("s",source).param("checksum",preflight.checksum()).query(Boolean.class).single())
        return false;
    }
    String name = PeriodicPreflight.name(scope);
    var current = db.sql("""
        select preflight_name,preflight_hash,preflight_json::text as body,conflict_hash,
               to_jsonb(r)->>'csv_partition' as csv_partition,
               to_jsonb(r)->>'csv_renewal_hash' as renewal_hash,
               expires_at>clock_timestamp() as fresh
        from ouf_ingestion.periodic_reservation r
        where tenant_id=:t and source_id=:s and checksum=:h for update
        """).param("t", tenant).param("s", source).param("h", preflight.checksum())
        .query().listOfRows().stream().findFirst();
    if (current.isPresent()) {
      var row = current.orElseThrow();
      require(java.util.Objects.equals(partition,row.get("csv_partition")));
      if (row.get("conflict_hash") != null) return false;
      if(partition==null && !name.equals(row.get("preflight_name")))return false;
      if (!name.equals(row.get("preflight_name")) || row.get("preflight_hash") != null) {
        if(partition!=null && name.equals(row.get("preflight_name")) && row.get("body")!=null
            && (row.get("renewal_hash")!=null || !preflight.hash().equals(row.get("preflight_hash")))){
          var original=PeriodicPreflight.of(parse(((String)row.get("body")).getBytes(StandardCharsets.UTF_8)),codelists);
          require(original.hash().equals(row.get("preflight_hash")));
          if(original.sameCsvMandate(preflight)){
            // Before the first CHECK there is no frozen binding. Afterwards the
            // command, the activation and all receipts still refer to the first hash.
            return db.sql("""
                update ouf_ingestion.periodic_reservation set
                  preflight_json=case when checked_at is null then cast(:body as jsonb) else preflight_json end,
                  preflight_hash=case when checked_at is null then :hash else preflight_hash end,
                  csv_owner_hash=case when checked_at is null then :hash else preflight_hash end,
                  expires_at=case when checked_at is null then :expiry else expires_at end,
                  csv_renewal=case when checked_at is not null then cast(:body as jsonb) end,
                  csv_renewal_hash=case when checked_at is not null then :hash end,
                  csv_renewal_until=case when checked_at is not null then :expiry end,
                  csv_renewal_checked_at=case when csv_renewal_hash=:hash then csv_renewal_checked_at end
                where preflight_name=:name and verification_block_code is null
                  and (checked_at is null or csv_owner_hash=preflight_hash)
                  and (:expiry>coalesce(csv_renewal_until,expires_at) or csv_renewal_hash=:hash)
                  and :expiry>clock_timestamp() and :expiry<=clock_timestamp()+interval '24 hours'
                  and clock_timestamp()<to_timestamp(:until/1000.0)
                """).param("name",name).param("hash",preflight.hash()).param("body",preflight.body().toString())
                .param("expiry",preflight.expiresAt().atOffset(ZoneOffset.UTC)).param("until",validUntil).update()==1;
          }
        }
        if (preflight.hash().equals(row.get("preflight_hash"))) {
          require(Boolean.TRUE.equals(row.get("fresh")));
          if(partition!=null)require(db.sql("""
              update ouf_ingestion.periodic_reservation set csv_owner_hash=preflight_hash
              where preflight_name=:name and checked_at is null and csv_owner_hash is null
                and clock_timestamp()<to_timestamp(:until/1000.0)
              """).param("name",name).param("until",validUntil).update()==1 || confirmed(preflight.scope()));
          return true;
        }
        if(partition==null && name.equals(row.get("preflight_name")) && row.get("body")!=null){
          var original=PeriodicPreflight.of(parse(((String)row.get("body")).getBytes(StandardCharsets.UTF_8)),true);
          require(original.hash().equals(row.get("preflight_hash")));
          return replace(name,original,preflight);
        }
        db.sql("""
            update ouf_ingestion.periodic_reservation set conflict_hash=:conflict
            where tenant_id=:t and source_id=:s and checksum=:h
            """).param("t", tenant).param("s", source).param("h", preflight.checksum())
            .param("conflict", preflight.hash()).update();
        return false;
      }
    }

    // P asserts newPractice. Independently refuse to take over existing work or history.
    require(db.sql("""
        select not exists(select 1 from ouf_ingestion.ing_run where source_id=:s)
           and not exists(select 1 from ouf_ingestion.api_cursor where source_id=:s)
           and not exists(select 1 from ouf_ingestion.api_time_zero where source_id=:s)
           and not exists(select 1 from ouf_ingestion.ing_schedule where source_id=:s
             and (tenant_id<>:t or lease_until>clock_timestamp()))
        """).param("t", tenant).param("s", source).query(Boolean.class).single());
    int saved = db.sql("""
        insert into ouf_ingestion.periodic_reservation
          (tenant_id,source_id,checksum,preflight_name,preflight_json,preflight_hash,expires_at)
        select :t,:s,:h,:name,cast(:body as jsonb),:hash,:expiry
        where :expiry>clock_timestamp() and :expiry<=clock_timestamp()+interval '24 hours'
        on conflict (tenant_id,source_id,checksum) do update set
          preflight_json=excluded.preflight_json,preflight_hash=excluded.preflight_hash,expires_at=excluded.expires_at
        where periodic_reservation.preflight_name=excluded.preflight_name
          and periodic_reservation.preflight_json is null and periodic_reservation.conflict_hash is null
        """).param("t", tenant).param("s", source).param("h", preflight.checksum())
        .param("name", name).param("body", new String(canonical(preflight.body()), StandardCharsets.UTF_8))
        .param("hash", preflight.hash()).param("expiry", OffsetDateTime.ofInstant(preflight.expiresAt(), ZoneOffset.UTC))
        .update();
    require(saved == 1);
    // Same transaction and admission lock. The API path also runs on the V31 rollback fixture.
    if(partition!=null)require(db.sql("""
        update ouf_ingestion.periodic_reservation set csv_partition=:partition,csv_owner_hash=preflight_hash
        where preflight_name=:name and preflight_hash=:hash and csv_partition is null
          and clock_timestamp()<to_timestamp(:until/1000.0)
        """).param("until",validUntil).param("partition",partition).param("name",name).param("hash",preflight.hash()).update()==1);
    return true;
  }

  @Transactional
  public void observe(PublishedActivation activation, JsonNode scope) {
    RunStateRepository.lockAdmission(db);
    db.sql("""
        insert into ouf_ingestion.periodic_reservation
          (tenant_id,source_id,checksum,preflight_name,observed_sequence,observed_publication,observed_disabled)
        values (:t,:s,:h,:name,:seq,:publication,:disabled)
        on conflict (tenant_id,source_id,checksum) do update set
          observed_sequence=excluded.observed_sequence,
          observed_publication=excluded.observed_publication,
          observed_disabled=periodic_reservation.observed_disabled or excluded.observed_disabled
            or (periodic_reservation.observed_publication is not null
                and periodic_reservation.observed_publication<>excluded.observed_publication)
        where periodic_reservation.observed_sequence is null or periodic_reservation.observed_sequence<=excluded.observed_sequence
        """).param("t", activation.tenantId()).param("s", activation.sourceId())
        .param("h", activation.execution().checksum()).param("name", PeriodicPreflight.name(scope))
        .param("seq",activation.sequence()).param("publication",activation.publicationId())
        .param("disabled",!activation.enabled()).update();
  }

  PeriodicPreflight read(JsonNode scope, boolean checked) {
    return db.sql("""
        select coalesce(to_jsonb(r)->>'csv_renewal',preflight_json::text),
               coalesce(to_jsonb(r)->>'csv_renewal_hash',preflight_hash)
        from ouf_ingestion.periodic_reservation r
        where preflight_name=:name and conflict_hash is null
          and coalesce(cast(to_jsonb(r)->>'csv_renewal_until' as timestamptz),expires_at)>clock_timestamp()
          and (to_jsonb(r)->>'csv_partition' is not null or
            not observed_disabled and verification_block_code is distinct from 'ING_PERIODIC_PUBLICATION_DISABLED')
          and (not :checked or checked_at is not null and
            (to_jsonb(r)->>'csv_renewal_hash' is null or to_jsonb(r)->>'csv_renewal_checked_at' is not null))
        """).param("name", PeriodicPreflight.name(scope)).param("checked", checked)
        .query((rs,n)->{
          var proof=PeriodicPreflight.of(parse(rs.getString(1).getBytes(StandardCharsets.UTF_8)),codelists);
          require(scope.equals(proof.scope()) && proof.hash().equals(rs.getString(2)));
          return proof;
        }).optional()
        .orElseThrow(() -> new LotRuntime.Transient(null));
  }

  @Transactional
  public JsonNode attest(PeriodicPreflight proof,boolean exchange,java.util.function.Supplier<JsonNode> write){
    // Lock before the journal write. A crash before SQL commit leaves an idempotent CHECK to replay.
    checked(proof);
    var result=write.get();
    if(exchange)markEmission(proof);
    return result;
  }

  private void markEmission(PeriodicPreflight proof){
    if(proof.body().has("extensions"))db.sql("""
        update ouf_ingestion.codelist_emission set checked_at=coalesce(checked_at,clock_timestamp())
        where preflight_name=:name and digest=:hash
        """).param("name",PeriodicPreflight.name(proof.scope())).param("hash",proof.hash()).update();
  }
  @Transactional
  void checkedExchange(PeriodicPreflight preflight){
    checked(preflight);
    markEmission(preflight);
  }
  void checked(PeriodicPreflight preflight) {
    int updated = db.sql("""
        update ouf_ingestion.periodic_reservation set checked_at=coalesce(checked_at,clock_timestamp())
        where preflight_name=:name and preflight_hash=:hash and conflict_hash is null and expires_at>clock_timestamp()
        """).param("name", PeriodicPreflight.name(preflight.scope())).param("hash", preflight.hash()).update();
    require(updated == 1);
  }

  // Keep the discriminator even after expiry or conflict: never fall through to local legacy files.
  boolean csvReserved(JsonNode scope){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_reservation
          where preflight_name=:name and csv_partition is not null)
        """).param("name",PeriodicPreflight.name(scope)).query(Boolean.class).single();
  }

  boolean confirmed(JsonNode scope){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_reservation
          where preflight_name=:name and csv_partition is not null and csv_owner_hash=preflight_hash
          and conflict_hash is null and verification_block_code is null
          and coalesce(csv_renewal_until,expires_at)>clock_timestamp())
        """).param("name",PeriodicPreflight.name(scope)).query(Boolean.class).single();
  }

  // Keep expired reservations for vetoes and receipt reconciliation. A lookup
  // has no bundle selector of its own. Resolve the saved event when present.
  boolean csvSource(String tenant,String source){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_reservation r
          where tenant_id=:t and source_id=:s and to_jsonb(r)->>'csv_partition' is not null)
        """).param("t",tenant).param("s",source).query(Boolean.class).single();
  }

  boolean confirmedSource(String tenant,String source){
    return db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_reservation
          where tenant_id=:t and source_id=:s and csv_partition is not null and csv_owner_hash=preflight_hash)
        """).param("t",tenant).param("s",source).query(Boolean.class).single();
  }

  PeriodicPreflight control(JsonNode event,boolean positive){
    return db.sql("""
        select preflight_name,preflight_json::text,preflight_hash,checksum,csv_binding::text
        from ouf_ingestion.periodic_reservation
        where tenant_id=:t and source_id=:s and csv_partition is not null and csv_owner_hash=preflight_hash
          and preflight_json->'scope'->>'bundleRef'=:bundle
          and (not :positive or (csv_binding is not null and conflict_hash is null
            and verification_block_code is null and coalesce(csv_renewal_until,expires_at)>clock_timestamp()))
        """).param("t",str(event,"tenant")).param("s",str(event,"sourceId"))
        .param("bundle",str(event,"bundleRef")).param("positive",positive).query((rs,n)->{
          var p=PeriodicPreflight.of(parse(rs.getString(2).getBytes(StandardCharsets.UTF_8)),codelists);
          require(PeriodicPreflight.name(p.scope()).equals(rs.getString(1)) && p.hash().equals(rs.getString(3))
              && p.checksum().equals(rs.getString(4)));
          for(String field:List.of("tenant","sourceId","bundleRef"))
            require(event.required(field).equals(p.scope().required(field)));
          if(positive){
            var binding=parse(rs.getString(5).getBytes(StandardCharsets.UTF_8));
            require(event.required("version").equals(binding.at("/fileProof/onboardingVersionId"))
                && event.required("configRevision").equals(binding.required("configRevision")));
          }
          return p;
        }).optional().orElseThrow(LotJson::invalid);
  }

  @Transactional
  void checkedExchange(CsvPublication csv,long validUntil){
    checked(csv,validUntil);
    markEmission(csv.proof());
  }
  /** Only the time of the confirmation is over. The same file is confirmed again. */
  static final class ConfirmationExpired extends RuntimeException {
    ConfirmationExpired(){super("ING_CSV_CONFIRMATION_EXPIRED");}
  }
  void checked(CsvPublication csv,long validUntil){
    int updated=db.sql("""
        update ouf_ingestion.periodic_reservation
        set checked_at=coalesce(checked_at,clock_timestamp()),csv_binding=cast(:binding as jsonb),
            csv_renewal_checked_at=case when csv_renewal_hash=:hash
              then coalesce(csv_renewal_checked_at,clock_timestamp()) end
        where preflight_name=:name and coalesce(csv_renewal_hash,preflight_hash)=:hash and csv_partition=:partition
          and conflict_hash is null and coalesce(csv_renewal_until,expires_at)>clock_timestamp() and verification_block_code is null
          and csv_owner_hash=preflight_hash and clock_timestamp()<to_timestamp(:until/1000.0)
          and (csv_binding is null or csv_binding=cast(:binding as jsonb))
        """).param("name",PeriodicPreflight.name(csv.proof().scope())).param("hash",csv.proof().hash())
        .param("partition",csv.partition()).param("binding",csv.binding().toString()).param("until",validUntil).update();
    if(updated==1)return;
    // Time alone refuses nothing. Everything else that differs is a refusal.
    require(db.sql("""
        select exists(select 1 from ouf_ingestion.periodic_reservation
          where preflight_name=:name and coalesce(csv_renewal_hash,preflight_hash)=:hash and csv_partition=:partition
            and conflict_hash is null and verification_block_code is null and csv_owner_hash=preflight_hash
            and (csv_binding is null or csv_binding=cast(:binding as jsonb)))
        """).param("name",PeriodicPreflight.name(csv.proof().scope())).param("hash",csv.proof().hash())
        .param("partition",csv.partition()).param("binding",csv.binding().toString()).query(Boolean.class).single());
    throw new ConfirmationExpired();
  }

  /** The CSV reservations not yet activated and with a valid proof, by name. A renewed one comes back into the list. */
  List<JsonNode> waitingCsv(String tenant,String after,int size){
    var found=new ArrayList<JsonNode>();
    // A full page as long as there are others: a reservation that cannot be read does not hide those after it.
    while(found.size()<size){
      var rows=waitingRows(tenant,after,CsvAdmissions.PAGE);
      for(var row:rows){
        after=row.name;
        try{
          var scope=parse(row.scope.getBytes(StandardCharsets.UTF_8));
          str(scope,"tenant");
          str(scope,"sourceId");
          str(scope,"bundleRef");
          require(PeriodicPreflight.name(scope).equals(row.name));
          found.add(scope);
          if(found.size()==size)return found;
        }catch(IllegalArgumentException | NullPointerException unreadable){
          if(firstWarning(row.name))
            LOG.atError().addKeyValue("event","ING_RESERVATION_UNREADABLE").addKeyValue("reservation",row.name)
                .log("A reservation cannot be read: it is not admitted, the others go on");
        }
      }
      if(rows.size()<CsvAdmissions.PAGE)break;
    }
    return found;
  }
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(PeriodicReservationRepository.class);
  // Keep a bounded sample even when the entire backlog is malformed.
  private final HashSet<String> unreadableNames=new HashSet<>();
  private synchronized boolean firstWarning(String name){
    return unreadableNames.size()<64 && unreadableNames.add(name);
  }
  private record Waiting(String name,String scope){}
  private List<Waiting> waitingRows(String tenant,String after,int size){
    return db.sql("""
        select preflight_name,(preflight_json->'scope')::text from ouf_ingestion.periodic_reservation
        where tenant_id=:tenant and preflight_name>:after and csv_binding is not null
          and csv_owner_hash=preflight_hash and csv_activated_at is null and conflict_hash is null and verification_block_code is null
          and coalesce(csv_renewal_until,expires_at)>clock_timestamp() order by preflight_name limit :size
        """).param("tenant",tenant).param("after",after).param("size",size)
        .query((rs,n)->new Waiting(rs.getString(1),rs.getString(2))).list();
  }

  CsvPublication csv(JsonNode scope,String partition){
    return db.sql("""
        select preflight_json::text,preflight_hash,csv_binding::text,
               coalesce(csv_renewal_until,expires_at)>clock_timestamp() or csv_activated_at is not null
        from ouf_ingestion.periodic_reservation
        where preflight_name=:name and csv_partition=:partition and csv_binding is not null and csv_owner_hash=preflight_hash
          and csv_binding->>'stagingHash' is not null
          and conflict_hash is null and verification_block_code is null
        """).param("name",PeriodicPreflight.name(scope)).param("partition",partition).query((rs,n)->{
          var proof=PeriodicPreflight.of(parse(rs.getString(1).getBytes(StandardCharsets.UTF_8)),codelists);
          require(scope.equals(proof.scope()) && proof.hash().equals(rs.getString(2)));
          // Time alone refuses nothing: Onboarding renews the proof of a file that is still approved.
          if(!rs.getBoolean(4))throw new LotRuntime.Transient(null);
          return new CsvPublication(proof,partition,parse(rs.getString(3).getBytes(StandardCharsets.UTF_8)));
        }).optional().orElseThrow(LotJson::invalid);
  }

  void activated(CsvPublication csv){
    require(db.sql("""
        update ouf_ingestion.periodic_reservation set csv_activated_at=coalesce(csv_activated_at,clock_timestamp())
        where preflight_name=:name and preflight_hash=:hash and csv_partition=:partition
          and csv_owner_hash=preflight_hash and csv_binding=cast(:binding as jsonb) and conflict_hash is null and verification_block_code is null
          and coalesce(csv_renewal_until,expires_at)>clock_timestamp()
        """).param("name",PeriodicPreflight.name(csv.proof().scope())).param("hash",csv.proof().hash())
        .param("partition",csv.partition()).param("binding",csv.binding().toString()).update()==1);
  }

  record Verification(long generation,int attempt) {}

  /**
   * One attempt, debited before I/O. The frozen P is the time ceiling of the attempt, never of the retries:
   * after 128 attempts or 24 hours each claim is a probe every 15 minutes, until an answer or a definitive refusal.
   */
  Optional<Verification> beginVerification(PeriodicPreflight preflight) {
    return db.sql("""
        update ouf_ingestion.periodic_reservation set verification_generation=verification_generation+1,
          verification_started_at=coalesce(verification_started_at,clock_timestamp()),
          verification_retry_at=case when verification_attempts>=:limit or verification_started_at<=clock_timestamp()-interval '24 hours'
            then clock_timestamp()+:probe*interval '1 second' else verification_retry_at end,
          verification_attempts=verification_attempts+1,verification_block_code=null,
          verification_until=least(expires_at,clock_timestamp()+interval '2 minutes')
        where preflight_name=:name and preflight_hash=:hash and checked_at is not null
          and observed_publication is not null and not observed_disabled
          and conflict_hash is null and expires_at>clock_timestamp()
          and (verification_block_code is null or verification_block_code='ING_PERIODIC_VERIFICATION_EXHAUSTED'
            or verification_block_code ~ :recoverableBlock)
          and coalesce(verification_until,'-infinity')<=clock_timestamp()
          and coalesce(verification_retry_at,'-infinity')<=clock_timestamp()
        returning verification_generation,verification_attempts
        """).param("recoverableBlock",RETRYABLE_BLOCK).param("limit",RetryPolicy.ATTEMPTS)
        .param("probe",CodelistExchange.PROBE_SECONDS)
        .param("name",PeriodicPreflight.name(preflight.scope())).param("hash",preflight.hash())
        .query((rs,n)->new Verification(rs.getLong(1),rs.getInt(2))).optional();
  }

  boolean reserved(String tenant, String source, String checksum) {
    return db.sql("select ouf_ingestion.periodic_reserved(:t,:s,:h)")
        .param("t", tenant).param("s", source).param("h", checksum, java.sql.Types.VARCHAR)
        .query(Boolean.class).single();
  }

  /** Exact predecessor configuration, after admissions stop and leases/candidates drain. */
  @Transactional
  public List<String> predecessorChecksums(String configured) {
    RunStateRepository.lockAdmission(db);
    require(db.sql("""
        select not exists(select 1 from ouf_ingestion.ing_schedule s
          where (s.periodic_owned and s.publication_enabled)
            or (s.lease_until>clock_timestamp() and
              (s.periodic_owned or ouf_ingestion.periodic_reserved(s.tenant_id,s.source_id,s.publication_checksum))))
          and not exists(select 1 from ouf_ingestion.periodic_reservation where verification_until>clock_timestamp())
          and not exists(select 1 from ouf_ingestion.ing_run r
            where ouf_ingestion.periodic_reserved(r.tenant_id,r.source_id,r.bundle_checksum)
              and r.state not in ('SUCCEEDED','COMPLETED_WITH_WARNINGS','FAILED','ABORTED'))
        """).query(Boolean.class).single());
    var result = new ArrayList<>(MappingReservation.checksums(configured));
    result.addAll(db.sql("select distinct checksum from ouf_ingestion.periodic_reservation")
        .query(String.class).list());
    return result.stream().distinct().sorted().toList();
  }
}
