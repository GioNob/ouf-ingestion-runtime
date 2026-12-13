package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class PeriodicReservationRepository {
  private final JdbcClient db;

  PeriodicReservationRepository(JdbcClient db) { this.db = db; }

  @Transactional
  public boolean receive(PeriodicPreflight preflight) {
    var scope = preflight.scope();
    String tenant = str(scope, "tenant"), source = str(scope, "sourceId");
    RunStateRepository.lockAdmission(db);
    String name = PeriodicPreflight.name(scope);
    var current = db.sql("""
        select preflight_name,preflight_hash,conflict_hash,expires_at>clock_timestamp() as fresh
        from ouf_ingestion.periodic_reservation
        where tenant_id=:t and source_id=:s and checksum=:h for update
        """).param("t", tenant).param("s", source).param("h", preflight.checksum())
        .query().listOfRows().stream().findFirst();
    if (current.isPresent()) {
      var row = current.orElseThrow();
      if (row.get("conflict_hash") != null) return false;
      if (!name.equals(row.get("preflight_name")) || row.get("preflight_hash") != null) {
        if (preflight.hash().equals(row.get("preflight_hash"))) {
          require(Boolean.TRUE.equals(row.get("fresh")));
          return true;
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

  static final class Conflict extends IllegalArgumentException {}

  PeriodicPreflight read(JsonNode scope, boolean checked) {
    var proof=read(str(scope,"tenant"),str(scope,"sourceId"),PeriodicPreflight.checksum(scope),checked);
    if(!scope.equals(proof.scope()))throw new Conflict();
    return proof;
  }

  PeriodicPreflight read(String tenant,String source,String checksum,boolean checked) {
    return db.sql("""
        select preflight_json::text,preflight_hash,conflict_hash,
          expires_at>clock_timestamp() as fresh,checked_at is not null as checked,preflight_name
        from ouf_ingestion.periodic_reservation where tenant_id=:t and source_id=:s and checksum=:h
        """).param("t",tenant).param("s",source).param("h",checksum)
        .query((rs,n)->{
          if(rs.getString("conflict_hash")!=null)throw new Conflict();
          String stored=rs.getString(1);
          if(stored==null)throw new LotRuntime.Transient(null);
          require(rs.getBoolean("fresh"));
          if(checked && !rs.getBoolean("checked"))throw new LotRuntime.Transient(null);
          var proof=PeriodicPreflight.of(parse(stored.getBytes(StandardCharsets.UTF_8)));
          require(tenant.equals(str(proof.scope(),"tenant")) && source.equals(str(proof.scope(),"sourceId"))
              && checksum.equals(proof.checksum()) && proof.hash().equals(rs.getString(2))
              && PeriodicPreflight.name(proof.scope()).equals(rs.getString("preflight_name")));
          return proof;
        }).optional()
        .orElseThrow(() -> new LotRuntime.Transient(null));
  }

  void blockClaim(PeriodicPreflight proof) {
    RunStateRepository.lockAdmission(db);
    db.sql("""
        update ouf_ingestion.periodic_reservation set verification_block_code='ING_PERIODIC_AUTHORITY_DENIED',
          verification_generation=verification_generation+1,verification_until=null
        where preflight_name=:name and preflight_hash=:hash and verification_block_code is null
        """).param("name",PeriodicPreflight.name(proof.scope())).param("hash",proof.hash()).update();
  }

  void checked(PeriodicPreflight preflight) {
    int updated = db.sql("""
        update ouf_ingestion.periodic_reservation set checked_at=coalesce(checked_at,clock_timestamp())
        where preflight_name=:name and preflight_hash=:hash and conflict_hash is null and expires_at>clock_timestamp()
        """).param("name", PeriodicPreflight.name(preflight.scope())).param("hash", preflight.hash()).update();
    if(updated!=1){
      read(preflight.scope(),false); // Preserve a collision or expiry concurrent with CHECK.
      throw invalid();
    }
  }

  record Verification(long generation,int attempt) {}

  Optional<Verification> beginVerification(PeriodicPreflight preflight) {
    // The frozen P is the time ceiling, at most 24 h including an interrupted attempt.
    return db.sql("""
        update ouf_ingestion.periodic_reservation set verification_generation=verification_generation+1,
          verification_attempts=verification_attempts+1,
          verification_until=least(expires_at,clock_timestamp()+interval '2 minutes')
        where preflight_name=:name and preflight_hash=:hash and checked_at is not null
          and observed_publication is not null and not observed_disabled
          and conflict_hash is null and expires_at>clock_timestamp() and verification_block_code is null
          and verification_attempts<:limit and coalesce(verification_until,'-infinity')<=clock_timestamp()
          and coalesce(verification_retry_at,'-infinity')<=clock_timestamp()
        returning verification_generation,verification_attempts
        """).param("name",PeriodicPreflight.name(preflight.scope())).param("hash",preflight.hash())
        .param("limit",RetryPolicy.ATTEMPTS).query((rs,n)->new Verification(rs.getLong(1),rs.getInt(2))).optional();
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
    // V30 ignores publication_enabled. Park only at the explicit handover so a transient
    // suspension can still recover on a normal refresh, without clearing operator pauses.
    PeriodicScheduleRepository.enableWorker(db);
    db.sql("""
        update ouf_ingestion.ing_schedule as s set state='PAUSED'
        where s.state in ('ACTIVE','VERTICAL_ACTIVE') and
          (s.periodic_owned or ouf_ingestion.periodic_reserved(s.tenant_id,s.source_id,s.publication_checksum))
        """).update();
    var result = new ArrayList<>(MappingReservation.checksums(configured));
    result.addAll(db.sql("select distinct checksum from ouf_ingestion.periodic_reservation")
        .query(String.class).list());
    return result.stream().distinct().sorted().toList();
  }
}
