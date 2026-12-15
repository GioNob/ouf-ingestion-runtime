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
    return receive(preflight,null);
  }

  @Transactional
  public boolean receive(PeriodicPreflight preflight,String partition) {
    var scope = preflight.scope();
    String tenant = str(scope, "tenant"), source = str(scope, "sourceId");
    RunStateRepository.lockAdmission(db);
    String name = PeriodicPreflight.name(scope);
    var current = db.sql("""
        select preflight_name,preflight_hash,conflict_hash,to_jsonb(r)->>'csv_partition' as csv_partition,
               expires_at>clock_timestamp() as fresh
        from ouf_ingestion.periodic_reservation r
        where tenant_id=:t and source_id=:s and checksum=:h for update
        """).param("t", tenant).param("s", source).param("h", preflight.checksum())
        .query().listOfRows().stream().findFirst();
    if (current.isPresent()) {
      var row = current.orElseThrow();
      require(java.util.Objects.equals(partition,row.get("csv_partition")));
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
    // Same transaction and admission lock. The API path also runs on the V31 rollback fixture.
    if(partition!=null)require(db.sql("""
        update ouf_ingestion.periodic_reservation set csv_partition=:partition
        where preflight_name=:name and preflight_hash=:hash and csv_partition is null
        """).param("partition",partition).param("name",name).param("hash",preflight.hash()).update()==1);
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
        select preflight_json::text,preflight_hash from ouf_ingestion.periodic_reservation
        where preflight_name=:name and conflict_hash is null and expires_at>clock_timestamp()
          and (not :checked or checked_at is not null)
        """).param("name", PeriodicPreflight.name(scope)).param("checked", checked)
        .query((rs,n)->{
          var proof=PeriodicPreflight.of(parse(rs.getString(1).getBytes(StandardCharsets.UTF_8)));
          require(scope.equals(proof.scope()) && proof.hash().equals(rs.getString(2)));
          return proof;
        }).optional()
        .orElseThrow(() -> new LotRuntime.Transient(null));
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

  void checked(CsvPublication csv){
    require(db.sql("""
        update ouf_ingestion.periodic_reservation
        set checked_at=coalesce(checked_at,clock_timestamp()),csv_binding=cast(:binding as jsonb)
        where preflight_name=:name and preflight_hash=:hash and csv_partition=:partition
          and conflict_hash is null and expires_at>clock_timestamp() and verification_block_code is null
          and (csv_binding is null or csv_binding=cast(:binding as jsonb))
        """).param("name",PeriodicPreflight.name(csv.proof().scope())).param("hash",csv.proof().hash())
        .param("partition",csv.partition()).param("binding",csv.binding().toString()).update()==1);
  }

  Optional<JsonNode> nextCsv(String tenant,String after){
    return db.sql("""
        select (preflight_json->'scope')::text from ouf_ingestion.periodic_reservation
        where tenant_id=:tenant and preflight_name>:after and csv_binding is not null
          and csv_activated_at is null and conflict_hash is null and verification_block_code is null
          and expires_at>clock_timestamp() order by preflight_name limit 1
        """).param("tenant",tenant).param("after",after)
        .query((rs,n)->parse(rs.getString(1).getBytes(StandardCharsets.UTF_8))).optional();
  }

  CsvPublication csv(JsonNode scope,String partition){
    return db.sql("""
        select preflight_json::text,preflight_hash,csv_binding::text from ouf_ingestion.periodic_reservation
        where preflight_name=:name and csv_partition=:partition and csv_binding is not null
          and conflict_hash is null and verification_block_code is null and expires_at>clock_timestamp()
        """).param("name",PeriodicPreflight.name(scope)).param("partition",partition).query((rs,n)->{
          var proof=PeriodicPreflight.of(parse(rs.getString(1).getBytes(StandardCharsets.UTF_8)));
          require(scope.equals(proof.scope()) && proof.hash().equals(rs.getString(2)));
          return new CsvPublication(proof,partition,parse(rs.getString(3).getBytes(StandardCharsets.UTF_8)));
        }).optional().orElseThrow(LotJson::invalid);
  }

  void activated(CsvPublication csv){
    require(db.sql("""
        update ouf_ingestion.periodic_reservation set csv_activated_at=coalesce(csv_activated_at,clock_timestamp())
        where preflight_name=:name and preflight_hash=:hash and csv_partition=:partition
          and csv_binding=cast(:binding as jsonb) and conflict_hash is null and verification_block_code is null
          and expires_at>clock_timestamp()
        """).param("name",PeriodicPreflight.name(csv.proof().scope())).param("hash",csv.proof().hash())
        .param("partition",csv.partition()).param("binding",csv.binding().toString()).update()==1);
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
    var result = new ArrayList<>(MappingReservation.checksums(configured));
    result.addAll(db.sql("select distinct checksum from ouf_ingestion.periodic_reservation")
        .query(String.class).list());
    return result.stream().distinct().sorted().toList();
  }
}
