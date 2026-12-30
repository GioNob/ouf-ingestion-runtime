package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

/** Dedicated synthetic DB only. Retain the completed snapshot and immutable receipt for the predecessor. */
@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class LotCheckpointPostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcClient db;
  @Autowired VerticalCursorRepository cursors;
  @Autowired TransactionTemplate tx;

  private static void waits(org.junit.jupiter.api.function.Executable action){
    var failure=assertThrows(RuntimeException.class,action);
    assertFalse(LotFailure.of(failure).definitive(),failure::toString);
  }

  @Test void nativeSnapshotRollbackFenceAndLostResponse(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory){
    UUID schedule=UUID.randomUUID(),publication=UUID.randomUUID(),run=UUID.randomUUID();
    com.fasterxml.jackson.databind.node.ObjectNode lot=LotVectors.fixture("esempi/esito").required("lot").deepCopy();
    lot.put("ingestionRunId",run.toString()).put("partitionKey","default");
    var scope=lot.required("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId"),worker=UUID.randomUUID().toString();
    var ref=str(scope,"bundleRef").split(":",3);
    var config=new HashMap<String,Object>();
    config.put("adapterId",VerticalSourceAdapter.ID);
    config.put("adapterProfileRef","adapter://vertical-source/1");
    config.put("publicationId",publication.toString());
    config.put("identityFields",List.of("id"));
    config.put("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));
    config.put("extractionProfile",Map.of("sync",Map.of("mode","CURSOR","deltaModes",List.of("SNAPSHOT","CURSOR"),
        "pageSize",10,"bootstrap","SNAPSHOT","deletions","EXPLICIT","maxLateness","PT10M","epoch","synthetic","retention","P7D")));
    config.put("syncProfile",Map.of("bootstrap","FULL_SNAPSHOT","incremental","CHANGE_TOKEN","pageSize",10,
        "pollInterval","PT1M","operationalPolicy",Map.of("sourceTimeoutSeconds",20)));
    String fields=VerticalCanonicalJson.hash(arr());
    config.put("readParameters",Map.of("api",Map.of("collection","synthetic","schemaVersion","prisma-projection-1","fieldsSha256",fields,
        "deltaMode","CURSOR","pageSize",10)));
    var bundle=new ExecutionBundle(ref[0],ref[1],ref[2],source,VerticalSourceAdapter.MODE,"gateway://sources/synthetic",config);
    db.sql("""
        insert into ouf_ingestion.ing_schedule(schedule_id,tenant_id,source_id,interval_seconds,next_run_at,
          publication_id,publication_enabled,discovery_verified_at) values(:i,:t,:s,60,'infinity',:p,true,clock_timestamp())
        """).param("i",schedule).param("t",tenant).param("s",source).param("p",publication).update();
    db.sql("""
        insert into ouf_ingestion.ing_run(run_id,source_id,tenant_id,bundle_id,bundle_version,bundle_checksum,mode,phase,state,
          correlation_id,schedule_id,publication_id) values(:r,:s,:t,:bundle,'1',:h,'FULL_SNAPSHOT','FULL_SNAPSHOT',
          'RUNNING',:c,:schedule,:pub)
        """).param("r",run).param("s",source).param("t",tenant).param("bundle",bundle.bundleId()).param("h",bundle.checksum())
        .param("c",run.toString()).param("schedule",schedule).param("pub",publication).update();
    db.sql("""
        insert into ouf_ingestion.ing_partition(run_id,partition_key,state) values(:r,'default','RUNNING')
        """).param("r",run).update();
    var grant=obj().put("scopeId",run.toString()).put("snapshotGeneration",1)
        .put("expiresAt",java.time.Instant.now().plusSeconds(240).toString());
    grant.set("lot",lot);
    // The proof of the owners is over: a wait that writes nothing. A grant of another lot stays a refusal.
    var expired=grant.deepCopy().put("expiresAt",java.time.Instant.now().minusSeconds(1).toString());
    waits(()->cursors.claimLot(lot,expired,bundle,worker,null));
    assertEquals(0L,db.sql("select count(*) from ouf_ingestion.api_cursor where scope_id=:s").param("s",run).query(Long.class).single());
    var foreign=expired.deepCopy();
    foreign.withObject("/lot").put("lotId",UUID.randomUUID().toString());
    assertThrows(IllegalArgumentException.class,()->cursors.claimLot(lot,foreign,bundle,worker,null));
    var stale=cursors.claimLot(lot,grant,bundle,worker,null);
    assertEquals(stale,cursors.claimLot(lot,grant,bundle,worker,stale));
    assertThrows(LotRuntime.Transient.class,()->cursors.claimLot(lot,grant,bundle,"other",null));
    var state=LotRecovery.ready(lot,directory);
    String proof=LotRuntime.checkpointProof(state);
    assertEquals(2,state.at("/rows/0/items").size());
    var incomplete=state.deepCopy();
    incomplete.withObject("/jobs/item-1").remove("definitive");
    assertThrows(IllegalArgumentException.class,()->LotRuntime.checkpointProof(incomplete));
    db.sql("update ouf_ingestion.ing_partition set lease_until=clock_timestamp() where run_id=:r").param("r",run).update();
    assertThrows(IllegalStateException.class,()->cursors.checkLot(lot,grant,bundle,stale));
    db.sql("update ouf_ingestion.api_cursor set lease_until=clock_timestamp() where scope_id=:s").param("s",run).update();
    var lease=cursors.claimLot(lot,grant,bundle,worker,null);
    assertTrue(lease.generation()>stale.generation() && lease.claim().generation()>stale.claim().generation());
    var wrongCursor=new VerticalCursorRepository.Lease(lease.scope(),tenant,stale.generation(),lease.claim());
    var wrongPartition=new VerticalCursorRepository.Lease(lease.scope(),tenant,lease.generation(),stale.claim());
    for(var lost:List.of(wrongCursor,wrongPartition,stale))
      assertThrows(IllegalStateException.class,()->cursors.commitLot(state,grant,bundle,proof,lost));
    tx.executeWithoutResult(status->{cursors.commitLot(state,grant,bundle,proof,lease);status.setRollbackOnly();});
    assertEquals(0,cursors.state(lease).confirmed());
    assertNull(cursors.state(lease).cursor());
    waits(()->cursors.commitLot(state,expired,bundle,proof,lease));
    assertThrows(IllegalArgumentException.class,()->cursors.commitLot(state,foreign,bundle,proof,lease));
    assertEquals(0,cursors.state(lease).confirmed());
    assertEquals(0L,db.sql("select count(*) from ouf_ingestion.checkpoint_history where run_id=:r").param("r",run).query(Long.class).single());
    // With a live proof the same lot goes on from where it was.
    cursors.commitLot(state,grant,bundle,proof,lease);
    cursors.commitLot(state,grant,bundle,proof,null);
    assertEquals(2,cursors.state(lease).confirmed());
    assertEquals(2L,db.sql("""
        select count(*) from ouf_ingestion.api_occurrence o join ouf_ingestion.api_event e on e.handoff_id=o.original_handoff
        join ouf_ingestion.ing_lineage l using(lineage_id)
        where o.scope_id=:s and jsonb_array_length(l.evidence_json->'contributions')=2
        """).param("s",run).query(Long.class).single().longValue());
    assertEquals("after-base",cursors.state(lease).cursor());
    assertEquals(1L,db.sql("select count(*) from ouf_ingestion.checkpoint_history where run_id=:r")
        .param("r",run).query(Long.class).single().longValue());
    state.withObject("/pages/1/position/resume").put("cursor","changed");
    assertThrows(IllegalArgumentException.class,()->cursors.commitLot(state,grant,bundle,LotRuntime.checkpointProof(state),null));
    db.sql("update ouf_ingestion.ing_schedule set state='DISABLED',publication_enabled=false where schedule_id=:s")
        .param("s",schedule).update();
    db.sql("update ouf_ingestion.ing_partition set state='SUCCEEDED',lease_owner=null,lease_until=null where run_id=:r")
        .param("r",run).update();
    db.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where run_id=:r").param("r",run).update();
  }
}
