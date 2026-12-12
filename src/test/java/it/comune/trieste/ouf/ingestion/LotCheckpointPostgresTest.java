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

  @Test void nativeSnapshotRollbackFenceAndLostResponse(){
    UUID schedule=UUID.randomUUID(),publication=UUID.randomUUID(),run=UUID.randomUUID();
    String tenant="synthetic-tenant",source="lot-"+run,worker=UUID.randomUUID().toString();
    var config=new HashMap<String,Object>();
    config.put("adapterId",VerticalSourceAdapter.ID);
    config.put("adapterProfileRef","adapter://vertical-source/1");
    config.put("publicationId",publication.toString());
    config.put("identityFields",List.of("id"));
    config.put("changeRepresentationProfile",Map.of("mode","FULL_SNAPSHOT"));
    config.put("extractionProfile",Map.of("sync",Map.of("mode","CURSOR","deltaModes",List.of("SNAPSHOT","CURSOR"),
        "pageSize",10,"bootstrap","SNAPSHOT","deletions","EXPLICIT","maxLateness","PT10M","epoch","fixture","retention","P7D")));
    config.put("syncProfile",Map.of("bootstrap","FULL_SNAPSHOT","incremental","CHANGE_TOKEN","pageSize",10,
        "pollInterval","PT1M","operationalPolicy",Map.of("sourceTimeoutSeconds",20)));
    String fields=VerticalCanonicalJson.hash(arr());
    config.put("readParameters",Map.of("api",Map.of("collection","synthetic","schemaVersion","1","fieldsSha256",fields,
        "deltaMode","CURSOR","pageSize",10)));
    var bundle=new ExecutionBundle("bundle","1",h(obj()),source,VerticalSourceAdapter.MODE,"gateway://sources/synthetic",config);
    var profile=VerticalSourceAdapter.profile(bundle);
    db.sql("""
        insert into ouf_ingestion.ing_schedule(schedule_id,tenant_id,source_id,interval_seconds,next_run_at,
          publication_id,publication_enabled,discovery_verified_at) values(:i,:t,:s,60,'infinity',:p,true,clock_timestamp())
        """).param("i",schedule).param("t",tenant).param("s",source).param("p",publication).update();
    db.sql("""
        insert into ouf_ingestion.ing_run(run_id,source_id,tenant_id,bundle_id,bundle_version,bundle_checksum,mode,phase,state,
          correlation_id,schedule_id,publication_id) values(:r,:s,:t,'bundle','1',:h,'FULL_SNAPSHOT','FULL_SNAPSHOT',
          'RUNNING',:c,:schedule,:pub)
        """).param("r",run).param("s",source).param("t",tenant).param("h",bundle.checksum())
        .param("c",run.toString()).param("schedule",schedule).param("pub",publication).update();
    db.sql("""
        insert into ouf_ingestion.ing_partition(run_id,partition_key,state,lease_owner,lease_generation,lease_until,batch_started_at)
        values(:r,'default','RUNNING',:w,1,clock_timestamp()+interval '2 minutes',clock_timestamp())
        """).param("r",run).param("w",worker).update();
    var claim=new RunExecutionRepository.Claim(run,"default",Map.of(),1,worker);
    var lease=cursors.acquire(claim,bundle,profile).orElseThrow();
    var lot=obj().put("ingestionRunId",run.toString()).put("partitionKey","default").put("sequenceNo",1);
    lot.putObject("scope").put("tenant",tenant).put("sourceId",source).put("bundleRef",CanonicalRecordPipeline.bundleRef(bundle));
    var grant=obj().put("scopeId",lease.scope().toString()).put("snapshotGeneration",1)
        .put("expiresAt",java.time.Instant.now().plusSeconds(120).toString());
    grant.set("lot",lot);
    var token=grant.putObject("nativeLease").put("generation",lease.generation()).put("worker",worker).put("partitionGeneration",2);
    assertThrows(IllegalStateException.class,()->cursors.checkLot(lot,grant,bundle));
    token.put("partitionGeneration",1);
    cursors.checkLot(lot,grant,bundle);
    var state=obj().put("prefix",0).put("closed",true).put("after",0);
    state.set("lot",lot);
    state.putArray("rows");
    state.putArray("handoffs");
    state.putObject("outcome").put("status","COMPLETE").put("outcomeHash",h(lot));
    state.putObject("checkpoint").put("page",1);
    for(String peer:List.of("onboarding","udp"))state.withObject("/jobs").putObject(peer).put("receipt",peer);
    var saved=state.putArray("pages").addObject().put("end",0).putNull("next").put("closed",true).put("prepared",true);
    String at="2026-01-01T00:00:00Z";
    var pos=saved.putObject("position");
    pos.putObject("snapshot").put("scopeId",lease.scope().toString()).put("generation",1).put("schemaVersion","1")
        .put("epoch","fixture").put("collection","synthetic").put("fieldsSha256",fields).put("snapshotAt",at).put("snapshotId","first");
    pos.putObject("resume").put("snapshotAt",at).put("cursor","after-base");
    String proof=LotRuntime.checkpointProof(state);
    tx.executeWithoutResult(status->{cursors.commitLot(state,grant,bundle,proof);status.setRollbackOnly();});
    assertEquals(0,cursors.state(lease).confirmed());
    assertNull(cursors.state(lease).cursor());
    cursors.commitLot(state,grant,bundle,proof);
    cursors.release(lease);
    cursors.commitLot(state,grant,bundle,proof);
    assertEquals(1,cursors.state(lease).confirmed());
    assertEquals("after-base",cursors.state(lease).cursor());
    assertEquals(1L,db.sql("select count(*) from ouf_ingestion.checkpoint_history where run_id=:r")
        .param("r",run).query(Long.class).single().longValue());
    pos.withObject("/resume").put("cursor","changed");
    assertThrows(IllegalArgumentException.class,()->cursors.commitLot(state,grant,bundle,LotRuntime.checkpointProof(state)));
    db.sql("update ouf_ingestion.ing_schedule set state='DISABLED',publication_enabled=false where schedule_id=:s")
        .param("s",schedule).update();
    db.sql("update ouf_ingestion.ing_partition set state='SUCCEEDED',lease_owner=null,lease_until=null where run_id=:r")
        .param("r",run).update();
    db.sql("update ouf_ingestion.ing_run set state='SUCCEEDED' where run_id=:r").param("r",run).update();
  }
}
