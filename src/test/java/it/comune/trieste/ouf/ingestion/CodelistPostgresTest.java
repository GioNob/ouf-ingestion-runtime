package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class CodelistPostgresTest {
  @Test void crashOn128AndDuringProbeNeverReserves129()throws Exception{
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    ObjectNode r=CodelistResolverTest.vector(13).required("request").deepCopy();
    r.put("tenant",tenant);
    String key=CodelistRecoveryWorker.key(r);
    assertTrue(store.enqueue("RECOVERY",key,"index",r));
    var prior=store.claim("RECOVERY").orElseThrow();
    var target=CodelistRecovery.Target.of(CodelistRecovery.Operation.READ);
    store.route(prior,target);
    store.pause(prior,new LotRuntime.Transient(null));
    db.update("""
        update ouf_ingestion.codelist_work set attempts=127,cumulative=137,due=clock_timestamp()
        where tenant=?
        """,tenant);
    var last=store.claim("RECOVERY").orElseThrow();
    assertEquals(128,last.attempts());
    assertEquals(target,last.target());
    db.update("update ouf_ingestion.codelist_work set lease_until=clock_timestamp() where tenant=?",tenant);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    assertTrue(restarted.claim("RECOVERY").isEmpty());
    assertTrue(db.queryForObject("""
        select state='EXHAUSTED' and incident_open and attempts=128 and cumulative=138 and probes=0
          and failed_dependency='UDP' and failed_operation='READ' from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    due(tenant);
    var probe=restarted.claim("RECOVERY").orElseThrow();
    assertEquals(target,probe.target());
    assertTrue(store.claim("RECOVERY").isEmpty());
    db.update("update ouf_ingestion.codelist_work set lease_until=clock_timestamp() where tenant=?",tenant);
    assertTrue(store.claim("RECOVERY").isEmpty());
    due(tenant);
    var next=store.claim("RECOVERY").orElseThrow();
    assertThrows(IllegalStateException.class,()->restarted.resume(probe,target));
    store.pause(next,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(db.queryForObject("""
        select due>=clock_timestamp()+interval '119 minutes' and probes=2 and attempts=128 and cumulative=138
          and incident_open from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    due(tenant);
    var healthy=restarted.claim("RECOVERY").orElseThrow();
    restarted.resume(healthy,target);
    assertTrue(db.queryForObject("""
        select attempts=128 and cumulative=138 and probes=3 and failed_operation='READ'
          from ouf_ingestion.codelist_history where tenant=? and session_no=1
        """,Boolean.class,tenant));
    var fresh=store.claim("RECOVERY").orElseThrow();
    assertEquals(1,fresh.attempts());
    assertTrue(db.queryForObject("""
        select session_no=2 and cumulative=139 and incident_open and probes=3
          from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    store.finish(fresh,obj());
  }
  private void due(String tenant){
    db.update("update ouf_ingestion.codelist_work set due=clock_timestamp(),retry_after=null where tenant=?",tenant);
  }
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;

  @Test void successfulPagesDoNotSpendIncidentBudget(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","src").put("operationId",tenant)
        .put("evidenceRef","ref").put("expiresAt",Instant.now().plusSeconds(3600).toString());
    assertTrue(store.enqueue("FIRST_LOT",tenant,"epoch",mandate));
    for(int i=1;i<=128;i++)
      store.page(store.claim("FIRST_LOT").orElseThrow(),obj(),obj().put("pages",i),false);
    var next=new CodelistRecoveryRepository(db,tx,2).claim("FIRST_LOT").orElseThrow();
    store.pause(next,new LotRuntime.Transient(null));
    assertTrue(db.queryForObject("""
        select attempts=1 and cumulative=129 and state='WAITING' and not incident_open
          and due < clock_timestamp()+interval '10 seconds'
        from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    due(tenant);
    store.finish(store.claim("FIRST_LOT").orElseThrow(),obj());
  }

  @Test void firstLotRetainsCursorAcrossProbeWhileAnotherLotCompletes(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","src").put("operationId",tenant)
        .put("evidenceRef","ref").put("expiresAt",Instant.now().plusSeconds(7200).toString());
    assertTrue(store.enqueue("FIRST_LOT","first","epoch",mandate));
    var checkpoint=obj().put("pages",1).put("next","protected");
    store.page(store.claim("FIRST_LOT").orElseThrow(),obj(),checkpoint,false);
    db.update("""
        update ouf_ingestion.codelist_work set attempts=127,cumulative=128,started_at=clock_timestamp()
        where tenant=?
        """,tenant);
    var last=store.claim("FIRST_LOT").orElseThrow();
    var snapshot=new CodelistRecovery.Target(CodelistRecovery.Operation.SNAPSHOT,obj().put("cursor","protected"));
    store.route(last,snapshot);
    store.pause(last,new LotRuntime.Transient(null));
    assertTrue(store.enqueue("FIRST_LOT","other","epoch",mandate.deepCopy().put("operationId",UUID.randomUUID().toString())));
    var other=store.claim("FIRST_LOT").orElseThrow();
    assertEquals("other",other.key());
    store.page(other,obj(),obj().put("pages",1),true);
    assertTrue(store.claim("FIRST_LOT").isEmpty());
    db.update("update ouf_ingestion.codelist_work set due=clock_timestamp() where tenant=? and work_key='first'",tenant);
    var probe=store.claim("FIRST_LOT").orElseThrow();
    assertThrows(IllegalArgumentException.class,()->store.resume(probe,
        CodelistRecovery.Target.of(CodelistRecovery.Operation.MANDATE)));
    store.resume(probe,snapshot);
    var fresh=new CodelistRecoveryRepository(db,tx,2).claim("FIRST_LOT").orElseThrow();
    assertEquals(checkpoint,fresh.checkpoint());
    assertEquals(1,fresh.attempts());
    store.page(fresh,obj(),obj().put("pages",2),true);
  }

  @Test void V23_V24_V25_V29_V30_sharedFenceAndRestart()throws Exception{
    var store=new CodelistRecoveryRepository(db,tx,2);
    ObjectNode request=CodelistResolverTest.vector(13).required("request").deepCopy();
    String tenant=UUID.randomUUID().toString();
    request.put("tenant",tenant);
    String key=CodelistRecoveryWorker.key(request);
    String kind="RECOVERY";
    assertTrue(store.enqueue(kind,key,"dependency",request));
    assertTrue(store.enqueue(kind,key,"dependency",request));
    var first=store.claim(kind).orElseThrow();
    assertEquals(tenant,first.tenant());
    assertTrue(store.claim(kind).isEmpty());
    var prepared=CodelistRecoveryWorker.completion(request,"SUPERSEDED",null);
    store.prepare(first,prepared);
    db.update("""
        update ouf_ingestion.codelist_work set lease_until=clock_timestamp()-interval '1 second',
          started_at=clock_timestamp()-interval '25 hours' where tenant=?
        """,tenant);
    var restarted=new CodelistRecoveryRepository(db,tx,2);
    assertTrue(restarted.claim(kind).isEmpty());
    due(tenant);
    var successor=restarted.claim(kind).orElseThrow();
    assertTrue(successor.probing());
    assertEquals(prepared,successor.prepared());
    assertThrows(IllegalStateException.class,()->store.finish(first,prepared));
    restarted.pause(successor,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(restarted.claim(kind).isEmpty());
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_pressure where tenant=? and incident_open
        """,Integer.class,tenant));
    due(tenant);
    var probe=restarted.claim(kind).orElseThrow();
    restarted.resume(probe,probe.target());
    var current=restarted.claim(kind).orElseThrow();
    assertFalse(current.probing());
    assertEquals(1,current.attempts());
    restarted.finish(current,prepared);
    assertTrue(store.claim(kind).isEmpty());
    assertEquals(2L,db.queryForObject("select cumulative from ouf_ingestion.codelist_work where tenant=?",Long.class,tenant));
  }
}
