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
        select attempts=1 and cumulative=129 and not spent and not incident_open
          and due < clock_timestamp()+interval '10 seconds'
        from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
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
    var successor=restarted.claim(kind).orElseThrow();
    assertTrue(successor.spent());
    assertEquals(prepared,successor.prepared());
    assertThrows(IllegalStateException.class,()->store.finish(first,prepared));
    restarted.pause(successor,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(restarted.claim(kind).isEmpty());
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_pressure where tenant=? and incident_open
        """,Integer.class,tenant));
    db.update("update ouf_ingestion.codelist_work set due=clock_timestamp(),retry_after=null where tenant=?",tenant);
    assertTrue(restarted.resume(restarted.claim(kind).orElseThrow(),"probe-1"));
    var current=restarted.claim(kind).orElseThrow();
    assertFalse(current.spent());
    assertEquals(1,current.attempts());
    restarted.finish(current,prepared);
    assertTrue(store.claim(kind).isEmpty());
    assertEquals(4L,db.queryForObject("select cumulative from ouf_ingestion.codelist_work where tenant=?",Long.class,tenant));
  }
}
