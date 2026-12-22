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
  @Test void mainQueriesRunWithV35AndFeaturesOff(){
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      // RunExecutionRepository.context (main c33efbb)
      UUID run=UUID.randomUUID();
      db.update("""
          insert into ouf_ingestion.ing_run(run_id,source_id,bundle_id,bundle_version,bundle_checksum,mode,state,correlation_id)
          values(?,'src','b','1','sha256:x','MANAGED_ONCE','READY','corr')
          """,run);
      var context=db.queryForMap("select source_id,correlation_id from ouf_ingestion.ing_run where run_id=?",run);
      assertEquals("corr",context.get("correlation_id"));
      // VerticalCursorRepository.acquire/state/release (origin/main 8acf6ad)
      UUID scope=UUID.randomUUID();
      String tenant=scope.toString();
      assertEquals(1,db.update("""
          insert into ouf_ingestion.api_cursor(scope_id,tenant_id,source_id,collection,epoch,binding_ref)
          values(?,?,?,?,?,?) on conflict(tenant_id,source_id,collection) do nothing
          """,scope,tenant,"src","items","epoch","binding"));
      var state=db.queryForMap("""
          select confirmed_page,last_page,confirmed_cursor,case when c.bootstrap_pending then null
            when c.resume_override then c.confirmed_cursor else nullif(p.next_cursor,'') end,
            c.epoch,c.binding_ref,block_code,notice_id,c.resume_override
          from ouf_ingestion.api_cursor c left join ouf_ingestion.api_page p on p.scope_id=c.scope_id and p.page_no=c.last_page
          where c.scope_id=?
          """,scope);
      assertEquals("binding",state.get("binding_ref"));
      assertFalse(db.queryForObject("select codelist_v1 from ouf_ingestion.api_cursor where scope_id=?",Boolean.class,scope));
      assertEquals(1,db.update("""
          update ouf_ingestion.api_cursor set writer_run=null,lease_until=null where scope_id=? and generation=?
          """,scope,0));
    });
  }

  @Test void onePermitAcrossReplicasAndOccurrences()throws Exception{
    var a=new CodelistRecoveryRepository(db,tx,2);
    var b=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var pin=obj().put("indexHash","same").put("ordinal",-1);
    for(String key:List.of("a","b")){
      var request=obj().put("tenant",tenant).put("sourceId","s").put("operationId",UUID.randomUUID().toString());
      assertTrue(a.enqueue("RECOVERY",key,"index",request));
    }
    db.update("""
        update ouf_ingestion.codelist_work set state='EXHAUSTED',incident_open=true,
          started_at=clock_timestamp(),attempts=128,cumulative=128,failed_dependency='SEMANTIC',
          failed_operation='MANIFEST',probe_pin=?,due=statement_timestamp() where tenant=?
        """,canonical(pin),tenant);
    var barrier=new java.util.concurrent.CyclicBarrier(2);
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var first=pool.submit(()->{barrier.await();return a.claim("RECOVERY");});
      var second=pool.submit(()->{barrier.await();return b.claim("RECOVERY");});
      var left=first.get(15,java.util.concurrent.TimeUnit.SECONDS);
      var right=second.get(15,java.util.concurrent.TimeUnit.SECONDS);
      assertNotEquals(left.isPresent(),right.isPresent());
      var winner=left.orElseGet(right::orElseThrow);
      assertTrue(a.dispatch(winner));
      assertFalse(b.dispatch(winner));
      CodelistRecoveryRepository.beforeSend(db,winner);
      assertThrows(CodelistRecoveryRepository.LostLease.class,()->CodelistRecoveryRepository.beforeSend(db,winner));
      a.pause(winner,new LotRuntime.Transient(Duration.ofHours(2)));
      assertTrue(b.claim("RECOVERY").isEmpty());
      assertTrue(db.queryForObject("""
          select next_at>clock_timestamp()+interval '119 minutes' from ouf_ingestion.codelist_probe where tenant=?
          """,Boolean.class,tenant));
      due(tenant);
      var delayed=b.claim("RECOVERY").orElseThrow();
      db.update("update ouf_ingestion.codelist_work set lease_until=clock_timestamp() where tenant=? and work_key=?",
          tenant,delayed.key());
      assertFalse(b.dispatch(delayed));
      assertThrows(CodelistRecoveryRepository.LostLease.class,()->CodelistRecoveryRepository.beforeSend(db,delayed));
      assertTrue(a.claim("RECOVERY").isEmpty());
      due(tenant);
      var successor=a.claim("RECOVERY").orElseThrow();
      assertFalse(b.dispatch(delayed));
      assertTrue(a.dispatch(successor));
      a.finish(successor,obj());
      assertTrue(b.claim("RECOVERY").isEmpty());
      due(tenant);
      b.finish(b.claim("RECOVERY").orElseThrow(),obj());
    }
  }

  @Test void verifiedFrontierSurvivesLeaseLossAndBadDigestCloses(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var request=obj().put("tenant",tenant).put("sourceId","s").put("operationId",tenant);
    assertTrue(store.enqueue("RECOVERY","key","index",request));
    var work=store.claim("RECOVERY").orElseThrow();
    db.update("update ouf_ingestion.codelist_work set lease_until=clock_timestamp()+interval '5 seconds' where tenant=?",tenant);
    var manifest=obj().put("indexRef","ref");
    var progress=store.progress(work);
    progress.save(manifest,0,0);
    progress.save(manifest,3750,7500);
    assertTrue(db.queryForObject("""
        select lease_until>clock_timestamp()+interval '80 seconds' from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    db.update("update ouf_ingestion.codelist_work set lease_until=clock_timestamp() where tenant=?",tenant);
    assertThrows(CodelistRecoveryRepository.LostLease.class,()->progress.save(manifest,3751,7502));
    var next=new CodelistRecoveryRepository(db,tx,2).claim("RECOVERY").orElseThrow();
    assertEquals(3750,next.checkpoint().required("next").asInt());
    assertEquals(manifest,next.checkpoint().required("manifest"));
    String digest=h(obj());
    db.update("""
        insert into ouf_ingestion.codelist_artifact(tenant,source_id,digest,content,available)
        values(?,?,?,?,true)
        """,tenant,"s",digest,canonical(obj().put("corrupt",true)));
    var target=new CodelistRecovery.Target(CodelistRecovery.Operation.INDEX,obj().put("digest",digest));
    store.route(next,target);
    db.update("update ouf_ingestion.codelist_work set started_at=clock_timestamp()-interval '25 hours',lease_until=clock_timestamp() where tenant=?",tenant);
    assertTrue(store.claim("RECOVERY").isEmpty());
    due(tenant);
    var probe=store.claim("RECOVERY").orElseThrow();
    assertTrue(store.dispatch(probe));
    var cache=new CodelistIndexCache(db,true);
    store.pause(probe,assertThrows(IllegalArgumentException.class,()->cache.probe(probe)));
    assertTrue(db.queryForObject("""
        select state='DONE' and reason='INVALID' and session_no=1 and not incident_open
        from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    assertTrue(store.claim("RECOVERY").isEmpty());
  }

  @Test void expiryAfterProbeCannotPublishNewSession(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","s").put("operationId",tenant)
        .put("basis","FIRST_API_LOT").put("expiresAt",CodelistRecoveryRepository.now(db).plusSeconds(4).toString());
    assertTrue(store.enqueue("FIRST_LOT","first","epoch",mandate));
    db.update("""
        update ouf_ingestion.codelist_work set state='EXHAUSTED',incident_open=true,
          started_at=clock_timestamp(),attempts=128,cumulative=128,failed_dependency='SOURCE',
          failed_operation='MANDATE',probe_pin=? where tenant=?
        """,canonical(obj()),tenant);
    var claim=store.claim("FIRST_LOT").orElseThrow();
    assertTrue(store.dispatch(claim));
    db.execute("select pg_sleep(4.1)");
    var failure=assertThrows(RuntimeException.class,()->store.resume(claim,claim.target()));
    store.pause(claim,failure);
    assertTrue(db.queryForObject("""
        select state='DONE' and session_no=1 and not exists
          (select 1 from ouf_ingestion.codelist_history where tenant=?)
        from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant,tenant));
  }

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
    assertTrue(store.dispatch(next));
    store.pause(next,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(db.queryForObject("""
        select due>=clock_timestamp()+interval '119 minutes' and probes=2 and attempts=128 and cumulative=138
          and incident_open from ouf_ingestion.codelist_work where tenant=?
        """,Boolean.class,tenant));
    due(tenant);
    var healthy=restarted.claim("RECOVERY").orElseThrow();
    assertTrue(restarted.dispatch(healthy));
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
    db.update("update ouf_ingestion.codelist_probe set next_at=clock_timestamp() where tenant=?",tenant);
    db.update("update ouf_ingestion.codelist_work set due=clock_timestamp(),retry_after=null where tenant=?",tenant);
  }
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;

  @Test void successfulPagesDoNotSpendIncidentBudget(){
    var store=new CodelistRecoveryRepository(db,tx,2);
    String tenant=UUID.randomUUID().toString();
    var mandate=obj().put("tenant",tenant).put("sourceId","src").put("operationId",tenant)
        .put("evidenceRef","ref").put("expiresAt",CodelistRecoveryRepository.now(db).plusSeconds(3600).toString());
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
        .put("evidenceRef","ref").put("expiresAt",CodelistRecoveryRepository.now(db).plusSeconds(7200).toString());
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
    assertTrue(store.dispatch(probe));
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
    assertTrue(restarted.dispatch(successor));
    restarted.pause(successor,new LotRuntime.Transient(Duration.ofHours(2)));
    assertTrue(restarted.claim(kind).isEmpty());
    assertEquals(1,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_pressure where tenant=? and incident_open
        """,Integer.class,tenant));
    due(tenant);
    var probe=restarted.claim(kind).orElseThrow();
    assertTrue(restarted.dispatch(probe));
    restarted.resume(probe,probe.target());
    var current=restarted.claim(kind).orElseThrow();
    assertFalse(current.probing());
    assertEquals(1,current.attempts());
    restarted.finish(current,prepared);
    assertTrue(store.claim(kind).isEmpty());
    assertEquals(2L,db.queryForObject("select cumulative from ouf_ingestion.codelist_work where tenant=?",Long.class,tenant));
  }
}
