package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.CodelistIndexReuseTest.*;
import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

/** One content per Ente and digest. The space frees itself, or says why it cannot. */
@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class CodelistStorageTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  private static final long LIMIT=536870912;
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;

  private static ObjectNode named(String name,int size)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(size,name);
    CodelistV3Test.upgrade(f);
    return f;
  }
  private CodelistSemanticClient client(Semantic semantic,String tenant,long limit){
    return new CodelistSemanticClient(db,tx,semantic==null?null:semantic.gateway,tenant,limit);
  }
  private Semantic stage(ObjectNode f,long limit){
    var semantic=new Semantic(f);
    client(semantic,str(f.get("receipt"),"tenant"),limit).stageV2(mapping(f));
    return semantic;
  }
  private long used(String tenant){
    return db.queryForObject("select coalesce(sum(octet_length(content)),0) from ouf_ingestion.codelist_content where tenant=?",
        Long.class,tenant);
  }
  private int kept(String tenant,JsonNode f){
    return db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_content where tenant=? and digest=any(string_to_array(?,','))
        """,Integer.class,tenant,String.join(",",digests(f)));
  }
  private void resolves(JsonNode f){
    var cache=new CodelistIndexCache(db,true);
    cache.v3=true;
    var receipt=f.get("receipt");
    assertTrue(cache.compileV2(str(receipt,"tenant"),str(receipt,"sourceId"),f.get("published"),
        CodelistV2RuntimeTest.pin(f.at("/published/rule")),null,null)
        .resolve(f.at("/evidence/observations/0/input")).has("iri"));
  }
  /** What the index and the proofs of one source weigh. */
  private long weight(ObjectNode index)throws Exception{
    String tenant=ente();
    stage(owned(index,tenant,"weight"),LIMIT);
    return used(tenant);
  }
  private void untouchedFor(String tenant,String source,String time){
    assertTrue(db.update("update ouf_ingestion.codelist_practice set used_at=now()-cast(? as interval) where tenant=? and source_id=?",
        time,tenant,source)>0);
  }
  /** The publication of this source is active: its index can never be given up. */
  private void active(ObjectNode f){
    var scope=mapping(f).get("scope");
    var body=obj();
    body.set("scope",scope);
    db.update("""
        insert into ouf_ingestion.periodic_reservation(tenant_id,source_id,checksum,preflight_name,preflight_json,preflight_hash,
          expires_at,checked_at,csv_partition,csv_owner_hash,csv_binding,csv_activated_at)
        values(?,?,?,?,cast(? as jsonb),?,now()-interval '2 days',now()-interval '3 days','synthetic',?,'{}'::jsonb,now()-interval '3 days')
        """,str(scope,"tenant"),str(scope,"sourceId"),h(scope),PeriodicPreflight.name(scope),body.toString(),h(body),h(body));
    untouchedFor(str(scope,"tenant"),str(scope,"sourceId"),"3 days");
  }
  private static void withdraw(MappingInstallation owner,JsonNode scope){
    String id=UUID.randomUUID().toString();
    owner.authority.withdrawals.receive(obj().put("eventId",id).put("tenant",str(scope,"tenant"))
        .put("sourceId",str(scope,"sourceId")).put("bundleRef",str(scope,"bundleRef"))
        .put("version",UUID.randomUUID().toString()).put("sequence",1).put("effectiveAt","2026-01-01T00:00:00Z"),id);
  }
  private CodelistStorageWorker worker(Path dir,String tenant,long limit){
    return new CodelistStorageWorker(new CodelistSemanticClient(db,tx,null,tenant,limit),
        CodelistV2ExchangeTest.installation(dir,tenant));
  }
  private List<Map<String,Object>> alerts(String tenant){
    return db.queryForList("select * from ouf_ingestion.codelist_storage_alert where tenant=?",tenant);
  }
  private List<Map<String,Object>> incidents(String tenant){
    return new OperationalAwarenessService(JdbcClient.create(db.getDataSource())).incidents("OPEN",null,null,50,
        new TrustedAuthorizationContext.Context("human:synthetic","HUMAN_USER",tenant,Set.of(),"decision://synthetic"));
  }

  @Test void twentySourcesOfTheEnteWeighOneIndex()throws Exception{
    var index=named("Uno",10*256);
    long one=weight(index),limit=2*one;
    String tenant=ente();
    for(int i=0;i<20;i++){
      var f=owned(index,tenant,"source-"+i);
      stage(f,limit);
      resolves(f);
    }
    assertEquals(10,kept(tenant,index));
    assertTrue(used(tenant)<limit,"used "+used(tenant)+" one "+one);
    assertEquals(200,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_artifact where tenant=? and digest=any(string_to_array(?,','))
        """,Integer.class,tenant,String.join(",",digests(index))));
  }

  @Test void twoEntiKeepTwoCopies()throws Exception{
    var index=named("Uno",600);
    String one=ente(),two=ente();
    stage(owned(index,one,"same"),LIMIT);
    assertEquals(3,stage(owned(index,two,"same"),LIMIT).pages().size());
    assertEquals(3,kept(one,index));
    assertEquals(3,kept(two,index));
  }

  @Test void aWithdrawnSourceLeavesTheOthersAndTheLastTakesTheContentAway(@TempDir Path dir)throws Exception{
    var index=named("Uno",600);
    String tenant=ente();
    var first=owned(index,tenant,"first");
    var second=owned(index,tenant,"second");
    stage(first,LIMIT);
    stage(second,LIMIT);
    active(first);
    active(second);
    var owner=CodelistV2ExchangeTest.installation(dir,tenant);
    worker(dir,tenant,LIMIT).tick();
    assertEquals(2,db.queryForObject("select count(*) from ouf_ingestion.codelist_practice where tenant=?",Integer.class,tenant));
    withdraw(owner,mapping(first).get("scope"));
    // The process may die here. The receipt of the withdrawal is enough for the next one.
    worker(dir,tenant,LIMIT).tick();
    assertEquals(0,db.queryForObject("select count(*) from ouf_ingestion.codelist_artifact where tenant=? and source_id='first'",
        Integer.class,tenant));
    assertEquals(3,kept(tenant,index));
    resolves(second);
    withdraw(owner,mapping(second).get("scope"));
    worker(dir,tenant,LIMIT).tick();
    assertEquals(0,used(tenant));
    worker(dir,tenant,LIMIT).tick();
  }

  @Test void twoBundlesOfOneSourceAreWithdrawnSeparately(@TempDir Path dir)throws Exception{
    var index=named("Uno",600);
    String tenant=ente();
    var f=owned(index,tenant,"only");
    stage(f,LIMIT);
    var renewed=mapping(f);
    renewed.withObject("/scope").put("bundleRef","urn:synthetic:bundle:2");
    var semantic=new Semantic(f);
    client(semantic,tenant,LIMIT).stageV2(renewed);
    assertEquals(List.of(),semantic.asked);
    var owner=CodelistV2ExchangeTest.installation(dir,tenant);
    withdraw(owner,mapping(f).get("scope"));
    worker(dir,tenant,LIMIT).tick();
    resolves(f);
    var second=(ObjectNode)renewed.get("scope");
    String id=UUID.randomUUID().toString();
    owner.authority.withdrawals.receive(obj().put("eventId",id).put("tenant",tenant).put("sourceId","only")
        .put("bundleRef",str(second,"bundleRef")).put("version",UUID.randomUUID().toString()).put("sequence",2)
        .put("effectiveAt","2026-01-01T00:00:00Z"),id);
    worker(dir,tenant,LIMIT).tick();
    assertEquals(0,used(tenant));
  }

  @Test void aRecoveryOfAWithdrawnBundleIsRefusedNotAwaited(){
    String tenant=ente();
    ObjectNode mapping=CodelistExchangeTest.fixture("CHECK_I").at("/request/body/mapping").deepCopy();
    mapping.withObject("/scope").put("tenant",tenant);
    ObjectNode request=CodelistExchangeTest.fixture("RECHECK").at("/request/body").deepCopy();
    request.put("tenant",tenant);
    var cache=new CodelistIndexCache(db,true);
    cache.remember(mapping);
    var storage=client(null,tenant,LIMIT).storage;
    var practice=CodelistStorage.Practice.of(mapping);
    storage.open(practice);
    assertThrows(LotRuntime.Transient.class,()->cache.target(request));
    storage.release(practice);
    assertEquals(410,assertThrows(CodelistExchange.Refusal.class,()->cache.target(request)).status);
  }

  @Test void copyingAndRemovingTogetherNeverLosesAnIndexInUse()throws Exception{
    var index=named("Uno",600);
    String tenant=ente();
    try(var pool=Executors.newFixedThreadPool(4)){
      var running=new ArrayList<Future<?>>();
      for(int i=0;i<4;i++){
        var f=owned(index,tenant,"source-"+i);
        running.add(pool.submit(()->{
          for(int round=0;round<25;round++){
            var client=client(new Semantic(f),tenant,LIMIT);
            while(true){
              try{client.stageV2(mapping(f));break;}
              catch(LotRuntime.Transient busy){Thread.sleep(5);}
            }
            resolves(f);
            client.storage.release(CodelistStorage.Practice.of(mapping(f)));
          }
          return null;
        }));
      }
      for(var one:running)one.get(120,TimeUnit.SECONDS);
    }
    assertEquals(0,used(tenant));
  }

  @Test void theLeastUsedIndexNobodyNeedsMakesRoom()throws Exception{
    var a=named("Uno",1024);
    var b=named("Due",1024);
    var c=named("Tre",1024);
    long limit=weight(a)+weight(b)+1000;
    String tenant=ente();
    var first=owned(a,tenant,"first");
    stage(first,limit);
    stage(owned(b,tenant,"second"),limit);
    untouchedFor(tenant,"first","30 days");
    untouchedFor(tenant,"second","2 days");
    var third=owned(c,tenant,"third");
    stage(third,limit);
    resolves(third);
    assertEquals(0,kept(tenant,a));
    assertEquals(4,kept(tenant,b));
    assertEquals(List.of(),alerts(tenant));
    // It comes back by its digest when somebody needs it, at the expense of the next unused one.
    assertEquals(4,stage(first,limit).pages().size());
    resolves(first);
    assertEquals(0,kept(tenant,b));
    assertEquals(4,kept(tenant,c));
  }

  @Test void anUnusedPracticeDoesNotTakeAwayWhatAnActiveOneShares()throws Exception{
    var a=named("Uno",1024);
    var b=named("Due",1024);
    long limit=weight(a)+weight(b)/2;
    String tenant=ente();
    var kept=owned(a,tenant,"kept");
    stage(kept,limit);
    active(kept);
    stage(owned(a,tenant,"unused"),limit);
    untouchedFor(tenant,"unused","30 days");
    assertThrows(LotRuntime.Transient.class,()->stage(owned(b,tenant,"other"),limit));
    assertEquals(4,kept(tenant,a));
    resolves(kept);
  }

  @Test void activeIndexesBeyondTheLimitAreAVisibleIncidentThatClosesItself(@TempDir Path dir)throws Exception{
    var a=named("Uno",1024);
    var b=named("Due",1024);
    long limit=weight(a)+weight(b)/2;
    String tenant=ente();
    var first=owned(a,tenant,"first");
    stage(first,limit);
    active(first);
    var second=owned(b,tenant,"second");
    var wait=assertThrows(LotRuntime.Transient.class,()->stage(second,limit));
    assertTrue(wait.after.toSeconds()>=5 && wait.after.toSeconds()<=900,"wait "+wait.after);
    assertEquals("ING_CODELIST_STORAGE_FULL",wait.getCause().getMessage());
    var opened=alerts(tenant);
    assertEquals(1,opened.size());
    assertEquals("ING_CODELIST_STORAGE_FULL",opened.getFirst().get("reason"));
    assertEquals(limit,opened.getFirst().get("limit_bytes"));
    assertEquals(used(tenant),opened.getFirst().get("used_bytes"));
    // The same cause seen by another practice, and after a restart, is the same incident.
    db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
    assertThrows(LotRuntime.Transient.class,()->stage(second,limit));
    assertThrows(LotRuntime.Transient.class,()->stage(owned(b,tenant,"third"),limit));
    var again=alerts(tenant);
    assertEquals(1,again.size());
    assertEquals(opened.getFirst().get("started_at"),again.getFirst().get("started_at"));
    assertEquals(2L,again.getFirst().get("affected"));
    var shown=incidents(tenant);
    assertEquals(1,shown.size());
    assertEquals("ING_CODELIST_STORAGE_FULL",shown.getFirst().get("error_code"));
    assertEquals("ERROR",shown.getFirst().get("severity"));
    var explained=new OperationalAwarenessService(JdbcClient.create(db.getDataSource())).storageIncident(
        (UUID)shown.getFirst().get("incident_id"),
        new TrustedAuthorizationContext.Context("human:synthetic","HUMAN_USER",tenant,Set.of(),"decision://synthetic"));
    assertEquals(shown.getFirst(),explained.orElseThrow());
    assertEquals(Optional.empty(),new OperationalAwarenessService(JdbcClient.create(db.getDataSource())).storageIncident(
        (UUID)shown.getFirst().get("incident_id"),
        new TrustedAuthorizationContext.Context("human:synthetic","HUMAN_USER",ente(),Set.of(),"decision://synthetic")));
    resolves(first);
    // Room comes back: nobody has to repair anything.
    withdraw(CodelistV2ExchangeTest.installation(dir,tenant),mapping(first).get("scope"));
    worker(dir,tenant,limit).tick();
    db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
    stage(second,limit);
    resolves(second);
    stage(owned(b,tenant,"third"),limit);
    assertEquals(List.of(),alerts(tenant));
    assertEquals(List.of(),incidents(tenant));
  }

  @Test void anAbandonedWaitDoesNotKeepTheIncidentOpen(@TempDir Path dir)throws Exception{
    var a=named("Uno",1024);
    long limit=weight(a)/2;
    String tenant=ente();
    assertThrows(LotRuntime.Transient.class,()->stage(owned(a,tenant,"only"),limit));
    worker(dir,tenant,limit).tick();
    assertEquals(1,alerts(tenant).size());
    untouchedFor(tenant,"only","2 days");
    worker(dir,tenant,limit).tick();
    assertEquals(List.of(),alerts(tenant));
    assertEquals(0,used(tenant));
  }

  @Test void twoHalfReadIndexesDoNotBlockEachOther()throws Exception{
    var a=named("Uno",10*256);
    var b=named("Due",10*256);
    long limit=weight(a)*3/2;
    String tenant=ente();
    var first=owned(a,tenant,"first");
    var second=owned(b,tenant,"second");
    // Both stop with half of their pages, then both find the space taken by the other half.
    for(var f:List.of(first,second)){
      var semantic=new Semantic(f);
      semantic.before=n->{if(n==7)throw new LotRuntime.Transient(null);};
      assertThrows(LotRuntime.Transient.class,()->client(semantic,tenant,limit).stageV2(mapping(f)));
    }
    var ready=new HashSet<ObjectNode>();
    for(int round=0;round<4 && ready.isEmpty();round++)for(var f:List.of(first,second)){
      db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
      try{stage(f,limit);ready.add(f);}
      catch(LotRuntime.Transient full){}
    }
    assertEquals(1,ready.size());
    resolves(ready.iterator().next());
    assertEquals(1,alerts(tenant).size());
  }

  @Test void aProcessThatDiesWhileInstallingLeavesNothingHalfDone()throws Exception{
    var f=owned(named("Uno",600),ente(),"first");
    String tenant=str(f.get("receipt"),"tenant");
    for(String step:List.of("codelist_content","codelist_reference","codelist_read_history")){
      var dying=new JdbcTemplate(db.getDataSource()){
        @Override public int update(String sql,Object... args){
          int done=super.update(sql,args);
          if(sql.contains("insert into ouf_ingestion."+step))throw new org.springframework.dao.TransientDataAccessResourceException("synthetic");
          return done;
        }
      };
      db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
      assertThrows(RuntimeException.class,()->
          new CodelistSemanticClient(dying,tx,new Semantic(f).gateway,tenant,LIMIT).stageV2(mapping(f)));
      assertEquals(0,db.queryForObject("""
          select count(*) from ouf_ingestion.codelist_content c where tenant=?
            and not exists(select 1 from ouf_ingestion.codelist_reference r where r.tenant=c.tenant and r.digest=c.digest)
          """,Integer.class,tenant));
    }
    db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
    stage(f,LIMIT);
    resolves(f);
  }

  private static String env(String name){return System.getenv(name);}
  private static final String OLD_INSERT="""
      insert into ouf_ingestion.codelist_artifact(tenant,source_id,digest,content,available)
      values(?,?,?,?,true)
      """;
  @Test
  void theCopiesOfV38BecomeOneAndThePreviousVersionStillReadsAndWrites(@TempDir Path dir)throws Exception{
    var admin=new JdbcTemplate(new DriverManagerDataSource(env("OUF_ING_DB_URL"),env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD")));
    String name="codelist_"+UUID.randomUUID().toString().replace("-","");
    admin.execute("create database "+name);
    try{
      var source=new DriverManagerDataSource(env("OUF_ING_DB_URL").replaceFirst("/[^/?]+(\\?|$)","/"+name+"$1"),
          env("OUF_ING_DB_USER"),env("OUF_ING_DB_PASSWORD"));
      Flyway.configure().dataSource(source).schemas("ouf_ingestion").target("38").load().migrate();
      var old=new JdbcTemplate(source);
      var manager=new TransactionTemplate(new org.springframework.jdbc.datasource.DataSourceTransactionManager(source));
      var index=named("Uno",600);
      String tenant="synthetic-migration";
      var sources=new ArrayList<ObjectNode>();
      for(int i=0;i<5;i++){
        var f=owned(index,tenant,"source-"+i);
        sources.add(f);
        var contents=new ArrayList<JsonNode>(List.of(f.get("receipt"),f.get("evidence"),without(f.get("manifest"),"indexHash")));
        f.get("pages").forEach(contents::add);
        for(var content:contents)old.update(OLD_INSERT,tenant,"source-"+i,h(content),canonical(content));
      }
      long before=old.queryForObject("select sum(octet_length(content)) from ouf_ingestion.codelist_artifact",Long.class);
      String page=digests(index).getFirst();
      // The oldest copy is damaged: the sound one must survive.
      old.update("update ouf_ingestion.codelist_artifact set content=?,installed_at=now()-interval '9 days' where digest=? and source_id='source-0'",
          new byte[]{1,2,3},page);
      Flyway.configure().dataSource(source).schemas("ouf_ingestion").load().migrate();
      assertEquals(4+10,old.queryForObject("select count(*) from ouf_ingestion.codelist_content",Integer.class));
      assertTrue(old.queryForObject("select sum(octet_length(content)) from ouf_ingestion.codelist_content",Long.class)<before/3);
      assertEquals(30,old.queryForObject("select count(*) from ouf_ingestion.codelist_artifact where available",Integer.class));
      for(var f:sources){
        var cache=new CodelistIndexCache(old,true);
        cache.v3=true;
        cache.compileV2(tenant,str(f.get("receipt"),"sourceId"),f.get("published"),CodelistV2RuntimeTest.pin(f.at("/published/rule")),null,null);
      }
      // The statements of the previous version: total, repair, installation.
      assertEquals(before,old.queryForObject("""
          select coalesce(sum(octet_length(content)),0) from ouf_ingestion.codelist_artifact where tenant=?
          """,Long.class,tenant));
      var bytes=canonical(index.get("pages").get(0));
      old.update("update ouf_ingestion.codelist_content set content=? where digest=?",new byte[]{4},page);
      manager.executeWithoutResult(status->{
        assertEquals(1,old.update("delete from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=? and available",
            tenant,"source-0",page));
        assertEquals(1,old.update(OLD_INSERT,tenant,"source-0",page,bytes));
      });
      assertArrayEquals(bytes,old.queryForObject("""
          select content from ouf_ingestion.codelist_artifact where tenant=? and source_id=? and digest=? and available
          """,byte[].class,tenant,"source-3",page));
      assertEquals(1,old.update(OLD_INSERT,tenant,"late",page,bytes));
      assertEquals(14,old.queryForObject("select count(*) from ouf_ingestion.codelist_content",Integer.class));
      // Forward again: a CHECK of a migrated source needs nothing from Semantic.
      var semantic=new Semantic(sources.get(1));
      var client=new CodelistSemanticClient(old,manager,semantic.gateway,tenant,LIMIT);
      client.stageV2(mapping(sources.get(1)));
      assertEquals(List.of(),semantic.asked);
      // The last row of the previous version takes the content away with it.
      old.update("delete from ouf_ingestion.codelist_artifact where tenant=? and digest=? and available",tenant,page);
      assertEquals(13,old.queryForObject("select count(*) from ouf_ingestion.codelist_content",Integer.class));
    }finally{admin.execute("drop database "+name+" with (force)");}
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aMigratedSourceIsReleasedWhenAllItsBundlesAre(boolean all,@TempDir Path dir)throws Exception{
    String tenant=ente();
    var f=owned(named("Uno",300),tenant,"old");
    for(var content:List.of(f.get("receipt"),f.at("/pages/0")))db.update(OLD_INSERT,tenant,"old",h(content),canonical(content));
    active(f);
    var owner=CodelistV2ExchangeTest.installation(dir,tenant);
    if(all)withdraw(owner,mapping(f).get("scope"));
    worker(dir,tenant,LIMIT).tick();
    assertEquals(all?0:2,db.queryForObject("select count(*) from ouf_ingestion.codelist_content where tenant=?",Integer.class,tenant));
  }
}
