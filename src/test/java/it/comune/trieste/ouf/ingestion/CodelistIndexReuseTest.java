package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.VocabularyMemory.compile;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;

/** A published index is asked once per Ente. Receipts and evidence always belong to one source. */
@SpringBootTest
@EnabledIfEnvironmentVariable(named="OUF_LOT_RETURN_FIXTURE",matches="synthetic")
class CodelistIndexReuseTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  private static final long LIMIT=536870912;
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;

  static String ente(){return "synthetic-"+UUID.randomUUID();}
  static ObjectNode index(int size,boolean third)throws Exception{
    var f=CodelistV2ScaleTest.synthetic(size);
    if(third)CodelistV3Test.upgrade(f);
    return f;
  }
  /** The same published index, seen by one source of one Ente. */
  static ObjectNode owned(ObjectNode index,String tenant,String source){
    var f=index.deepCopy();
    f.withObject("/evidence/context").put("tenant",tenant).put("sourceId",source);
    f.withObject("/receipt").put("tenant",tenant).put("sourceId",source);
    CodelistV2ScaleTest.seal(f);
    return f;
  }
  static ObjectNode mapping(JsonNode f){
    var context=f.at("/evidence/context");
    var mapping=obj().put("generation",str(context,"generation")).put("bundleHash",h(f));
    mapping.putObject("scope").put("tenant",str(context,"tenant")).put("sourceId",str(context,"sourceId"))
        .put("bundleRef","urn:synthetic:bundle");
    mapping.putArray("include").addObject().set("codelist",f.get("published"));
    return mapping;
  }
  /** Semantic as it answers on the wire, with every request recorded. */
  static final class Semantic {
    final CodelistGateway gateway=mock(CodelistGateway.class);
    final List<String> asked=Collections.synchronizedList(new ArrayList<>());
    interface Before {void page(int number)throws Exception;}
    volatile Before before=n->{};
    volatile RuntimeException manifest;
    Semantic(JsonNode f){
      when(gateway.post(anyString(),any())).thenAnswer(call->{
        String name=call.getArgument(0);
        JsonNode request=call.getArgument(1);
        CodelistV2Exchange.request(name,request,List.of());
        if("PAGE_I".equals(name)){
          int n=request.get("ordinal").intValue();
          asked.add("PAGE_I "+n);
          before.page(n);
          return f.get("pages").get(n);
        }
        asked.add(name);
        if("MANIFEST_I".equals(name)){
          if(manifest!=null)throw manifest;
          return f.get("manifest");
        }
        String kind=str(request,"kind");
        return obj().put("kind",kind).put("digest",h(f.get(kind))).set("content",f.get(kind));
      });
    }
    List<String> pages(){
      synchronized(asked){return asked.stream().filter(a->a.startsWith("PAGE_I")).sorted().toList();}
    }
    long count(String name){synchronized(asked){return asked.stream().filter(name::equals).count();}}
  }
  private CodelistSemanticClient client(Semantic semantic,String tenant){
    return new CodelistSemanticClient(db,tx,semantic.gateway,tenant,LIMIT);
  }
  private Semantic stage(ObjectNode f){
    var semantic=new Semantic(f);
    client(semantic,str(f.get("receipt"),"tenant")).stageV2(mapping(f));
    return semantic;
  }
  static List<String> digests(JsonNode f){
    return f.at("/manifest/pages").valueStream().map(p->str(p,"pageHash")).toList();
  }
  private int rows(String tenant,String source,Collection<String> digests){
    return db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_artifact
        where tenant=? and source_id=? and available and digest=any(string_to_array(?,','))
        """,Integer.class,tenant,source,String.join(",",digests));
  }
  /** The copy in memory is common to the Ente. The right to read it is of each source, and never crosses an Ente. */
  @Test void theCopyInMemoryDoesNotGiveARightToAnotherSource()throws Exception{
    var index=index(300,true);
    String tenant=ente();
    var first=owned(index,tenant,"first");
    var second=owned(index,tenant,"second");
    var stranger=owned(index,ente(),"first");
    for(var f:List.of(first,second,stranger))stage(f);
    var cache=VocabularyMemory.cache(db);
    compile(cache,first);
    long one=cache.memory.bytes();
    compile(cache,second);
    assertTrue(cache.memory.bytes()-one<one/4,"one "+one+" two "+cache.memory.bytes());
    compile(cache,stranger);
    assertTrue(cache.memory.bytes()>=2*one);
    String page=digests(index).get(1);
    assertEquals(1,db.update("update ouf_ingestion.codelist_reference set available=false where tenant=? and source_id=? and digest=?",
        tenant,"second",page));
    var again=VocabularyMemory.cache(db);
    compile(again,first);
    assertThrows(LotRuntime.Transient.class,()->compile(again,second));
    compile(again,first);
  }
  private void resolves(JsonNode f,boolean third){
    var cache=new CodelistIndexCache(db,true);
    cache.v2=!third;
    cache.v3=third;
    var receipt=f.get("receipt");
    var resolver=cache.compileV2(str(receipt,"tenant"),str(receipt,"sourceId"),f.get("published"),
        CodelistV2RuntimeTest.pin(f.at("/published/rule")),null,null);
    assertTrue(resolver.resolve(f.at("/evidence/observations/0/input")).has("iri"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void secondSourceOfTheEnteAsksOnlyTheManifest(boolean third)throws Exception{
    var index=index(600,third);
    String tenant=ente();
    assertEquals(List.of("PAGE_I 0","PAGE_I 1","PAGE_I 2"),stage(owned(index,tenant,"first")).pages());
    var second=owned(index,tenant,"second");
    var semantic=stage(second);
    assertEquals(List.of(),semantic.pages());
    assertEquals(1,semantic.count("MANIFEST_I"));
    // Its own proofs still come from Semantic.
    assertEquals(1,semantic.count("ARTIFACT_I_receipt"));
    assertEquals(1,semantic.count("ARTIFACT_I_evidence"));
    assertEquals(3,rows(tenant,"second",digests(index)));
    // The first source may lose its rows: its own reference is enough.
    db.update("delete from ouf_ingestion.codelist_artifact where tenant=? and source_id='first'",tenant);
    resolves(second,third);
  }

  @Test void anotherEnteAsksEverything()throws Exception{
    var index=index(600,true);
    stage(owned(index,ente(),"same"));
    var semantic=stage(owned(index,ente(),"same"));
    assertEquals(3,semantic.pages().size());
    assertEquals(1,semantic.count("MANIFEST_I"));
  }

  @Test void withoutItsOwnManifestNothingIsCopied()throws Exception{
    var index=index(600,true);
    String tenant=ente();
    stage(owned(index,tenant,"first"));
    var second=owned(index,tenant,"second");
    var semantic=new Semantic(second);
    semantic.manifest=new CodelistExchange.Refusal(409);
    var client=client(semantic,tenant);
    assertThrows(CodelistExchange.Refusal.class,()->client.stageV2(mapping(second)));
    var pinned=new ArrayList<>(digests(index));
    pinned.add(str(index.get("manifest"),"indexHash"));
    assertEquals(0,rows(tenant,"second",pinned));
    // A refusal does not hold the index: a new authorised CHECK reads it at once.
    semantic.manifest=null;
    client.stageV2(mapping(second));
    assertEquals(4,rows(tenant,"second",pinned));
    assertEquals(List.of(),semantic.pages());
  }

  @Test void damagedOrWithdrawnCopiesAreAskedAgain()throws Exception{
    var index=index(600,true);
    String tenant=ente();
    stage(owned(index,tenant,"first"));
    var digests=digests(index);
    db.update("update ouf_ingestion.codelist_content set content=? where tenant=? and digest=?",
        canonical(obj().put("contract","damaged")),tenant,digests.get(0));
    db.update("update ouf_ingestion.codelist_content set content=? where tenant=? and digest=?",
        new byte[]{1,2,3},tenant,digests.get(1));
    db.update("update ouf_ingestion.codelist_reference set available=false where tenant=? and digest=?",tenant,digests.get(2));
    var second=owned(index,tenant,"second");
    assertEquals(List.of("PAGE_I 0","PAGE_I 1","PAGE_I 2"),stage(second).pages());
    resolves(second,true);
    // One sound copy is enough, whatever the state of the others.
    assertEquals(List.of(),stage(owned(index,tenant,"third")).pages());
  }

  /** Counts the statements, and every content that leaves the database. */
  private static final class Counting extends JdbcTemplate {
    final AtomicInteger statements=new AtomicInteger(),contents=new AtomicInteger();
    Counting(javax.sql.DataSource source){super(source);}
    private void count(String sql){
      statements.incrementAndGet();
      if(sql.replaceAll("\\s+"," ").matches(" ?select (c[.])?content.*"))contents.incrementAndGet();
    }
    @Override public <T> List<T> query(String sql,org.springframework.jdbc.core.RowMapper<T> mapper,Object... args){
      count(sql);
      return super.query(sql,mapper,args);
    }
    @Override public void query(String sql,org.springframework.jdbc.core.RowCallbackHandler rows,Object... args){
      count(sql);
      super.query(sql,rows,args);
    }
    @Override public int update(String sql,Object... args){
      count(sql);
      return super.update(sql,args);
    }
  }
  /** The pages are checked where they are compiled. To approve them for another source the database is enough. */
  @Test void theCostOfAKnownIndexDoesNotGrowWithItsPages()throws Exception{
    var counts=new ArrayList<List<Integer>>();
    for(int concepts:List.of(300,2600)){
      var index=index(concepts,true);
      String tenant=ente();
      stage(owned(index,tenant,"first"));
      var second=owned(index,tenant,"second");
      for(int check=0;check<2;check++){
        var counting=new Counting(db.getDataSource());
        var semantic=new Semantic(second);
        new CodelistSemanticClient(counting,tx,semantic.gateway,tenant,LIMIT).stageV2(mapping(second));
        assertEquals(List.of(),semantic.pages());
        counts.add(List.of(counting.statements.get(),counting.contents.get()));
      }
      resolves(second,true);
    }
    // Two pages or eleven: the first CHECK, and the same CHECK again.
    assertEquals(counts.subList(0,2),counts.subList(2,4));
  }
  /** Damage found after the approval stops the use, and the next CHECK of any source repairs it for all. */
  @Test void aPageDamagedAfterTheCheckStopsItsUseUntilItIsReadAgain()throws Exception{
    var index=index(600,true);
    String tenant=ente();
    var first=owned(index,tenant,"first");
    stage(first);
    String page=digests(index).get(1);
    var sound=db.queryForObject("select content from ouf_ingestion.codelist_content where tenant=? and digest=?",byte[].class,tenant,page);
    // Still a valid page: only the digest tells it from the approved one.
    var other=(ObjectNode)index.at("/pages/1").deepCopy();
    other.withObject("/concepts/0/labels/0").put("value","altered");
    for(byte[] bytes:List.of(canonical(other),new byte[]{1,2,3})){
      db.update("update ouf_ingestion.codelist_content set content=? where tenant=? and digest=?",bytes,tenant,page);
      assertThrows(IllegalArgumentException.class,()->resolves(first,true));
      assertEquals(List.of("PAGE_I 1"),stage(first).pages());
      assertArrayEquals(sound,db.queryForObject("select content from ouf_ingestion.codelist_content where tenant=? and digest=?",
          byte[].class,tenant,page));
      resolves(first,true);
    }
  }
  @Test void proofsOfAnotherSourceAreNeverCopied()throws Exception{
    var index=index(300,true);
    String tenant=ente();
    var first=owned(index,tenant,"first");
    stage(first);
    // The second source names the very receipt and evidence already kept for the first.
    var stolen=mapping(first);
    stolen.withObject("/scope").put("sourceId","second");
    var semantic=new Semantic(first);
    assertThrows(LotRuntime.Transient.class,()->client(semantic,tenant).stageV2(stolen));
    assertEquals(List.of("ARTIFACT_I_receipt"),semantic.asked);
    assertEquals(0,db.queryForObject("""
        select count(*) from ouf_ingestion.codelist_artifact where tenant=? and source_id='second'
        """,Integer.class,tenant));
  }

  private String reading(String tenant,JsonNode f){
    return h(arr().add(tenant).add("INDEX_I").add(str(f.get("manifest"),"indexHash")));
  }

  @Test void afterAnInterruptionOnlyTheMissingPagesAreAsked()throws Exception{
    var f=owned(index(2560,true),ente(),"first");
    String tenant=str(f.get("receipt"),"tenant");
    var semantic=new Semantic(f);
    semantic.before=n->{if(n==6)throw new LotRuntime.Transient(null);};
    assertThrows(LotRuntime.Transient.class,()->client(semantic,tenant).stageV2(mapping(f)));
    int kept=rows(tenant,"first",digests(f));
    assertTrue(kept>=6 && kept<10,"kept "+kept);
    // The process died there: neither the reading nor its page was closed.
    db.update("""
        insert into ouf_ingestion.codelist_read as r(read_key,fence,started_at,due) values(?,7,now(),now()+interval '30 seconds')
        on conflict(read_key) do update set fence=r.fence+1,due=excluded.due
        """,reading(tenant,f));
    db.update("update ouf_ingestion.codelist_read set due=now() where retry_tenant=?",tenant);
    var restarted=new Semantic(f);
    var wait=assertThrows(LotRuntime.Transient.class,()->client(restarted,tenant).stageV2(mapping(f)));
    assertTrue(wait.after.toSeconds()<=30);
    assertEquals(List.of(),restarted.asked);
    db.update("update ouf_ingestion.codelist_read set due=now() where read_key=?",reading(tenant,f));
    client(restarted,tenant).stageV2(mapping(f));
    assertEquals(10-kept,restarted.pages().size());
    assertEquals(10-kept,restarted.asked.size());
    assertTrue(restarted.pages().contains("PAGE_I 6"));
    resolves(f,true);
  }

  @Test void whoArrivesDuringTheReadingWaitsForItsRealProgress()throws Exception{
    var index=index(20*256,true);
    String tenant=ente();
    var f=owned(index,tenant,"first");
    var semantic=new Semantic(f);
    // Four pages travel together: the picture is still only when all four have been asked.
    var held=new CountDownLatch(4);
    var release=new CountDownLatch(1);
    semantic.before=n->{
      Thread.sleep(50);
      if(n>=16){held.countDown();release.await();}
    };
    try(var pool=Executors.newSingleThreadExecutor()){
      var running=pool.submit(()->client(semantic,tenant).stageV2(mapping(f)));
      try{
        assertTrue(held.await(60,TimeUnit.SECONDS));
        long limit=System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while(rows(tenant,"first",digests(f))<16 && System.nanoTime()<limit)Thread.sleep(20);
        var asked=List.copyOf(semantic.asked);
        // Four pages out of twenty are missing: a fixed half minute would be a lie.
        var wait=assertThrows(LotRuntime.Transient.class,()->client(semantic,tenant).stageV2(mapping(f)));
        assertTrue(wait.after.toSeconds()>=1 && wait.after.toSeconds()<=5,"wait "+wait.after);
        assertEquals(asked,semantic.asked);
        // The other source of the Ente does not start a second download either.
        var second=owned(index,tenant,"second");
        var other=new Semantic(second);
        var patience=assertThrows(LotRuntime.Transient.class,()->client(other,tenant).stageV2(mapping(second)));
        assertTrue(patience.after.toSeconds()>=1 && patience.after.toSeconds()<=5,"wait "+patience.after);
        assertEquals(List.of(),other.pages());
        release.countDown();
        running.get(60,TimeUnit.SECONDS);
        client(other,tenant).stageV2(mapping(second));
        assertEquals(List.of(),other.pages());
      }finally{release.countDown();}
    }
    assertEquals(20,semantic.pages().size());
    assertEquals(20,new HashSet<>(semantic.pages()).size());
    // Nobody waits for a finished reading.
    var idle=new Semantic(f);
    client(idle,tenant).stageV2(mapping(f));
    assertEquals(List.of(),idle.asked);
  }

  @Test void whatAnotherReaderFinishedMeanwhileIsNotAskedAgain()throws Exception{
    var f=owned(index(600,true),ente(),"first");
    String tenant=str(f.get("receipt"),"tenant");
    var first=new AtomicInteger();
    // The other reader completes after this one looked, just before its reservation.
    var late=new JdbcTemplate(db.getDataSource()){
      @Override public <T> List<T> query(String sql,org.springframework.jdbc.core.RowMapper<T> mapper,Object... args){
        if(sql.contains("insert into ouf_ingestion.codelist_read") && first.getAndIncrement()==0)stage(f);
        return super.query(sql,mapper,args);
      }
    };
    var semantic=new Semantic(f);
    new CodelistSemanticClient(late,tx,semantic.gateway,tenant,LIMIT).stageV2(mapping(f));
    assertEquals(List.of(),semantic.asked);
    // The same on a source that already has its proofs and lacks only a page.
    db.update("delete from ouf_ingestion.codelist_artifact where tenant=? and digest=?",tenant,digests(f).getFirst());
    first.set(0);
    new CodelistSemanticClient(late,tx,semantic.gateway,tenant,LIMIT).stageV2(mapping(f));
    assertEquals(List.of(),semantic.asked);
  }

  @Test void aReaderThatLostItsReservationStops()throws Exception{
    var f=owned(index(10*256,true),ente(),"first");
    String tenant=str(f.get("receipt"),"tenant");
    var semantic=new Semantic(f);
    semantic.before=n->{
      if(n==4)assertEquals(1,db.update("update ouf_ingestion.codelist_read set fence=fence+1 where read_key=?",reading(tenant,f)));
    };
    assertThrows(LotRuntime.Transient.class,()->client(semantic,tenant).stageV2(mapping(f)));
    assertTrue(semantic.pages().size()<10,"asked "+semantic.pages());
    // It does not free what now belongs to its successor.
    assertTrue(db.queryForObject("select due>clock_timestamp() from ouf_ingestion.codelist_read where read_key=?",
        Boolean.class,reading(tenant,f)));
  }

  @Test void theInstallationSetsHowManyPagesAreAskedTogether(){
    var runner=new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withPropertyValues("ouf.ingestion.codelist-v1-enabled=true","ouf.ingestion.codelist-semantic-enabled=true")
        .withBean(JdbcTemplate.class,()->db).withBean(TransactionTemplate.class,()->tx)
        .withUserConfiguration(CodelistSemanticClient.class,CodelistGateway.class);
    for(int limit:List.of(4,2))
      (limit==4?runner:runner.withPropertyValues("ouf.ingestion.codelist-page-reads=2")).run(context->assertEquals(limit,
          org.springframework.test.util.ReflectionTestUtils.getField(context.getBean(CodelistSemanticClient.class),"together")));
    runner.withPropertyValues("ouf.ingestion.codelist-page-reads=0").run(context->assertNotNull(context.getStartupFailure()));
  }

  @Test void pagesAreAskedTogetherWithinTheLimit()throws Exception{
    var f=owned(index(35700,true),ente(),"first");
    String tenant=str(f.get("receipt"),"tenant");
    var semantic=new Semantic(f);
    var now=new AtomicInteger();
    var most=new AtomicInteger();
    semantic.before=n->{
      most.accumulateAndGet(now.incrementAndGet(),Math::max);
      try{Thread.sleep(166);}finally{now.decrementAndGet();}
    };
    long start=System.nanoTime();
    client(semantic,tenant).stageV2(mapping(f));
    long read=System.nanoTime();
    assertEquals(140,new HashSet<>(semantic.pages()).size());
    assertEquals(140,semantic.pages().size());
    var second=owned(f,tenant,"second");
    long begin=System.nanoTime();
    assertEquals(List.of(),stage(second).pages());
    long copied=System.nanoTime();
    client(semantic,tenant).stageV2(mapping(f));
    long again=System.nanoTime();
    System.out.printf("CODELIST_INDEX_READ pages=140 together=%d readMs=%d copyMs=%d againMs=%d%n",
        most.get(),(read-start)/1000000,(copied-begin)/1000000,(again-copied)/1000000);
    assertTrue(most.get()>1 && most.get()<=4,"together "+most.get());
  }
}
