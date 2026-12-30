package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.VocabularyMemory.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.ref.Reference;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One vocabulary for all the sources of an Ente, inside a part of the heap that is never exceeded. */
class CodelistMemoryTest {
  private static long pages(Artifacts db){return db.read.stream().distinct().count();}

  @Test void sourcesShareTheVocabularyAndKeepTheirOwnProofs()throws Exception{
    var db=new Artifacts();
    var f=named(rich(600,"x"));
    var mine=approve(db,f,12);
    var cache=cache(db);
    var first=compile(cache,mine.getFirst());
    first.resolve(cell(mine.getFirst(),name(5,"x")));
    long one=cache.memory.bytes();
    // Receipt, evidence, manifest and three pages.
    assertEquals(6,db.read.size());
    for(var other:mine.subList(1,12)){
      var resolver=compile(cache,other);
      assertNotSame(first,resolver);
      assertEquals(other.get("receipt"),resolver.receipt);
      assertEquals(first.resolve(cell(other,name(5,"x"))).get("iri"),resolver.resolve(cell(other,name(5,"x"))).get("iri"));
    }
    // Only its receipt and its evidence for each other source.
    assertEquals(6+2*11,db.read.size());
    assertEquals(6+2*11,pages(db));
    assertTrue(cache.memory.bytes()<one+11*60_000,"one "+one+" twelve "+cache.memory.bytes());
  }

  @Test void columnsWithOtherNamesShareTheSearchAndSignTheirOwnProof()throws Exception{
    var db=new Artifacts();
    var f=named(rich(300,"x"));
    var renamed=source(f,"renamed");
    var text=renamed.toString().replace("\"field\":"+f.at("/published/rule/field"),"\"field\":\"/COMUNE_NASCITA\"");
    renamed=(ObjectNode)parse(text.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    CodelistV2ScaleTest.seal(renamed);
    db.add(f);
    db.add(renamed);
    var cache=cache(db);
    var first=compile(cache,f).resolve(cell(f,name(6,"x")));
    long before=cache.memory.bytes();
    var second=compile(cache,renamed).resolve(cell(renamed,name(6,"x")));
    assertTrue(cache.memory.bytes()-before<60_000);
    assertTrue(first.has("iri"));
    assertEquals(first.get("iri"),second.get("iri"));
    assertEquals("/COMUNE_NASCITA",second.at("/routesUsed/0/field").textValue());
    assertEquals(f.at("/published/rule/field"),first.at("/routesUsed/0/field"));
  }

  @Test void aSourceWithoutItsOwnArtifactsNeverReadsTheCopyOfAnother()throws Exception{
    var db=new Artifacts();
    var f=named(rich(600,"x"));
    var mine=approve(db,f,2);
    var cache=cache(db);
    compile(cache,mine.getFirst());
    String page=Artifacts.right("source-1",f.at("/manifest/pages/1/pageHash").textValue());
    assertTrue(db.owned.remove(page));
    assertThrows(LotRuntime.Transient.class,()->compile(cache,mine.getLast()));
    db.owned.add(page);
    var second=compile(cache,mine.getLast());
    var input=cell(mine.getLast(),name(5,"x"));
    assertTrue(second.resolve(input).has("iri"));
    // Withdrawn while it is running. What comes into memory again belongs to the other source.
    db.owned.remove(page);
    cache.memory.clear();
    assertTrue(compile(cache,mine.getFirst()).resolve(cell(mine.getFirst(),name(5,"x"))).has("iri"));
    assertThrows(LotRuntime.Transient.class,()->second.resolve(input));
    assertThrows(LotRuntime.Transient.class,()->compile(cache,mine.getLast()));
    assertTrue(compile(cache,mine.getFirst()).resolve(cell(mine.getFirst(),name(6,"x"))).has("iri"));
  }

  /** What was approved is not wrong because a page cannot be read again now. */
  @Test void aVocabularyLostWhileReadingRowsIsAWait()throws Exception{
    var db=new Artifacts();
    var f=named(rich(300,"x"));
    var mine=approve(db,f,1).getFirst();
    var cache=cache(db);
    var resolver=compile(cache,mine);
    var expected=resolver.resolve(cell(mine,name(9,"x")));
    cache.memory.clear();
    assertEquals(expected,resolver.resolve(cell(mine,name(9,"x"))));
    cache.memory.clear();
    String digest=f.at("/manifest/pages/0/pageHash").textValue();
    var bytes=db.contents.put(digest,canonical(obj().put("damaged",true)));
    var wait=assertThrows(LotRuntime.Transient.class,()->resolver.resolve(cell(mine,name(9,"x"))));
    assertFalse(LotFailure.of(wait).definitive());
    // While a rule is being verified damaged proofs stay a refusal.
    assertThrows(IllegalArgumentException.class,()->compile(cache,mine));
    db.contents.put(digest,bytes);
    assertEquals(expected,resolver.resolve(cell(mine,name(9,"x"))));
  }

  @Test void whatNeverFitsIsRefusedAtOnceWithItsReason()throws Exception{
    var db=new Artifacts();
    var mine=approve(db,named(rich(600,"x")),1).getFirst();
    var cache=cache(db);
    compile(cache,mine);
    long enough=cache.memory.peak();
    var small=cache(db);
    // The vocabulary fits, its search does not fit beside it.
    small.byteLimit=enough*9/10;
    for(int i=0;i<2;i++){
      long start=System.nanoTime();
      var refused=assertThrows(LotRuntime.Transient.class,()->compile(small,mine));
      assertTrue(Duration.ofNanos(System.nanoTime()-start).toSeconds()<5);
      assertEquals("ING_CODELIST_MEMORY_LIMIT",refused.getCause().getMessage());
      assertEquals(422,LotFailure.response(refused,403));
      assertEquals(LotFailure.Reason.CONFIGURATION,LotFailure.of(refused).reason());
      assertFalse(LotFailure.of(refused).definitive());
    }
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST","/ingestion/mapping-compatibility");
    request.setAttribute("codelistExchange",true);
    var answer=new MappingApi(null,null).refused(assertThrows(LotRuntime.Transient.class,()->compile(small,mine)),request);
    assertEquals(422,answer.getStatusCode().value());
    assertEquals(Map.of("code","ING_CODELIST_MEMORY_LIMIT"),answer.getBody());
    // A larger limit is enough.
    small.byteLimit=2*enough;
    compile(small,mine);
  }

  /** Two columns of the same file read two vocabularies, cell after cell: each fits, together they do not. */
  @Test void vocabulariesThatNeverFitTogetherAreRefusedBeforeTheApproval()throws Exception{
    var db=new Artifacts();
    var first=approve(db,named(rich(600,"x")),1).getFirst();
    var second=approve(db,named(rich(600,"y")),1).getFirst();
    var cache=cache(db);
    compile(cache,first);
    long one=cache.memory.bytes();
    compile(cache,second);
    long both=cache.memory.bytes();
    assertTrue(both>one*3/2,"one "+one+" both "+both);
    // Enough for both.
    cache.together(List.of(compile(cache,first),compile(cache,second)));
    // Enough for each one, compiled alone, in turn.
    var small=cache(db);
    small.byteLimit=one+one/4;
    var columns=List.of(compile(small,first),compile(small,second));
    var refused=assertThrows(LotRuntime.Transient.class,()->small.together(columns));
    assertTrue(CodelistMemory.tooLarge(refused));
    assertEquals(LotFailure.Reason.CONFIGURATION,LotFailure.of(refused).reason());
    assertFalse(LotFailure.of(refused).definitive());
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST","/ingestion/mapping-compatibility");
    request.setAttribute("codelistExchange",true);
    var answer=new MappingApi(null,null).refused(refused,request);
    assertEquals(422,answer.getStatusCode().value());
    assertEquals(Map.of("code","ING_CODELIST_MEMORY_LIMIT"),answer.getBody());
    // The same vocabulary in two columns counts once, and a file with one vocabulary is not touched.
    small.together(List.of(columns.getFirst(),compile(small,first)));
    small.together(List.of());
    // A larger limit is enough.
    small.byteLimit=2*both;
    small.together(columns);
  }

  @Test void aRefusedMemoryIsNeverAttested(@TempDir Path dir)throws Exception{
    var fixture=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve("two-vocabularies.json")));
    var candidate=(ObjectNode)fixture.required("candidate");
    var issued=fixture.at("/grant/grant");
    String until=java.time.Instant.now().plusSeconds(3600).toString();
    var grant=obj().put("expiresAt",until).put("attestationExpiresAt",until);
    for(String field:List.of("scope","withdrawalSequence","bundleHash","generation","reserved","policyVerified","historyVerified",
        "newPractice","candidateHash","evidenceHash","onboardingClient","gatewayCertificateSha256","extensions"))
      grant.set(field,issued.required(field));
    var scope=candidate.at("/mapping/scope");
    var gateway=new MappingActivation.Gateway(candidate,str(scope,"tenant")){
      @Override JsonNode candidate(JsonNode request,LotCredentials credentials){return CsvWorkersPostgresTest.approved(request);}
    };
    var installation=new MappingInstallation(gateway,new ExecutionGatewayClient(JSON,null,"https://test.invalid","unused"),
        dir.toString(),2000000,dir.toString(),CsvWorkersPostgresTest.apiDirectory(dir),"unused","",str(scope,"tenant"),"reader-i","reader-u",
        "/api/internal/v1/onboarding/ingestion-decision","/api/internal/v1/authorization/ingestion-decision",false);
    var reservations=org.mockito.Mockito.mock(PeriodicReservationRepository.class);
    org.mockito.Mockito.when(reservations.csvReserved(scope)).thenReturn(true);
    org.mockito.Mockito.when(reservations.confirmed(scope)).thenReturn(true);
    installation.configurePeriodic(PeriodicProfile.empty(),reservations,new MappingServiceIdentity(null,str(grant,"onboardingClient"),
        "other",str(grant,"gatewayCertificateSha256"),str(scope,"tenant")),null,"",false,true,true);
    installation.configureCsv("part-0",CsvWorkersPostgresTest.csvDirectory(dir),"https://exchange.invalid");
    var cache=org.mockito.Mockito.spy(CsvAgreementV3Test.cache(fixture));
    org.mockito.Mockito.doNothing().when(cache).stage(org.mockito.ArgumentMatchers.any());
    org.mockito.Mockito.doNothing().when(cache).remember(org.mockito.ArgumentMatchers.any());
    installation.codelists=cache;
    installation.csvLocalKeyEnabled=installation.linksChoice=true;
    var tooLarge=new LotRuntime.Transient(Duration.ofSeconds(900),new CodelistMemory.TooLarge());
    org.mockito.Mockito.doThrow(tooLarge).when(cache).together(org.mockito.ArgumentMatchers.argThat(all->all.size()==2));
    ExchangeScope.run(true,()->{
      org.mockito.Mockito.when(reservations.read(scope,false)).thenReturn(PeriodicPreflight.of(grant));
      assertSame(tooLarge,assertThrows(LotRuntime.Transient.class,()->installation.compatibility(candidate,grant)));
      return null;
    });
    assertFalse(installation.journal.<Boolean>control(scope,s->s.has("attestation")));
    assertFalse(Files.exists(dir.resolve(PeriodicPreflight.name(scope))));
    org.mockito.Mockito.verify(reservations,org.mockito.Mockito.never())
        .checkedCsv(org.mockito.ArgumentMatchers.any(CsvPublication.class),org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.anyBoolean(),org.mockito.ArgumentMatchers.any());
  }

  @Test void theLimitFollowsTheHeapAndTheInstallationOnlyLowersIt(){
    var cache=cache(null);
    long heap=Runtime.getRuntime().maxMemory();
    cache.byteLimit=Long.MAX_VALUE;
    assertEquals((long)(heap*cache.heapFraction),cache.limit());
    cache.byteLimit=1000;
    assertEquals(1000,cache.limit());
    for(double wrong:new double[]{0,1,-1,Double.NaN}){
      cache.heapFraction=wrong;
      assertThrows(IllegalStateException.class,cache::check);
    }
  }

  private static CodelistMemory memory(long limit,Duration turn){return new CodelistMemory(()->limit,turn);}

  @Test void concurrentLoadsNeverExceedTheLimitAndAllEnd()throws Exception{
    var memory=memory(1000,Duration.ofMillis(5));
    var alive=new AtomicInteger();
    var loads=new AtomicInteger();
    var random=new Random(450);
    try(var pool=Executors.newFixedThreadPool(8)){
      var all=new ArrayList<Future<?>>();
      for(int i=0;i<400;i++){
        int key=random.nextInt(12),weight=100+key*40;
        all.add(pool.submit(()->memory.use(key,charge->{
          loads.incrementAndGet();
          charge.expect(5000);
          for(int part=1;part<=4;part++)charge.upTo(weight*part/4);
          assertTrue(memory.bytes()<=1000);
          return weight;
        },value->{
          assertEquals(weight,(int)value);
          alive.incrementAndGet();
          return value;
        })));
      }
      for(var one:all)one.get(60,TimeUnit.SECONDS);
    }
    assertEquals(400,alive.get());
    assertTrue(loads.get()>12);
    assertTrue(memory.peak()<=1000,"peak "+memory.peak());
  }

  @Test void whatIsBeingReadLeavesOnlyAtTheEndOfTheCall()throws Exception{
    var memory=memory(100,Duration.ofMillis(1));
    var reading=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    try(var pool=Executors.newFixedThreadPool(2)){
      var first=pool.submit(()->memory.use("a",charge->{charge.upTo(80);return "a";},value->{
        reading.countDown();
        try{release.await();}catch(InterruptedException stopped){throw new IllegalStateException();}
        return value;
      }));
      reading.await();
      Thread.sleep(5);
      var second=pool.submit(()->memory.use("b",charge->{charge.upTo(60);return "b";},value->value));
      Thread.sleep(100);
      assertFalse(second.isDone());
      assertEquals(80,memory.bytes());
      release.countDown();
      assertEquals("a",first.get(5,TimeUnit.SECONDS));
      assertEquals("b",second.get(5,TimeUnit.SECONDS));
    }
    assertEquals(60,memory.bytes());
    assertEquals(80,memory.peak());
  }

  @Test void twoVocabulariesThatDoNotFitTogetherTakeTurns(){
    var memory=memory(100,Duration.ofMillis(300));
    var loads=new AtomicInteger();
    long end=System.nanoTime()+Duration.ofMillis(1500).toNanos();
    int cells=0;
    while(System.nanoTime()<end){
      String key=cells++%2==0?"a":"b";
      memory.use(key,charge->{charge.upTo(60);loads.incrementAndGet();return key;},value->value);
    }
    assertTrue(loads.get()>=3 && loads.get()<=7,"loads "+loads.get());
  }

  @Test void aFailedLoadGivesEverythingBack(){
    var memory=memory(100,Duration.ofMillis(1));
    for(int i=0;i<3;i++)assertThrows(IllegalStateException.class,()->memory.use("a",charge->{
      charge.expect(90);
      charge.upTo(50);
      throw new IllegalStateException();
    },value->value));
    assertEquals(0,memory.bytes());
    // A forecast is not a weight, and does not refuse what fits.
    memory.use("a",charge->{charge.expect(1000);charge.upTo(50);return "a";},value->value);
    assertEquals(50,memory.bytes());
    // What a loader borrows must fit with what it makes.
    var refused=assertThrows(LotRuntime.Transient.class,()->memory.use("b",charge->memory.use("a",none->"a",value->{
      charge.upTo(60);
      return "b";
    }),value->value));
    assertTrue(CodelistMemory.tooLarge(refused));
    assertEquals("b",memory.use("b",charge->memory.use("a",none->"a",value->{charge.upTo(50);return "b";}),value->value));
    assertEquals(100,memory.bytes());
  }

  @Test void lightValuesNeverPushTheLimit(){
    var memory=memory(100,Duration.ofMillis(300));
    memory.use("heavy",charge->{charge.upTo(80);return "a";},value->value);
    for(int i=0;i<50;i++)memory.keep(i,"light "+i,10);
    assertEquals(100,memory.bytes());
    assertTrue(memory.resident("heavy"));
    assertEquals("light 49",memory.get(49));
    assertNull(memory.get(0));
  }

  private static ObjectNode shape(int size,String kind)throws Exception{
    var f=rich(size,"x");
    if("codes".equals(kind)){
      CodelistV3Test.upgrade(f);
      return f;
    }
    if("long".equals(kind)){
      for(var page:f.get("pages"))for(var c:page.get("concepts"))for(var label:c.get("labels"))
        ((ObjectNode)label).put("value",label.get("value").textValue()+" dichiarazione \u00e0 "+c.get("iri").textValue().hashCode()+" attivit\u00e0 di servizio");
      reseal(f);
    }
    return named(f);
  }
  private static void reseal(ObjectNode f){
    var manifest=f.withObject("/manifest");
    var projection=obj();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    var all=projection.putArray("concepts");
    for(var page:f.get("pages")){
      page.get("concepts").forEach(all::add);
      manifest.withObject("/pages/"+page.get("number")).put("pageHash",h(page));
    }
    manifest.put("snapshotHash",h(projection));
    f.withObject("/published/rule").set("snapshotHash",manifest.get("snapshotHash"));
  }
  /** The engine fills itself cell by cell: here with every interval, every decision and the bounds of long cells. */
  @Test void theWeightCoversTheHeapReallyTaken()throws Exception{
    for(String kind:List.of("names","codes","long"))for(int size:new int[]{700,4000}){
      var f=shape(size,kind);
      long json=0;
      for(var page:f.get("pages"))json+=canonical(page).length;
      index(f);
      var weights=new long[2];
      long base=heap();
      var index=new CodelistV2Index(f.get("manifest"),(i,d)->parse(canonical(f.get("pages").get(i))),b->weights[0]=b);
      long vocabulary=heap()-base;
      var search=new CodelistV3.Search(compiledRequest(f,index),index,b->weights[1]=b);
      for(int year=1860;year<1964;year+=3)for(int n=0;n<100;n++)
        search.lookup(List.of(name(n*7+year,"x")+" "+year),java.time.LocalDate.of(year,6,1));
      search.lookup(List.of("x".repeat(5000)),java.time.LocalDate.of(1990,6,1));
      long engine=heap()-base-vocabulary;
      System.out.printf("CODELIST_MEMORY %s concepts=%d json=%d index=%d weight=%d search=%d weight=%d%n",
          kind,size,json,vocabulary,weights[0],engine,weights[1]);
      Reference.reachabilityFence(search);
      Reference.reachabilityFence(index);
      Reference.reachabilityFence(f);
      long noise=1<<20;
      assertTrue(vocabulary<=weights[0]+noise && engine<=weights[1]+noise,kind+" "+size);
      assertTrue(weights[0]<=2*vocabulary+noise && weights[1]<=2*engine+8*noise,kind+" "+size);
    }
  }
  private static JsonNode compiledRequest(JsonNode f,CodelistV2Index index){
    return new CodelistV2(f.get("published"),f.get("receipt"),f.get("evidence"),held(index),true).engine.request;
  }

  /** The incident: a small heap, many sources, one vocabulary. Before, the sixth source found no room. */
  @Test void aSmallHeapServesAHundredSources(@TempDir Path dir)throws Exception{
    var options=dir.resolve("options");
    Files.writeString(options,"-cp \""+System.getProperty("java.class.path").replace("\\","/")+"\"\n");
    var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"-Xmx320m",
        "-XX:+UseSerialGC","-XX:+ExitOnOutOfMemoryError","@"+options,VocabularyMemory.class.getName(),"6000","100")
        .redirectErrorStream(true).redirectOutput(dir.resolve("out").toFile()).start();
    try{
      assertTrue(process.waitFor(150,TimeUnit.SECONDS),"stuck");
      var out=Files.readString(dir.resolve("out"));
      assertEquals(0,process.exitValue(),out);
      assertTrue(out.contains("DONE sources=100"),out);
    }finally{process.destroyForcibly().waitFor();}
  }
}
