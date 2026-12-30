package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.util.ReflectionTestUtils.setField;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

/** How long a ready file waits for its admission, whatever the others do. The clock is fake. */
class CsvAdmissionsTest {
  private static final long START=1_800_000_000L;
  @TempDir Path dir;
  private final AtomicLong time=new AtomicLong(START);
  private final Clock clock=new Clock(){
    public ZoneId getZone(){return ZoneOffset.UTC;}
    public Clock withZone(ZoneId zone){return this;}
    public Instant instant(){return Instant.ofEpochSecond(time.get());}
  };
  private final ExecutorService pool=Executors.newCachedThreadPool();
  @AfterEach void stop(){pool.shutdownNow();}

  private static JsonNode scope(String source){return scope(source,"b-"+source);}
  private static JsonNode scope(String source,String bundle){
    return obj().put("tenant","t").put("sourceId",source).put("typeCode","x").put("bundleRef",bundle).put("bundleVersion","1");
  }

  /** The states of the journal, and what each admission does. Everything asked of the owners is counted. */
  private class Peers implements CsvAdmissions.Owner {
    final ConcurrentSkipListMap<String,JsonNode> listed=new ConcurrentSkipListMap<>();
    final Set<JsonNode> decided=ConcurrentHashMap.newKeySet();
    final Map<JsonNode,CsvAdmission.Turn> turns=new ConcurrentHashMap<>();
    final Map<String,Long> begun=new ConcurrentHashMap<>();
    final List<String> order=Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger inbox=new AtomicInteger(),readings=new AtomicInteger(),reads=new AtomicInteger();
    final Map<String,Runnable> work=new ConcurrentHashMap<>();
    boolean unavailable;
    JsonNode add(JsonNode scope,boolean publication){
      listed.put(PeriodicPreflight.name(scope),scope);
      if(publication)publish(scope);
      return scope;
    }
    void publish(JsonNode scope){decided.add(scope);inbox.incrementAndGet();}
    @Override public List<JsonNode> page(String after,int size){
      if(unavailable)throw new IllegalStateException("database");
      return listed.tailMap(after,false).values().stream().limit(size).toList();
    }
    @Override public Object inbox(){return inbox.get();}
    @Override public Set<JsonNode> published(Collection<JsonNode> scopes){
      readings.incrementAndGet();
      var found=new HashSet<>(scopes);
      found.retainAll(decided);
      return found;
    }
    @Override public CsvAdmission.Turn turn(JsonNode scope){
      reads.incrementAndGet();
      return turns.getOrDefault(scope,new CsvAdmission.Turn(0,false));
    }
    @Override public boolean admit(JsonNode scope){
      String source=str(scope,"sourceId");
      begun.putIfAbsent(source,time.get()-START);
      order.add(str(scope,"bundleRef"));
      work.getOrDefault(source,()->{}).run();
      turns.put(scope,new CsvAdmission.Turn(Long.MAX_VALUE,false));
      listed.remove(PeriodicPreflight.name(scope));
      return true;
    }
    void pause(JsonNode scope,long seconds){turns.put(scope,new CsvAdmission.Turn(time.get()+seconds,true));}
  }
  private final Peers peers=new Peers();

  private static void await(BooleanSupplier done)throws Exception{
    for(long end=System.nanoTime()+20_000_000_000L;!done.getAsBoolean();Thread.sleep(2))
      assertTrue(System.nanoTime()<end,"never happened");
  }
  private interface BooleanSupplier {boolean getAsBoolean();}

  /** The pass of the lots may meet a reservation while the list is being examined. */
  @Test void anAdmissionQueuedMeanwhileByItsLotIsTriedOnce()throws Exception{
    var slow=new CountDownLatch(1);
    var met=new AtomicReference<Runnable>(()->{});
    var owner=new Peers(){
      @Override public Set<JsonNode> published(Collection<JsonNode> scopes){
        met.getAndSet(()->{}).run();
        return super.published(scopes);
      }
    };
    owner.work.put("slow",()->{
      try{slow.await();}catch(InterruptedException stopped){Thread.currentThread().interrupt();}
    });
    var admissions=new CsvAdmissions(owner,clock,1,pool);
    owner.add(scope("slow"),true);
    admissions.pass();
    var one=owner.add(scope("one"),true);
    var two=owner.add(scope("two"),false);
    met.set(()->{
      assertFalse(admissions.resume(one));
      assertFalse(admissions.resume(two));
    });
    admissions.pass();
    assertTrue(admissions.busy(one));
    assertTrue(admissions.busy(two));
    slow.countDown();
    await(()->owner.order.size()>=3 && !admissions.busy(one) && !admissions.busy(two));
    assertEquals(List.of("b-slow","b-one","b-two"),owner.order);
  }

  /** Everything is published. The mocks are the reservations and the owners. */
  private static MappingInstallation installation(LotJournal journal,NavigableMap<String,JsonNode> listed){
    var installation=mock(MappingInstallation.class);
    installation.bulk=LotBulkSettings.OFF;
    setField(installation,"journal",journal);
    var authority=mock(MappingAuthority.class);
    var inbox=mock(MappingWithdrawals.class);
    setField(authority,"withdrawals",inbox);
    setField(installation,"authority",authority);
    when(inbox.decided(any())).thenAnswer(call->new HashSet<>(call.<Collection<JsonNode>>getArgument(0)));
    when(installation.waitingCsv(anyString(),anyInt())).thenAnswer(call->
        listed.tailMap(call.getArgument(0),false).values().stream().limit(call.<Integer>getArgument(1)).toList());
    return installation;
  }

  /** The service starts the admissions with its scheduled work, on their own threads, and stops them. */
  @Test void theServiceAdmitsWithoutThePassOfTheLots()throws Exception{
    var listed=new ConcurrentSkipListMap<String,JsonNode>();
    var installation=installation(new LotJournal(dir,2_000_000),listed);
    var threads=new LinkedBlockingQueue<String>();
    when(installation.admitting(any())).thenAnswer(call->{
      threads.add(Thread.currentThread().getName());
      throw new LotRuntime.Transient(null);
    });
    var first=new AtomicBoolean(true);
    when(installation.waitingCsv(anyString(),anyInt())).thenAnswer(call->{
      if(first.getAndSet(false))throw new StackOverflowError(); // It does not end the passes.
      return List.copyOf(listed.values());
    });
    var worker=new MappingWorker(installation,null,null,false,16,5000);
    setField(worker,"pollMs",20L);
    worker.configureTasks(new org.springframework.scheduling.config.ScheduledTaskRegistrar());
    try{
      listed.put("one",scope("one"));
      assertTrue(threads.poll(20,TimeUnit.SECONDS).startsWith("csv-admission-"));
    }finally{worker.stop();}
    Thread.sleep(50);
    clearInvocations(installation);
    Thread.sleep(200);
    verify(installation,never()).waitingCsv(anyString(),anyInt());
  }

  @Test void readyFilesDoNotWaitForThoseThatWaitNorForASlowOne()throws Exception{
    var journal=new LotJournal(dir,2_000_000);
    var listed=new ConcurrentSkipListMap<String,JsonNode>();
    var waiting=new HashSet<String>();
    for(int i=0;i<1011;i++){
      var scope=scope("s"+i);
      listed.put(PeriodicPreflight.name(scope),scope);
      if(i>=1000)continue;
      waiting.add("s"+i);
      journal.control(arr().add("csv-admission").add(scope),s->s.put("state","PAUSED").put("start",time.get())
          .put("attempts",9).put("consecutiveFailures",9).put("due",time.get()+100_000).put("reason","SERVICE").put("since",time.get()));
    }
    var installation=installation(journal,listed);
    var inbox=installation.authority.withdrawals;
    var begun=new ConcurrentHashMap<String,Long>();
    var slow=new CountDownLatch(1);
    when(installation.admitting(any())).thenAnswer(call->{
      String source=str(call.getArgument(0),"sourceId");
      begun.putIfAbsent(source,time.get()-START);
      if(source.equals("s1010"))slow.await();
      throw new LotRuntime.Transient(null);
    });
    var worker=new MappingWorker(installation,null,null,false,clock);
    worker.admitBeside(4,pool);
    try{
      worker.poll();
      await(()->begun.size()==11);
      assertEquals(Set.of(0L),new HashSet<>(begun.values()));
      assertTrue(Collections.disjoint(waiting,begun.keySet()));
      // The slow one is still there, and nobody is asked again before the time.
      clearInvocations(installation,inbox);
      for(int i=0;i<4;i++)worker.poll();
      verify(installation,never()).csv(any());
      verify(inbox,never()).decided(any());
    }finally{slow.countDown();}
  }

  @Test void whoWaitsForAPublicationCostsNothingUntilAnEventArrives(){
    for(int i=0;i<2500;i++)peers.add(scope("s"+i),false);
    var admissions=new CsvAdmissions(peers,clock,1,Runnable::run);
    admissions.pass();
    assertEquals(3,peers.readings.get()); // One for each page of the list.
    for(int i=0;i<20;i++){time.incrementAndGet();admissions.pass();}
    assertEquals(3,peers.readings.get());
    assertEquals(0,peers.reads.get());
    peers.publish(scope("s1234"));
    admissions.pass();
    assertEquals(Map.of("s1234",21L-1),peers.begun);
  }

  @Test void anEventThatArrivesDuringTheAttemptIsNotLost()throws Exception{
    var scope=peers.add(scope("s"),true);
    var entered=new CountDownLatch(1);
    var resume=new CountDownLatch(1);
    var tries=new AtomicInteger();
    var admissions=new CsvAdmissions(new Delegate(peers){
      @Override public boolean admit(JsonNode s){
        if(tries.incrementAndGet()>1)return super.admit(s);
        entered.countDown();
        try{resume.await();}catch(InterruptedException stopped){throw new LotRuntime.Transient(null);}
        return false;
      }
    },clock,2,pool);
    admissions.pass();
    entered.await();
    peers.publish(scope);
    admissions.pass(); // It sees the new inbox while the attempt with the old one is running.
    resume.countDown();
    await(()->!admissions.busy(scope));
    admissions.pass();
    await(()->peers.begun.containsKey("s"));
    assertEquals(2,tries.get());
  }
  private static class Delegate implements CsvAdmissions.Owner {
    final CsvAdmissions.Owner to;
    Delegate(CsvAdmissions.Owner to){this.to=to;}
    @Override public List<JsonNode> page(String after,int size){return to.page(after,size);}
    @Override public Object inbox(){return to.inbox();}
    @Override public Set<JsonNode> published(Collection<JsonNode> scopes){return to.published(scopes);}
    @Override public CsvAdmission.Turn turn(JsonNode scope){return to.turn(scope);}
    @Override public boolean admit(JsonNode scope){return to.admit(scope);}
  }

  /** Four sources that answer after a minute, and fail: from the second time they hold two places at most. */
  @Test void stoppedSourcesLeavePlacesToTheOthers()throws Exception{
    var resume=new CountDownLatch(1);
    for(int i=0;i<6;i++){
      var scope=peers.add(scope("slow"+i),true);
      peers.turns.put(scope,new CsvAdmission.Turn(time.get(),true));
      peers.work.put("slow"+i,()->{
        try{resume.await();}catch(InterruptedException stopped){throw new LotRuntime.Transient(null);}
      });
    }
    var admissions=new CsvAdmissions(peers,clock,4,pool);
    admissions.pass();
    await(()->peers.begun.size()==2);
    for(int i=0;i<20;i++)peers.add(scope("s"+i),true);
    admissions.pass();
    await(()->peers.begun.size()==22);
    assertEquals(2,peers.begun.keySet().stream().filter(s->s.startsWith("slow")).count());
    resume.countDown();
    await(()->peers.begun.size()==26);
  }

  @Test void newArrivalsDoNotOvertakeAndASourceHasOnePlace()throws Exception{
    var resume=new Semaphore(0);
    var most=new AtomicInteger();
    var now=new AtomicInteger();
    peers.work.put("same",()->{
      most.accumulateAndGet(now.incrementAndGet(),Math::max);
      resume.acquireUninterruptibly();
      now.decrementAndGet();
    });
    for(int i=0;i<3;i++)peers.add(scope("same","b"+i),true);
    var admissions=new CsvAdmissions(peers,clock,3,pool);
    admissions.pass();
    await(()->peers.order.size()==1);
    var first=List.copyOf(peers.listed.values().stream().map(s->str(s,"bundleRef")).toList());
    for(int i=3;i<9;i++){
      peers.add(scope("same","b"+i),true);
      admissions.pass();
    }
    resume.release(9);
    await(()->peers.order.size()==9);
    assertEquals(first,peers.order.subList(0,3));
    assertEquals(1,most.get());
  }

  @Test void whatLeftTheListIsNotTried()throws Exception{
    var resume=new CountDownLatch(1);
    var first=peers.add(scope("a"),true);
    peers.work.put("a",()->{
      try{resume.await();}catch(InterruptedException stopped){throw new LotRuntime.Transient(null);}
    });
    var admissions=new CsvAdmissions(peers,clock,1,pool);
    admissions.pass();
    await(()->peers.begun.containsKey("a"));
    var expired=peers.add(scope("b"),true);
    var hidden=peers.add(scope("c"),true);
    admissions.pass();
    peers.listed.remove(PeriodicPreflight.name(expired));
    admissions.pass();
    assertFalse(admissions.busy(expired));
    assertTrue(admissions.busy(hidden));
    // Without the list nobody knows what has expired. The lot in the journal does not depend on it.
    var lot=scope("d");
    admissions.resume(lot);
    peers.unavailable=true;
    assertThrows(IllegalStateException.class,admissions::pass);
    assertFalse(admissions.busy(hidden));
    assertTrue(admissions.busy(lot));
    resume.countDown();
    await(()->peers.begun.containsKey("d"));
    peers.unavailable=false;
    await(()->!admissions.busy(lot));
    admissions.pass();
    await(()->peers.begun.containsKey("c"));
    assertFalse(peers.begun.containsKey("b"));
    assertFalse(admissions.busy(first));
  }

  @Test void aPauseIsRespectedAndThenTriedAgainFromTheFirstPass(){
    var scope=peers.add(scope("s"),true);
    peers.pause(scope,30);
    var admissions=new CsvAdmissions(peers,clock,1,Runnable::run);
    for(int i=0;i<30;i++){admissions.pass();time.incrementAndGet();}
    assertEquals(1,peers.reads.get());
    assertTrue(peers.begun.isEmpty());
    peers.turns.remove(scope);
    admissions.pass();
    assertEquals(Map.of("s",30L),peers.begun);
  }

  @Test void anErrorFreesItsPlace(){
    peers.add(scope("s"),true);
    peers.work.put("s",()->{throw new StackOverflowError();});
    var admissions=new CsvAdmissions(peers,clock,1,Runnable::run);
    assertThrows(StackOverflowError.class,admissions::pass);
    peers.work.clear();
    time.addAndGet(1);
    admissions.pass();
    assertTrue(peers.listed.isEmpty());
  }

  /** Two threads of the same process take turns on a control: a collision is not a failure with its own pause. */
  @Test void threadsOfOneProcessTakeTurnsOnTheJournal()throws Exception{
    var journal=new LotJournal(dir,2_000_000);
    var key=arr().add("shared");
    var all=new ArrayList<Future<?>>();
    for(int i=0;i<8;i++)all.add(pool.submit(()->{
      for(int n=0;n<25;n++)journal.control(key,s->s.put("n",s.path("n").asInt()+1));
    }));
    for(var one:all)one.get();
    assertEquals(200,journal.control(key,s->s.path("n").asInt()).intValue());
  }
}
