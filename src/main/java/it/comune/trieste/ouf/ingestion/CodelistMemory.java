package it.comune.trieste.ouf.ingestion;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.*;
import org.slf4j.*;

/**
 * Everything compiled from the published vocabularies, within one number of bytes of heap.
 * Nobody keeps a heavy value: a caller borrows it for one call, and it is loaded again when it is gone.
 *
 * States of a value:
 * ABSENT    nothing in memory, nothing charged.
 * LOADING   the only builder of the process is making it. The bytes are charged before they are filled.
 * RESIDENT  present, and charged for the whole weight it can reach.
 * LEAVING   no new caller finds it. Still charged, until the calls in progress end.
 *
 * ABSENT   -> LOADING   use, when the builder is free.
 * LOADING  -> RESIDENT  the value is complete.
 * LOADING  -> ABSENT    any failure. The charge is given back.
 * RESIDENT -> LEAVING   another value needs the room: the least recently used first, never before its turn has passed.
 * LEAVING  -> ABSENT    nobody is reading it.
 *
 * Two vocabularies that do not fit together take turns, instead of throwing each other out at every cell. The builder
 * itself waits for the room: nobody else can take it meanwhile, so the wait lasts one turn at most.
 * What does not fit even alone is told at once, because no wait would help.
 */
final class CodelistMemory {
  static final String TOO_LARGE="ING_CODELIST_MEMORY_LIMIT";
  // One turn and one construction stay within the patience of an HTTP caller.
  static final Duration TURN=Duration.ofSeconds(15);
  private static final long BUILDER_SECONDS=10;
  private static final Logger LOG=LoggerFactory.getLogger(CodelistMemory.class);

  /** What must be in memory together needs more than the limit: only a larger limit or smaller vocabularies change it. */
  static final class TooLarge extends RuntimeException {
    TooLarge(){super(TOO_LARGE);}
  }
  static boolean tooLarge(Throwable failure){
    return failure instanceof LotRuntime.Transient && failure.getCause() instanceof TooLarge;
  }

  /** How a loader asks for room, always with the whole weight and before keeping more in memory. */
  interface Charge {
    /** The weight reached. It is refused when it can never fit. */
    void upTo(long bytes);
    /** A forecast, so that the room is made once. It is never refused, and what is not used is given back. */
    default void expect(long bytes){}
  }
  interface Loader<T> {T load(Charge charge);}
  private static final class Slot {
    final Object value;
    final long weight,since=System.nanoTime();
    final boolean light;
    int borrowed;
    // Borrowed by the builder to make another value: the two must fit together.
    boolean needed;
    Slot(Object value,long weight,boolean light){this.value=value;this.weight=weight;this.light=light;}
  }
  private final LongSupplier limit;
  private final long turn;
  // RESIDENT, the least recently used first.
  private final LinkedHashMap<Object,Slot> resident=new LinkedHashMap<>(16,.75f,true);
  private final Set<Slot> leaving=Collections.newSetFromMap(new IdentityHashMap<>());
  private final ReentrantLock builder=new ReentrantLock(true);
  // What each value weighed when it was loaded, also once it has left. The content of a key never changes.
  private final Map<Object,Long> weights=new HashMap<>();
  // own is the part of bytes that the builder is loading or needs.
  private long bytes,own,peak;

  CodelistMemory(LongSupplier limit,Duration turn){this.limit=limit;this.turn=turn.toNanos();}
  synchronized long bytes(){return bytes;}
  synchronized long peak(){return peak;}
  synchronized boolean resident(Object key){return resident.containsKey(key);}
  /** Gives up everything that nobody is reading. */
  synchronized void clear(){
    resident.values().removeIf(slot->{
      if(slot.borrowed==0)bytes-=slot.weight;
      return slot.borrowed==0;
    });
  }

  /**
   * Borrows the value for one call. Never keep the value, or a part of it, after the call.
   * Only a loader may use another value of this memory, a call may not.
   */
  @SuppressWarnings("unchecked")
  <T,R> R use(Object key,Loader<T> loader,Function<T,R> call){
    boolean building=builder.isHeldByCurrentThread();
    var slot=borrow(key);
    if(slot==null){
      lockBuilder();
      try{
        // Someone may have finished it while this thread was waiting.
        slot=borrow(key);
        if(slot==null)slot=load(key,loader);
      }finally{builder.unlock();}
    }
    if(building)needed(slot,true);
    try{return call.apply((T)slot.value);}
    finally{
      if(building)needed(slot,false);
      giveBack(slot);
    }
  }
  private synchronized Slot borrow(Object key){
    var slot=resident.get(key);
    if(slot!=null)slot.borrowed++;
    return slot;
  }
  private synchronized void needed(Slot slot,boolean now){
    slot.needed=now;
    own+=now?slot.weight:-slot.weight;
  }
  private synchronized void giveBack(Slot slot){
    if(--slot.borrowed>0 || !leaving.remove(slot))return;
    bytes-=slot.weight;
    notifyAll();
  }
  private void lockBuilder(){
    try{
      if(!builder.tryLock(BUILDER_SECONDS,TimeUnit.SECONDS))throw new LotRuntime.Transient(null);
    }catch(InterruptedException stopped){throw interrupted();}
  }
  private static LotRuntime.Transient interrupted(){
    Thread.currentThread().interrupt();
    return new LotRuntime.Transient(null);
  }

  private final class Loading implements Charge {
    long reached,charged;
    public void upTo(long total){
      reached=Math.max(reached,total);
      charge(reached);
    }
    public void expect(long total){charge(Math.min(total,most()));}
    private long most(){synchronized(CodelistMemory.this){return limit.getAsLong()-own+charged;}}
    private void charge(long total){
      if(total<=charged)return;
      CodelistMemory.this.charge(total-charged);
      charged=total;
    }
    void giveBack(long excess){
      synchronized(CodelistMemory.this){
        bytes-=excess;
        own-=charged;
      }
    }
  }
  private <T> Slot load(Object key,Loader<T> loader){
    var loading=new Loading();
    try{
      var slot=new Slot(loader.load(loading),loading.reached,false);
      synchronized(this){
        loading.giveBack(loading.charged-slot.weight);
        slot.borrowed=1;
        resident.put(key,slot);
        weights.put(key,slot.weight);
      }
      return slot;
    }catch(RuntimeException | Error failed){
      loading.giveBack(loading.charged);
      throw failed;
    }
  }
  private static LotRuntime.Transient tooLarge(long requested,long most){
    LOG.error("{} requestedBytes={} limitBytes={}",TOO_LARGE,requested,most);
    return new LotRuntime.Transient(Duration.ofSeconds(900),new TooLarge());
  }
  /**
   * The rows of one file read all these values, one cell after the other. If they do not fit together they take turns
   * for the whole file, and it practically never ends: refuse it before it begins.
   */
  synchronized void together(Set<Object> keys){
    long most=limit.getAsLong(),total=0;
    for(var key:keys)total+=weights.getOrDefault(key,0L);
    if(total>most)throw tooLarge(total,most);
  }
  private synchronized void charge(long more){
    long most=limit.getAsLong(),start=System.nanoTime();
    if(own+more>most)throw tooLarge(own+more,most);
    while(true){
      long wait=room(more,most,false);
      if(bytes+more<=most)break;
      // The calls in progress are short. This bound only covers one that never ends.
      if(System.nanoTime()-start>2*turn+TimeUnit.SECONDS.toNanos(1))throw new LotRuntime.Transient(null);
      try{TimeUnit.NANOSECONDS.timedWait(this,Math.max(1_000_000,wait));}
      catch(InterruptedException stopped){throw interrupted();}
    }
    own+=more;
    add(more);
  }
  private void add(long more){
    bytes+=more;
    peak=Math.max(peak,bytes);
  }
  // Nothing leaves unless what leaves is enough. Otherwise returns the time left to the next end of a turn.
  private long room(long more,long most,boolean lightFirst){
    long now=System.nanoTime(),next=turn,free=most-bytes;
    for(var slot:leaving)free+=slot.weight;
    var chosen=new ArrayList<Object>();
    for(boolean light:new boolean[]{lightFirst,!lightFirst})
      for(var one:resident.entrySet()){
        if(free>=more)break;
        var slot=one.getValue();
        if(slot.light!=light || slot.needed)continue;
        long left=light?0:turn-(now-slot.since);
        if(left>0){next=Math.min(next,left);continue;}
        free+=slot.weight;
        chosen.add(one.getKey());
      }
    if(free<more)return next;
    for(var key:chosen){
      var slot=resident.remove(key);
      if(slot.borrowed>0)leaving.add(slot);
      else bytes-=slot.weight;
    }
    return next;
  }

  /** A light value, which its users may keep. It stays here only while there is room. */
  @SuppressWarnings("unchecked")
  synchronized <T> T get(Object key){
    var slot=resident.get(key);
    return slot==null?null:(T)slot.value;
  }
  synchronized void keep(Object key,Object value,long weight){
    long most=limit.getAsLong();
    if(weight>most || resident.containsKey(key))return;
    room(weight,most,true);
    if(bytes+weight>most)return;
    resident.put(key,new Slot(value,weight,true));
    add(weight);
  }
}
