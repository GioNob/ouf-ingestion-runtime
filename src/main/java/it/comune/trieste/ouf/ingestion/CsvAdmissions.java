package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import org.slf4j.*;

/**
 * Which admissions this process tries, and when. Kept in memory only: it saves work and decides nothing.
 * CsvAdmission alone, in the journal, says whether an admission may start.
 *
 * <pre>
 * new -- no publication --> SILENT(inbox) -- another inbox --> examined again
 * new -- pause or claim of another worker --> RESTING(until) -- its time --> examined again
 * new -- ready --> QUEUED -- a free place --> RUNNING --> RESTING | SILENT
 * SILENT, RESTING or QUEUED -- no longer reserved --> forgotten
 * </pre>
 *
 * Every pass sees all the reservations, and asks nothing for those SILENT or RESTING: how many wait does not decide
 * how long a ready one waits. The queue is first come, first served. A source has one place at a time, and the
 * admissions that failed last time share half of the places: slow or stopped sources leave the others to the rest.
 */
final class CsvAdmissions {
  private static final Logger LOG=LoggerFactory.getLogger(CsvAdmissions.class);
  static final int PAGE=1000;
  private enum State { NEW, SILENT, RESTING, QUEUED, RUNNING }

  interface Owner {
    /** The reservations not yet activated, by name. */
    List<JsonNode> page(String after,int size);
    /** It changes with every event received. */
    Object inbox();
    /** Those with a decision of an owner. The others have nothing to admit yet. */
    Set<JsonNode> published(Collection<JsonNode> scopes);
    CsvAdmission.Turn turn(JsonNode scope);
    /** False when the publication has not arrived. */
    boolean admit(JsonNode scope);
  }
  private static final class Entry {
    final String name;
    final JsonNode scope,source;
    State state=State.NEW;
    long until,seen;
    Object inbox;
    boolean failing,lot;
    Entry(String name,JsonNode scope){
      this.name=name;
      this.scope=scope;
      source=LotJson.arr().add(scope.required("tenant")).add(scope.required("sourceId"));
    }
  }
  private final Owner owner;
  private final Clock clock;
  private final int places;
  private final Executor executor;
  private final Map<String,Entry> entries=new HashMap<>();
  private final Queue<Entry> queue=new ArrayDeque<>();
  private final Set<Entry> running=new HashSet<>();
  private final Set<String> failed=new HashSet<>();
  private long pass;
  private Object inbox;
  private boolean moved,closed;

  CsvAdmissions(Owner owner,Clock clock,int places,Executor executor){
    LotJson.require(places>0);
    this.owner=owner;
    this.clock=clock;
    this.places=places;
    this.executor=executor;
  }

  private long now(){return clock.instant().getEpochSecond();}

  /** One caller at a time. It does not wait for the admissions it starts, unless they run on its own thread. */
  void pass(){
    synchronized(this){
      failed.clear();
      pass++;
    }
    try{
      // Before reading the events: one that arrives meanwhile is another inbox.
      var events=owner.inbox();
      synchronized(this){inbox=events;}
      String after="";
      List<JsonNode> page;
      do{
        page=owner.page(after,PAGE);
        if(page.isEmpty())break;
        examine(page);
        after=PeriodicPreflight.name(page.getLast());
      }while(page.size()==PAGE && !Thread.currentThread().isInterrupted());
    }catch(RuntimeException unavailable){
      // What may have expired meanwhile must not be tried: it would be refused, instead of leaving the list.
      forget(entry->entry.state==State.QUEUED);
      throw unavailable;
    }
    forget(entry->entry.seen!=pass);
  }
  private synchronized void forget(java.util.function.Predicate<Entry> which){
    // The lot of an activated reservation asks for its own admission: it is no longer in the list.
    entries.values().removeIf(entry->entry.state!=State.RUNNING && !(entry.lot && entry.state==State.QUEUED) && which.test(entry));
    queue.removeIf(entry->entries.get(entry.name)!=entry);
  }

  private void examine(List<JsonNode> page){
    var due=new ArrayList<Entry>();
    synchronized(this){
      long now=now();
      for(var scope:page){
        var entry=entry(scope);
        entry.seen=pass;
        if(due(entry,now))due.add(entry);
      }
    }
    if(due.isEmpty())return;
    var published=owner.published(due.stream().map(entry->entry.scope).toList());
    for(var entry:due){
      if(published.contains(entry.scope))enqueue(entry);
      else synchronized(this){
        if(taken(entry))continue; // Its lot has asked meanwhile.
        entry.state=State.SILENT;
        entry.inbox=inbox;
      }
    }
  }
  private Entry entry(JsonNode scope){
    return entries.computeIfAbsent(PeriodicPreflight.name(scope),name->new Entry(name,scope));
  }
  private boolean due(Entry entry,long now){
    return switch(entry.state){
      case NEW -> true;
      case SILENT -> !Objects.equals(entry.inbox,inbox);
      case RESTING -> entry.until<=now;
      case QUEUED,RUNNING -> false;
    };
  }
  private static boolean taken(Entry entry){return entry.state==State.QUEUED || entry.state==State.RUNNING;}
  private void enqueue(Entry entry){
    CsvAdmission.Turn turn;
    try{turn=owner.turn(entry.scope);}
    catch(RuntimeException unreadable){
      LOG.warn("ING_CSV_ADMISSION_UNREADABLE");
      return; // Still due at the next pass.
    }
    synchronized(this){
      if(taken(entry))return;
      entry.failing=turn.failing();
      if(turn.at()>now()){
        rest(entry,turn.at());
        return;
      }
      entry.state=State.QUEUED;
      queue.add(entry);
    }
    start();
  }
  private static void rest(Entry entry,long until){
    entry.state=State.RESTING;
    entry.until=until;
  }

  /**
   * The lot is in the journal and its admission is not complete, perhaps for a lost answer. False when the lot
   * must be left alone in this pass: a late worker does not advance the job of its successor.
   */
  boolean resume(JsonNode scope){
    Entry entry;
    synchronized(this){
      entry=entry(scope);
      entry.lot=true;
      if(!due(entry,now()))return !busy(scope);
    }
    enqueue(entry);
    return !busy(scope);
  }
  synchronized boolean busy(JsonNode scope){
    String name=PeriodicPreflight.name(scope);
    var entry=entries.get(name);
    return failed.contains(name) || entry!=null && taken(entry);
  }
  /** What is running ends, nothing else begins. */
  synchronized void close(){closed=true;}
  /** True while a lot may be about to begin, and once after the last admission. */
  synchronized boolean moving(){
    boolean now=!running.isEmpty(),before=moved;
    moved=false;
    return now || before;
  }

  private void start(){
    for(Entry entry;(entry=take())!=null;){
      var first=entry;
      try{executor.execute(()->{for(var next=first;next!=null;next=take())run(next);});}
      catch(RejectedExecutionException closing){
        synchronized(this){
          running.remove(first);
          rest(first,now());
        }
        return;
      }
    }
  }
  private synchronized Entry take(){
    if(closed || running.size()>=places)return null;
    long failing=running.stream().filter(entry->entry.failing).count();
    for(var waiting=queue.iterator();waiting.hasNext();){
      var entry=waiting.next();
      if(entry.failing && failing>=Math.max(1,places/2)
          || running.stream().anyMatch(other->other.source.equals(entry.source)))continue;
      waiting.remove();
      entry.state=State.RUNNING;
      entry.inbox=inbox;
      running.add(entry);
      return entry;
    }
    return null;
  }
  private void run(Entry entry){
    boolean published=true,refused=true;
    try{
      published=owner.admit(entry.scope);
      refused=false;
    }catch(MappingWithdrawals.Unreadable known){ // Reported once, when it was found.
    }catch(RuntimeException failure){LOG.warn("ING_CSV_PUBLICATION_UNAVAILABLE");}
    finally{settle(entry,published,refused);}
  }
  private void settle(Entry entry,boolean published,boolean refused){
    var turn=new CsvAdmission.Turn(0,refused);
    try{turn=owner.turn(entry.scope);}
    catch(RuntimeException unreadable){LOG.warn("ING_CSV_ADMISSION_UNREADABLE");}
    finally{
      // Whatever happens the place is free again.
      synchronized(this){
        running.remove(entry);
        moved=true;
        entry.failing=turn.failing();
        if(refused)failed.add(entry.name);
        if(published || turn.at()>now())rest(entry,Math.max(turn.at(),now()+1));
        else entry.state=State.SILENT; // With the inbox known when it started.
      }
    }
  }
}
