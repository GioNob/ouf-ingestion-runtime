package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Single-volume deployment only. The installation owns custody, backup and capacity.
 * A stable lock inode serializes commits; the network never runs under this lock.
 */
final class LotJournal {
  private final LotLog log;
  private final Path directory;
  private final long limit;
  LotJournal(Path directory,long limit){
    this(directory,limit,n->{});
  }
  LotJournal(Path directory,long limit,java.util.function.IntConsumer written){
    require(directory.isAbsolute() && Files.isDirectory(directory) && limit>0);
    this.directory=directory;
    this.limit=limit;
    log=new LotLog(limit,written);
  }
  static String partition(JsonNode lot){
    var s=lot.required("scope");
    return h(arr().add(str(s,"tenant")).add(str(s,"sourceId")).add(str(s,"typeCode")).add(str(lot,"partitionKey"))).substring(7);
  }
  List<String> partitions()throws IOException{
    try(var files=Files.list(directory)){
      return files.map(p->p.getFileName().toString()).filter(n->n.matches("[0-9a-f]{64}\\.lot"))
          .map(n->n.substring(0,64)).sorted().toList();
    }
  }
  ObjectNode read(String id){
    require(id.matches("[0-9a-f]{64}"));
    return change(id,false,false,state->state).value();
  }
  /** The committed head of a partition: it changes with every commit. Null when there is none to compare. */
  String head(String id){
    require(id.matches("[0-9a-f]{64}"));
    var target=directory.resolve(id+".lot");
    try{return Files.size(target)<=512?Files.readString(target):null;}
    catch(IOException missing){return null;}
  }
  /**
   * The approved file of the current lot. Onboarding serves it only until it has the outcome. The copy has the name of the
   * partition, so its owner is checked under the lock: a worker left behind neither saves nor removes that of its successor.
   */
  void keep(JsonNode lot,byte[] file){
    String id=partition(lot);
    always(id,s->{
      if(!lot.equals(s.path("lot")) || over(s))throw new LotRuntime.Transient(null);
      try{publish(directory.resolve(id+".source"),file);}
      catch(IOException e){throw unavailable();}
      return null;
    });
  }
  private static boolean over(JsonNode state){return state.path("finished").asBoolean() || state.has("revoked");}
  /** Null when there is no copy with exactly this content: another lot, or a damaged file. */
  byte[] kept(String id,String hash){
    require(id.matches("[0-9a-f]{64}"));
    try{
      byte[] file=Files.readAllBytes(directory.resolve(id+".source"));
      return digest(file).equals(hash)?file:null;
    }catch(NoSuchFileException missing){return null;}
    catch(IOException e){throw unavailable();}
  }
  void drop(JsonNode lot){
    String id=partition(lot);
    always(id,s->{
      if(lot.equals(s.path("lot")) && over(s))erase(id);
      return null;
    });
  }
  private void erase(String id){
    var file=directory.resolve(id+".source");
    try{
      Files.deleteIfExists(file);
      Files.deleteIfExists(pending(file));
    }catch(IOException e){throw unavailable();}
  }
  /** Whether the volume has these bytes free, besides one more copy of the largest partition. */
  boolean room(long bytes){
    try{return Files.getFileStore(directory).getUsableSpace()-limit>=bytes;}
    catch(IOException e){throw unavailable();}
  }
  /** A closed lot stays on disk only. */
  void forget(String id){
    require(id.matches("[0-9a-f]{64}"));
    log.forget(directory.resolve(id+".lot"));
  }
  ObjectNode evidence(JsonNode lot){
    var current=read(partition(lot));
    if(lot.equals(current.path("lot")))return current;
    var old=readFile(history(lot),partition(lot));
    require(lot.equals(old.required("lot")));
    return old;
  }
  String csvPartition(String tenant,String source)throws IOException{
    var key=arr().add("csv-version-source").add(tenant).add(source);
    var id=h(key).substring(7);
    Path file=directory.resolve(id+".control");
    if(Files.notExists(file))return null;
    LotLog.stamp(file);
    String partition=str(readFile(file,id),"partition");
    require(partition.matches("[0-9a-f]{64}"));
    return partition;
  }
  ObjectNode snapshot(Path file,long until)throws IOException{
    String name=file.getFileName().toString(),id=name.substring(0,64);
    ObjectNode state=name.endsWith(".lot")?log.snapshot(file,id,()->readFile(file,id),until):readFile(file,id);
    if(name.endsWith(".history"))require(file.equals(history(state.required("lot"))));
    return state;
  }
  private ObjectNode readFile(Path file,String id){
    try{
      if(Files.notExists(file))return obj();
      long size=Files.size(file);
      require(size<=limit || size<=limit+LotLog.SPARE && file.getFileName().toString().equals(id+".lot"));
      var stored=(ObjectNode)parse(Files.readAllBytes(file));
      require(size<=limit || LotLog.withdrawn(stored));
      String hash=stored.remove("checksum").asText();
      require(h(stored).equals(hash) && id.equals(stored.has("controlId")?str(stored,"controlId"):partition(stored.path("lot"))));
      if(stored.has("journalVersion"))require(stored.get("journalVersion").isIntegralNumber());
      int version=stored.path("journalVersion").asInt(1);
      require(version==1 || version==2 && CodelistIndexCache.present(stored.at("/bundle/include")));
      return stored;
    }catch(IOException e){throw unavailable();}
  }
  <T> T update(String id,Function<ObjectNode,T> action){
    return transition(id,action).value();
  }
  long limit(){return limit;}
  // Both digests are observed under the same partition lock, including on replay.
  record Change<T>(String before,String after,T value){}
  <T> Change<T> transition(String id,Function<ObjectNode,T> action){
    return change(id,false,false,action);
  }
  /** Also in a full journal: only for a claim, a wait or a withdrawal, which add nothing at every repetition. */
  <T> Change<T> always(String id,Function<ObjectNode,T> action){
    return change(id,false,true,action);
  }
  <T> T control(JsonNode scope,Function<ObjectNode,T> action){
    return change(h(scope).substring(7),true,false,action).value();
  }
  /** Without reading it: the control file is still the one that was read at that stamp. Null when it is missing. */
  LotLog.Stamp stamp(JsonNode scope){
    try{return LotLog.stamp(directory.resolve(h(scope).substring(7)+".control"));}
    catch(NoSuchFileException missing){return null;}
    catch(IOException e){throw unavailable();}
  }
  // The deduplication index and the veto are one atomic replacement. A crash before the rename leaves
  // a write that nobody was told about. Complete, it is the next state: finish it, the sender repeats
  // and finds its command. Torn, it never took effect: drop it, the sender repeats and it is applied once.
  private static JsonNode inbox(){return arr().add("INGESTION_RUNTIME").add("row-model");}
  /** It changes with every event received. Null before the first one. */
  LotLog.Stamp inboxStamp(){return stamp(inbox());}
  <T> T inbox(Function<ObjectNode,T> action){
    String id=h(inbox()).substring(7);
    return change(id,true,false,s->{
      recover(id,s);
      if(!s.has("indexed")){
        indexWithdrawals(s);
        s.put("indexed",true);
      }
      return action.apply(s);
    }).value();
  }
  private void recover(String id,ObjectNode committed){
    var target=directory.resolve(id+".control");
    var pending=pending(target);
    if(Files.notExists(pending))return;
    var next=interrupted(id);
    try{
      if(next==null)Files.delete(pending);
      else{
        replace(pending,target);
        committed.removeAll();
        committed.setAll(next);
      }
    }catch(IOException e){throw unavailable();}
  }
  /** The complete content of an interrupted write, or null when it is missing or torn. */
  private ObjectNode interrupted(String id){
    try{
      var next=readFile(pending(directory.resolve(id+".control")),id);
      return next.isEmpty()?null:next;
    }catch(IllegalArgumentException | ClassCastException | NullPointerException torn){return null;}
  }
  // One-time import from the previous source-scoped journal, with the old writers drained.
  // Never answer ABSENT for a legacy ID merely because this recipient index is new.
  private void indexWithdrawals(ObjectNode root){
    var events=root.withObject("/ONBOARDING");
    try(var files=Files.list(directory)){
      var ids=files.map(file->file.getFileName().toString()).filter(name->name.matches("[0-9a-f]{64}[.]control([.]pending)?"))
          .map(name->name.substring(0,64)).distinct().toList();
      for(String id:ids){
        var next=interrupted(id);
        ObjectNode old;
        try{old=next==null?readFile(directory.resolve(id+".control"),id):next;}
        catch(IllegalArgumentException | ClassCastException | NullPointerException damaged){
          // Its name is the source it may belong to: only that one stays closed.
          root.withObject("/legacyBlocked").put(id,true);
          continue;
        }
        if(!old.has("withdrawn") && !old.has("gap") && !old.has("conflict"))continue;
        if(old.has("conflict") || old.has("gap"))root.withObject("/legacyBlocked").put(id,true);
        for(var event:old.path("events")){
          String key=str(event,"eventId");
          require(id.equals(h(arr().add("V61").add(str(event,"tenant")).add(str(event,"sourceId"))).substring(7)));
          if(events.has(key) && !events.required(key).equals(event)){
            for(var e:List.of(event,events.required(key)))
              root.withObject("/conflicts").put(h(arr().add(str(e,"tenant")).add(str(e,"sourceId"))),h(e));
          }else events.set(key,event);
        }
      }
    }catch(IOException failure){throw unavailable();}
  }
  /** Threads of this process take turns. The wait is bounded, so that two in opposite order both go on. */
  private static final class Turn extends ReentrantLock {int users;}
  private static final long TURN_SECONDS=10;
  private final ConcurrentHashMap<String,Turn> turns=new ConcurrentHashMap<>();
  private <T> Change<T> change(String id,boolean control,boolean spare,Function<ObjectNode,T> action){
    require(id.matches("[0-9a-f]{64}"));
    var turn=turns.compute(id,(k,known)->{
      if(known==null)known=new Turn();
      known.users++;
      return known;
    });
    boolean mine=false;
    try{
      mine=turn.tryLock(TURN_SECONDS,TimeUnit.SECONDS);
      if(!mine)throw new LotRuntime.Transient(null);
      return changeAlone(id,control,spare,action);
    }catch(InterruptedException stopped){
      Thread.currentThread().interrupt();
      throw new LotRuntime.Transient(null);
    }finally{
      if(mine)turn.unlock();
      turns.compute(id,(k,known)->--known.users==0?null:known);
    }
  }
  private <T> Change<T> changeAlone(String id,boolean control,boolean spare,Function<ObjectNode,T> action){
    var target=directory.resolve(id+(control?".control":".lot"));
    try(var channel=FileChannel.open(directory.resolve(id+".lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
        var lock=channel.tryLock()){
      if(lock==null)throw new LotRuntime.Transient(null);
      if(!control)return log.change(target,id,spare,()->readFile(target,id),action);
      var state=readFile(target,id);
      state.put("controlId",id);
      String before=h(state);
      T result=action.apply(state);
      if(!before.equals(h(state)))write(target,state);
      return new Change<>(null,null,result);
    }catch(OverlappingFileLockException busy){throw new LotRuntime.Transient(null);}
    catch(IOException e){throw unavailable();}
  }
  private Path history(JsonNode lot){
    return directory.resolve(partition(lot)+"-"+h(lot.required("lotId")).substring(7)+".history");
  }
  void requireUnused(JsonNode next){
    require(Files.notExists(history(next)));
  }
  ObjectNode promoted(JsonNode head){
    var prior=readFile(history(head),partition(head));
    if(prior.isEmpty())throw new LotRuntime.Transient(null);
    require(head.required("lotId").equals(prior.at("/lot/lotId")));
    return prior;
  }

  // A different type or partition must not create another origin for this source. Before the first commit the place is
  // only held: an activation that never happened does not keep out a corrected practice.
  void csvSource(JsonNode lot,boolean empty,boolean hold){
    control(csvSourceKey(lot),s->{
      var id=partition(lot);
      var held=s.path("partition").asText(id);
      if(!id.equals(held) && (s.has("origin") || read(held).has("lot")))throw new CsvVersion.BaseChanged();
      // After losing a journal never start a second origin, even if a restored UDP also says zero.
      if(empty && s.has("origin") && !s.required("origin").equals(lot.required("lotId")))
        throw new LotRuntime.Transient(null);
      if(hold)s.put("partition",id);
      return null;
    });
  }
  /** After the commit of the lot, and again at every replay. */
  void csvOrigin(JsonNode lot){
    control(csvSourceKey(lot),s->{
      if(!s.has("origin"))s.put("partition",partition(lot)).set("origin",lot.required("lotId"));
      return null;
    });
  }
  private static JsonNode csvSourceKey(JsonNode lot){
    var scope=lot.required("scope");
    return arr().add("csv-version-source").add(scope.required("tenant")).add(scope.required("sourceId"));
  }

  void archive(ObjectNode old,JsonNode next){
    var prior=old.required("lot");
    require(old.path("finished").booleanValue() && (!old.has("revoked") || CsvSuccession.released(old))
        && partition(prior).equals(partition(next)) && !str(prior,"lotId").equals(str(next,"lotId"))
        && LotFeed.position(next.required("sequenceNo"))==LotFeed.position(prior.required("sequenceNo"))
            +(old.has("csvStopped") && CsvSuccession.stopped(old)?0:1));
    requireUnused(next);
    Path target=history(old.path("lot"));
    try{
      if(Files.notExists(target))write(target,old);
      else require(parse(Files.readAllBytes(target)).equals(old.deepCopy().put("checksum",h(old))));
    }
    catch(IOException e){throw unavailable();}
    // The copy of a finished lot. That of the next one has the same name.
    if(old.has("csvGrantHash"))erase(partition(prior));
  }
  private void write(Path target,ObjectNode value)throws IOException{
    byte[] data=canonical(value.deepCopy().put("checksum",h(value)));
    if(data.length>limit && (value.has("lists") || value.has("csvVersion")))throw new LotLog.Full();
    require(data.length<=limit);
    publish(target,data);
  }
  static void publish(Path target,byte[] data)throws IOException{
    publish(target,data,n->{});
  }
  static void publish(Path target,byte[] data,java.util.function.IntConsumer written)throws IOException{
    var pending=pending(target);
    try(var file=FileChannel.open(pending,StandardOpenOption.CREATE,StandardOpenOption.TRUNCATE_EXISTING,StandardOpenOption.WRITE,LinkOption.NOFOLLOW_LINKS)){
      var buffer=ByteBuffer.wrap(data);
      while(buffer.hasRemaining())written.accept(file.write(buffer));
      file.force(true);
    }
    replace(pending,target);
  }
  private static Path pending(Path target){return target.resolveSibling(target.getFileName()+".pending");}
  private static void replace(Path pending,Path target)throws IOException{
    Files.move(pending,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
    if(!System.getProperty("os.name").startsWith("Windows")){
      try(var dir=FileChannel.open(target.getParent(),StandardOpenOption.READ)){dir.force(true);}
    }
  }
  private static IllegalStateException unavailable(){return new IllegalStateException("ING_LOT_STORE_UNAVAILABLE");}
}
