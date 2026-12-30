package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static java.nio.file.StandardOpenOption.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.nio.file.attribute.*;
import java.util.*;
import java.util.function.*;

/**
 * Caller holds the partition lock. The atomic .lot head commits exactly a prefix of
 * .lot.log. Force the frame before publishing the head. Anything beyond the head
 * is uncommitted, even a complete frame. Back up both files under the same lock.
 */
final class LotLog {
  private final long limit;
  // Bounded by content, not by number: together the cached lots weigh at most as much as the largest one.
  private final Map<Path,Cursor> cache=new LinkedHashMap<>();

  private final IntConsumer written;
  /** The room left for what a full lot must still write: a wait with its reason, a withdrawal. Never for results. */
  static final long SPARE=65536;
  /** The lot does not fit in the limit of this installation. A larger limit is enough, and nobody can correct it in the file. */
  static final class Full extends RuntimeException {
    Full(){super("ING_LOT_JOURNAL_FULL");}
  }
  LotLog(long limit,IntConsumer written){this.limit=limit;this.written=written;}
  /** Another stamp is another file, or another writing of it. */
  record Stamp(Object key,FileTime modified,long size){}
  static Stamp stamp(Path path)throws IOException{
    var a=Files.readAttributes(path,BasicFileAttributes.class,LinkOption.NOFOLLOW_LINKS);
    require(a.isRegularFile());
    return new Stamp(a.fileKey(),a.lastModifiedTime(),a.size());
  }
  private static final class Cursor {
    final ObjectNode state=obj();
    long number,end,bytes=2;
    String hash;
    Stamp stamp;
    Cursor(String id){hash=id;}
    ObjectNode head(){
      var head=obj().put("lotLog",1).put("sequence",number).put("end",end).put("hash",hash);
      return head.put("checksum",h(head));
    }
  }

  private enum State { EMPTY, HEAD_PRESENT, MISSING_HEAD }

  private static State inspect(Path target,Path log)throws IOException{
    if(!Files.notExists(target,LinkOption.NOFOLLOW_LINKS))return State.HEAD_PRESENT;
    if(Files.notExists(log,LinkOption.NOFOLLOW_LINKS) || stamp(log).size()==0)return State.EMPTY;
    // Even a complete last frame may have been forced before the head was published.
    return State.MISSING_HEAD;
  }

  <T> LotJournal.Change<T> change(Path target,String id,boolean spare,Supplier<ObjectNode> legacy,Function<ObjectNode,T> action)throws IOException{
    Path log=target.resolveSibling(target.getFileName()+".log");
    Cursor c=release(target);
    State state=inspect(target,log);
    if(state==State.MISSING_HEAD)
      throw new IllegalStateException("ING_LOT_HEAD_MISSING_WITH_NONEMPTY_LOG");
    boolean first=state==State.EMPTY;
    if(first){
      c=new Cursor(id);
    }else{
      require(Files.size(target)<=Math.max(limit+SPARE,512));
      var raw=Files.readAllBytes(target);
      var head=parse(raw);
      if(!head.has("lotLog")){
        c=rebuild(target,log,id,legacy.get());
      }else{
        require(raw.length<=512 && Arrays.equals(raw,canonical(head)));
        boolean origin=Arrays.equals(raw,canonical(new Cursor(id).head()));
        var current=origin?null:stamp(log);
        // Nothing was ever committed. Whatever follows is a first writing that did not finish, and is written again.
        if(origin)c=new Cursor(id);
        else if(c==null || !Arrays.equals(raw,canonical(c.head())) || !current.equals(c.stamp)){
          c=replay(log,id,head.required("end").asLong());
          require(Arrays.equals(raw,canonical(c.head())));
          c.stamp=current;
        }
      }
    }
    String before=c.hash;
    var delta=new LotDelta(c.state);
    T result=detach(action.apply(delta.root()));
    var changes=delta.changes();
    if(!changes.isEmpty() && withdrawn(delta.root()) && !withdrawn(c.state)){
      // Publish a self-contained, checksummed state before truncating the old frames. If interrupted
      // after this rename, the ordinary single-file import above finishes the rewrite under the lock.
      var clean=delta.root().deepCopy();
      var snapshot=canonical(clean.deepCopy().put("checksum",h(clean)));
      if(snapshot.length>limit+SPARE)throw new Full();
      LotJournal.publish(target,snapshot);
      c=rebuild(target,log,id,clean);
    }else if(!changes.isEmpty()){
      // The head of an empty log goes first: a stop during the first writing is then never taken for a lost head.
      if(first)LotJournal.publish(target,canonical(c.head()),written);
      append(target,log,id,c,changes,spare?limit+SPARE:limit);
    }
    if(c.number>0)keep(target,c);
    return new LotJournal.Change<>(before,c.hash,result);
  }

  // A reader must never import a legacy file, create a lock or repair an interrupted write.
  ObjectNode snapshot(Path target,String id,Supplier<ObjectNode> legacy,long until)throws IOException{
    if(stamp(target).size()>512)return legacy.get();
    byte[] raw=Files.readAllBytes(target);
    var head=parse(raw);
    if(!head.has("lotLog"))return legacy.get();
    if(Arrays.equals(raw,canonical(new Cursor(id).head())))return obj();
    Path log=target.resolveSibling(target.getFileName()+".log");
    var cursor=release(target);
    var current=stamp(log);
    if(cursor==null || !current.equals(cursor.stamp))cursor=new Cursor(id);
    cursor.stamp=current;
    var c=replay(log,id,head.required("end").asLong(),cursor,target,until);
    require(Arrays.equals(raw,canonical(c.head())));
    return c.state;
  }

  static boolean withdrawn(ObjectNode state){
    return state.path("revoked").asBoolean() && ("WITHDRAWN".equals(state.at("/copy/state").textValue())
        || "WITHDRAWN".equals(state.at("/reading/state").textValue()));
  }
  private Cursor rebuild(Path target,Path log,String id,ObjectNode original)throws IOException{
    require(!original.has("controlId"));
    var c=new Cursor(id);
    var delta=new LotDelta(c.state);
    delta.root().setAll(original);
    append(target,log,id,c,delta.changes(),withdrawn(original)?limit+SPARE:limit);
    return c;
  }

  private Cursor release(Path target){
    synchronized(cache){return cache.remove(target);}
  }
  void forget(Path target){release(target);}
  private void keep(Path target,Cursor c){
    synchronized(cache){
      cache.put(target,c);
      long total=0;
      for(var one:cache.values())total+=one.bytes;
      for(var eldest=cache.values().iterator();total>limit && cache.size()>1;eldest.remove())total-=eldest.next().bytes;
    }
  }

  @SuppressWarnings("unchecked")
  private static <T> T detach(T result){
    if(result instanceof com.fasterxml.jackson.databind.JsonNode node)return (T)node.deepCopy();
    return result;
  }

  private void apply(Cursor c,String id,byte[] data){
    var record=parse(data);
    require(Arrays.equals(data,canonical(record)) && record.size()==3
        && record.path("sequence").isIntegralNumber() && record.path("sequence").longValue()==c.number+1
        && c.hash.equals(str(record,"previous")) && record.path("changes").isArray()
        && !record.path("changes").isEmpty());
    c.bytes+=LotDelta.apply(c.state,record.required("changes"));
    require(!c.state.has("controlId") && !c.state.has("checksum")
        && id.equals(LotJournal.partition(c.state.required("lot"))));
    var version=c.state.path("journalVersion");
    require(version.isMissingNode() || version.isIntegralNumber() &&
        (version.longValue()==1 || version.longValue()==2 && CodelistIndexCache.present(c.state.at("/bundle/include"))));
    c.hash=digest(data);
    c.number++;
    c.end=Math.addExact(c.end,4L+data.length);
  }

  private Cursor replay(Path log,String id,long end)throws IOException{
    return replay(log,id,end,new Cursor(id),null,0);
  }
  private Cursor replay(Path log,String id,long end,Cursor c,Path reading,long until)throws IOException{
    try(var file=FileChannel.open(log,READ,LinkOption.NOFOLLOW_LINKS)){
      file.position(c.end);
      require(end>0 && end<=file.size());
      while(c.end<end){
        if(reading!=null && System.nanoTime()>=until){
          keep(reading,c);
          throw new LotRuntime.Transient(null);
        }
        require(end-c.end>=4);
        int size=read(file,4).getInt();
        require(size>0 && size<=end-c.end-4 && size<=maxFrame());
        apply(c,id,read(file,size).array());
        require(c.bytes+CHECKSUM<=limit+SPARE);
      }
    }
    return c;
  }
  private static ByteBuffer read(FileChannel file,int length)throws IOException{
    var buffer=ByteBuffer.allocate(length);
    while(buffer.hasRemaining())if(file.read(buffer)<0)throw new EOFException();
    return buffer.flip();
  }
  // What the checksum adds when the lot is archived.
  private static final int CHECKSUM=85;
  private long maxFrame(){return Math.min(limit,Integer.MAX_VALUE)*16+1024;}

  private void append(Path target,Path log,String id,Cursor c,com.fasterxml.jackson.databind.JsonNode changes,
      long most)throws IOException{
    var record=obj().put("sequence",c.number+1).put("previous",c.hash);
    record.set("changes",changes);
    byte[] data=canonical(record);
    require(data.length<=maxFrame());
    long offset=c.end;
    // Parse a detached copy. A callback may retain references to its input or result.
    apply(c,id,data);
    if(c.bytes+CHECKSUM>most)throw new Full();
    try(var file=FileChannel.open(log,CREATE,WRITE,LinkOption.NOFOLLOW_LINKS)){
      require(file.size()>=offset);
      if(file.size()>offset)file.truncate(offset);
      file.position(offset);
      var frame=ByteBuffer.allocate(4+data.length).putInt(data.length).put(data).flip();
      while(frame.hasRemaining())written.accept(file.write(frame));
      file.force(true);
    }
    c.stamp=stamp(log);
    LotJournal.publish(target,canonical(c.head()),written);
  }
}
