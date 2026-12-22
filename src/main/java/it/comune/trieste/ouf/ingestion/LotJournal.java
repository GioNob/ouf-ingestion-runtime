package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;
import java.util.function.Function;

/**
 * Single-volume deployment only. The installation owns custody, backup and capacity.
 * A stable lock inode serializes commits; the network never runs under this lock.
 */
final class LotJournal {
  private final Path directory;
  private final long limit;
  LotJournal(Path directory,long limit){
    require(directory.isAbsolute() && Files.isDirectory(directory) && limit>0);
    this.directory=directory;
    this.limit=limit;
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
    return readFile(directory.resolve(id+".lot"),id);
  }
  ObjectNode evidence(JsonNode lot){
    var current=read(partition(lot));
    if(lot.equals(current.path("lot")))return current;
    var old=readFile(history(lot),partition(lot));
    require(lot.equals(old.required("lot")));
    return old;
  }
  private ObjectNode readFile(Path file,String id){
    try{
      if(Files.notExists(file))return obj();
      require(Files.size(file)<=limit);
      var stored=(ObjectNode)parse(Files.readAllBytes(file));
      String hash=stored.remove("checksum").asText();
      require(h(stored).equals(hash) && id.equals(stored.has("controlId")?str(stored,"controlId"):partition(stored.path("lot"))));
      return stored;
    }catch(IOException e){throw unavailable();}
  }
  <T> T update(String id,Function<ObjectNode,T> action){
    return change(id,false,action);
  }
  <T> T control(JsonNode scope,Function<ObjectNode,T> action){
    return change(h(scope).substring(7),true,action);
  }
  private <T> T change(String id,boolean control,Function<ObjectNode,T> action){
    require(id.matches("[0-9a-f]{64}"));
    var target=directory.resolve(id+(control?".control":".lot"));
    try(var channel=FileChannel.open(directory.resolve(id+".lock"),StandardOpenOption.CREATE,StandardOpenOption.WRITE);
        var lock=channel.tryLock()){
      if(lock==null)throw unavailable();
      var state=readFile(target,id);
      if(control)state.put("controlId",id);
      else require(!state.has("controlId"));
      String before=h(state);
      T result=action.apply(state);
      if(!before.equals(h(state)))write(target,state);
      return result;
    }catch(OverlappingFileLockException|IOException e){throw unavailable();}
  }
  private Path history(JsonNode lot){
    return directory.resolve(partition(lot)+"-"+h(lot.required("lotId")).substring(7)+".history");
  }
  void archive(ObjectNode old,JsonNode next){
    require(Files.notExists(history(next)));
    Path target=history(old.path("lot"));
    try{
      if(Files.notExists(target))write(target,old);
      else require(parse(Files.readAllBytes(target)).equals(old.deepCopy().put("checksum",h(old))));
    }
    catch(IOException e){throw unavailable();}
  }
  private void write(Path target,ObjectNode value)throws IOException{
    byte[] data=canonical(value.deepCopy().put("checksum",h(value)));
    require(data.length<=limit);
    var pending=target.resolveSibling(target.getFileName()+".pending");
    try(var file=FileChannel.open(pending,StandardOpenOption.CREATE,StandardOpenOption.TRUNCATE_EXISTING,StandardOpenOption.WRITE)){
      var buffer=ByteBuffer.wrap(data);
      while(buffer.hasRemaining())file.write(buffer);
      file.force(true);
    }
    Files.move(pending,target,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
    if(!System.getProperty("os.name").startsWith("Windows")){
      try(var dir=FileChannel.open(directory,StandardOpenOption.READ)){dir.force(true);}
    }
  }
  private static IllegalStateException unavailable(){return new IllegalStateException("ING_LOT_STORE_UNAVAILABLE");}
}
