package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.function.Supplier;

/** Charge each index once. Evict its resolvers with it so they cannot retain unaccounted pages. */
final class CodelistV2Cache {
  private record Key(String tenant,String source,String hash){}
  record Verified(CodelistV2 resolver,JsonNode receipt,long bytes){}
  private static final class Entry {
    final CodelistV2Index index;
    final LinkedHashMap<String,Verified> rules=new LinkedHashMap<>(4,.75f,true);
    long bytes;
    Entry(CodelistV2Index index){this.index=index;bytes=index.bytes();}
  }
  private final LinkedHashMap<Key,Entry> resident=new LinkedHashMap<>(16,.75f,true);
  private final Set<Key> loading=new HashSet<>();
  private record Compilation(Key index,String binding){}
  private final Set<Compilation> compiling=new HashSet<>();
  private long bytes;

  synchronized long bytes(){return bytes;}
  Verified verified(String tenant,String source,String hash,String binding,long limit,Supplier<Verified> load){
    var key=new Key(tenant,source,hash);
    var compilation=new Compilation(key,binding);
    synchronized(this){
      var entry=resident.get(key);
      var hit=entry==null?null:entry.rules.get(binding);
      if(hit!=null)return hit;
      if(!compiling.add(compilation))throw new LotRuntime.Transient(null);
    }
    try{
      var result=load.get();
      synchronized(this){
        var entry=resident.get(key);
        // A concurrent load may have evicted or replaced the index during verification.
        if(entry==null || !result.resolver.uses(entry.index) || result.bytes>limit-entry.index.bytes())return result;
        while(bytes>limit-result.bytes){
          if(resident.size()>1)bytes-=resident.pollFirstEntry().getValue().bytes;
          else {
            long removed=entry.rules.pollFirstEntry().getValue().bytes;
            entry.bytes-=removed;
            bytes-=removed;
          }
        }
        entry.rules.put(binding,result);
        entry.bytes+=result.bytes;
        bytes+=result.bytes;
      }
      return result;
    }finally{
      synchronized(this){compiling.remove(compilation);}
    }
  }

  CodelistV2Index get(String tenant,String source,String hash,long limit,Supplier<CodelistV2Index> load){
    var key=new Key(tenant,source,hash);
    synchronized(this){
      var hit=resident.get(key);
      if(hit!=null)return hit.index;
      if(!loading.add(key))throw new LotRuntime.Transient(null);
    }
    try{
      var index=load.get();
      synchronized(this){
        if(index.bytes()>limit)throw new LotRuntime.Transient(null);
        while(bytes>limit-index.bytes())bytes-=resident.pollFirstEntry().getValue().bytes;
        resident.put(key,new Entry(index));
        bytes+=index.bytes();
        return index;
      }
    }finally{
      synchronized(this){loading.remove(key);}
    }
  }
}
