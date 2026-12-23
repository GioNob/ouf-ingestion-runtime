package it.comune.trieste.ouf.ingestion;

import java.util.*;
import java.util.function.Supplier;

/** Resident weight is the exact canonical byte count of the manifest and all pages. */
final class CodelistV2Cache {
  private record Key(String tenant,String source,String hash){}
  private final LinkedHashMap<Key,CodelistV2Index> resident=new LinkedHashMap<>(16,.75f,true);
  private final Set<Key> loading=new HashSet<>();
  private long bytes;

  synchronized long bytes(){return bytes;}
  CodelistV2Index get(String tenant,String source,String hash,long limit,Supplier<CodelistV2Index> load){
    var key=new Key(tenant,source,hash);
    synchronized(this){
      var hit=resident.get(key);
      if(hit!=null)return hit;
      if(!loading.add(key))throw new LotRuntime.Transient(null);
    }
    try{
      var index=load.get();
      synchronized(this){
        if(index.bytes()>limit)throw new LotRuntime.Transient(null);
        while(bytes>limit-index.bytes())bytes-=resident.pollFirstEntry().getValue().bytes();
        resident.put(key,index);
        bytes+=index.bytes();
        return index;
      }
    }finally{
      synchronized(this){loading.remove(key);}
    }
  }
}
