package it.comune.trieste.ouf.ingestion;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.*;
import java.util.function.LongSupplier;

/**
 * An approved file is downloaded, digested and validated once, then read page after page from where it stopped.
 *
 * <pre>
 * CLOSED -- page from row p --> OPEN(p') -- page from row p' --> OPEN(p'')
 * OPEN -- last row, failure, another row or file, closed lot, long wait, budget or shutdown --> CLOSED
 * </pre>
 *
 * The bytes stay in memory, where the download already puts them: a temporary file would leave personal data
 * on disk after a crash. The journal alone says where to resume. From CLOSED the file is downloaded again.
 * Nothing here is a permission: the caller asks for it at every page, whether the file is open or not.
 */
final class CsvFiles implements AutoCloseable {
  static final Duration IDLE=Duration.ofMinutes(10);
  private record Open(JsonNode lot,ExecutionBundle bundle,AdapterSpi.RecordCursor rows,long next,long bytes,long since){}
  private final long limit;
  private final LongSupplier nanos;
  private final Map<String,Open> files=new LinkedHashMap<>();
  /** Together the open files never hold more than these bytes. A larger file is downloaded at every page. */
  CsvFiles(long limit,LongSupplier nanos){
    LotJson.require(limit>=0);
    this.limit=limit;
    this.nanos=nanos;
  }
  static CsvFiles none(){return new CsvFiles(0,()->0);}

  /** The reader that stopped exactly there. From now on the caller owns it: it keeps it again or closes it. */
  synchronized Optional<AdapterSpi.RecordCursor> take(JsonNode lot,ExecutionBundle bundle,long next){
    var file=files.remove(LotJournal.partition(lot));
    if(file==null)return Optional.empty();
    if(file.next==next && file.lot.equals(lot) && file.bundle.equals(bundle))return Optional.of(file.rows);
    file.rows.close();
    return Optional.empty();
  }
  /** False when the reader is not kept: closing it stays with the caller. */
  synchronized boolean keep(JsonNode lot,ExecutionBundle bundle,AdapterSpi.RecordCursor rows,long next){
    long bytes=PublishedActivation.number(bundle.configuration(),"expectedSize");
    if(bytes>limit)return false;
    String id=LotJournal.partition(lot);
    close(id);
    long total=bytes;
    for(var file:files.values())total+=file.bytes;
    while(total>limit){
      var eldest=files.entrySet().iterator().next();
      total-=eldest.getValue().bytes;
      close(eldest.getKey());
    }
    files.put(id,new Open(lot,bundle,rows,next,bytes,nanos.getAsLong()));
    return true;
  }
  synchronized void close(String id){
    var file=files.remove(id);
    if(file!=null)file.rows.close();
  }
  /** A lot that waits for hours does not hold its file. */
  synchronized void expire(){
    long now=nanos.getAsLong();
    for(var file:List.copyOf(files.entrySet()))
      if(now-file.getValue().since>=IDLE.toNanos())close(file.getKey());
  }
  synchronized int size(){return files.size();}
  @Override public synchronized void close(){
    for(String id:List.copyOf(files.keySet()))close(id);
  }
}
