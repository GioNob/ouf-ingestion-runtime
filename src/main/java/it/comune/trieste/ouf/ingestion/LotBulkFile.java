package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.IntPredicate;

/**
 * The rows of the approved file converted a few blocks at a time by several threads, and returned in the order of the file.
 * The same file, plan and position always give the same rows: a restart needs nothing else.
 */
final class LotBulkFile implements AutoCloseable {
  private static final int BLOCK=256;
  /** An element without what the announcement already says. */
  record Element(JsonNode item,byte[] json){}
  /** The trace is present only when it was asked for. Empty elements: the row is excluded or blocked. */
  record Row(int ordinal,ObjectNode trace,byte[] json,List<Element> elements){
    long bytes(){
      long total=json.length+1L;
      for(var element:elements)total+=element.json.length+1L;
      return total;
    }
  }
  /** What the owners approved, and where the file is kept. The hashes come from the copy of the CHECK. */
  record Source(JsonNode lot,MappingPlan plan,JsonNode position,JsonNode asset,Map<String,String> changes,String reference){}

  private final Source source;
  private final ExecutorService pool;
  private final int ahead;
  private final boolean trace;
  private final IntPredicate wanted;
  private final List<String> fields;
  private final Set<String> common;
  private final AdapterSpi.RecordCursor records;
  private final ArrayDeque<Future<List<Row>>> converting=new ArrayDeque<>();
  private Iterator<Row> ready=Collections.emptyIterator();
  private int read;
  private final int count;
  private boolean ended;

  /** @param trace true to measure the rows: each element is also validated, once, against its contract */
  LotBulkFile(Source source,byte[] csv,int from,boolean trace,IntPredicate wanted,ExecutorService pool,int ahead){
    this.source=source;
    this.pool=pool;
    this.ahead=ahead;
    this.trace=trace;
    this.wanted=wanted;
    read=from;
    fields=List.copyOf(source.plan.fields.keySet());
    common=new HashSet<>();
    LotBulkContract.common(source.lot,source.position).fieldNames().forEachRemaining(common::add);
    count=Math.toIntExact(LotFeed.position(source.plan.source.at("/observed/rowCount")));
    require(source.asset.required("rowHashes").size()==count && source.asset.required("rowGroups").size()==count
        && source.asset.required("fileHash").equals(source.plan.source.at("/observed/fileHash"))
        && source.asset.required("unitProfileRef").equals(source.position.required("unitProfileRef")));
    // The whole file is read once before its first row is delivered.
    records=ManagedTabularAdapter.csvV2((ref,size,hash)->{
      require(source.plan.execution.bindingRef().equals(ref) && csv.length==size && digest(csv).equals(hash));
      return csv;
    }).open(source.plan.execution,new AdapterSpi.Checkpoint(Map.of("ordinal",(long)from)));
  }

  /** Null after the last row. */
  Row next(){
    while(!ready.hasNext()){
      while(!ended && converting.size()<ahead)submit();
      if(converting.isEmpty())return null;
      ready=result(converting.removeFirst()).iterator();
    }
    return ready.next();
  }
  private void submit(){
    var block=new ArrayList<AdapterSpi.SourceRecord>(BLOCK);
    while(block.size()<BLOCK && !ended){
      var record=records.next().orElse(null);
      if(record==null){
        require(read==count);
        ended=true;
        break;
      }
      require(record.ordinal()==++read);
      if(wanted.test(read-1))block.add(record);
    }
    if(!block.isEmpty())converting.addLast(pool.submit(()->{
      var rows=new ArrayList<Row>(block.size());
      for(var record:block)rows.add(convert(record));
      return rows;
    }));
  }
  private static <T> T result(Future<T> future){
    try{return future.get();}
    catch(InterruptedException stopped){
      Thread.currentThread().interrupt();
      throw new LotRuntime.Transient(null);
    }catch(ExecutionException failed){
      if(failed.getCause() instanceof RuntimeException error)throw error;
      if(failed.getCause() instanceof Error error)throw error;
      throw new IllegalStateException(failed.getCause());
    }
  }

  private Row convert(AdapterSpi.SourceRecord record){
    int ordinal=Math.toIntExact(record.ordinal()-1);
    byte[] original=MappingInput.selected(fields,record.payload());
    var row=new LotCells(source.plan,source.changes).read(original,false,str(source.position,"acquiredAt")).put("ordinal",ordinal);
    // The line approved by Onboarding, and the group in which it was approved.
    require(!row.has("original") || row.required("rawHash").equals(source.asset.at("/rowHashes").required(ordinal))
        && row.required("group").equals(source.asset.at("/rowGroups").required(ordinal)));
    var elements=new ArrayList<Element>();
    for(var contribution:row.path("contributions")){
      var identity=LotSource.inFile(source.lot,source.position,row,contribution,source.reference);
      var entry=trace?LotHandoff.build(source.plan,source.lot,row,contribution,identity)
          :LotHandoff.reconstruct(source.plan,source.lot,row,contribution,identity);
      var own=obj();
      for(var e:entry.message().required("payload").properties())
        if(!common.contains(e.getKey()) && !"rawObjectRef".equals(e.getKey()))own.set(e.getKey(),e.getValue());
      var element=obj().put("row",ordinal).put("idempotencyKey",entry.idempotencyKey());
      var item=entry.message().required("item");
      element.set("item",item);
      element.set("payload",own);
      elements.add(new Element(item,canonical(element)));
    }
    var json=new byte[0];
    if(!elements.isEmpty())json=canonical(obj().put("ordinal",ordinal).put("group",str(row,"group")).put("part",1)
        .put("recordHash",str(row,"rawHash")).put("record",new String(original,StandardCharsets.UTF_8)));
    return new Row(ordinal,trace?row:null,json,elements);
  }
  @Override public void close(){
    converting.forEach(block->block.cancel(true));
    converting.clear();
    records.close();
  }
}
