package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/** Measures, not limits: two sources at once, 100,000 rows each, then the same file with ten different rows. */
class CsvVersionVolumeTest {
  private static final int ROWS=100_000,GROUP=1000;
  @TempDir Path directory;

  private record File(ObjectNode asset,List<JsonNode> pages){}
  private static File file(String source,int changed,int rows){
    var hashes=arr();
    var labels=arr();
    var groups=arr();
    var pages=new ArrayList<JsonNode>();
    var asset=obj().put("rows",rows).put("groupCount",rows/GROUP);
    var version=asset.putObject("version").put("comparisonRef",UUID.randomUUID().toString()).put("comparisonHash",h(obj().put("s",source)));
    for(int g=0;g<rows/GROUP;g++){
      var items=arr();
      for(int i=g*GROUP;i<(g+1)*GROUP;i++){
        String hash=h(TextNode(source+i+(i<changed?"*":"")));
        items.addObject().put("ordinal",i).put("rowHash",hash).put("group","all");
        hashes.add(hash);
        labels.add("all");
      }
      var page=obj().put("groupNo",g+1).put("firstRow",g*GROUP).put("lastRow",(g+1)*GROUP-1).put("itemsHash",h(items));
      page.set("comparisonRef",version.required("comparisonRef"));
      page.set("comparisonHash",version.required("comparisonHash"));
      page.set("items",items);
      groups.addObject().put("groupNo",g+1).set("itemsHash",page.required("itemsHash"));
      pages.add(page);
    }
    asset.put("rowHashesHash",h(hashes)).put("rowGroupsHash",h(labels)).put("groupsHash",h(groups));
    return new File(asset,pages);
  }
  private static JsonNode TextNode(String text){return com.fasterxml.jackson.databind.node.TextNode.valueOf(text);}

  @Test void tenThousandRowsResumeFromTheSavedGroup(){
    var sample=file("a",0,10_000);
    var hash=h(sample.asset);
    var numbers=new ArrayList<Integer>();
    java.util.function.Function<JsonNode,JsonNode> fetch=query->{
      int number=query.required("groupNo").intValue();
      numbers.add(number);
      return sample.pages.get(number-1);
    };
    class InterruptedAfterSave extends Error {}
    var watch=new CsvLists.Watch(save->{
      save.run();
      if(numbers.size()==5)throw new InterruptedAfterSave();
    },open->fail());
    assertThrows(InterruptedAfterSave.class,()->CsvLists.collect(new LotJournal(directory,64L<<20),
        hash,sample.asset,fetch,()->{},watch));
    var lists=CsvLists.collect(new LotJournal(directory,64L<<20),hash,sample.asset,fetch,()->{});
    assertEquals(List.of(1,2,3,4,5,6,7,8,9,10),numbers);
    assertEquals(10_000,lists.required("rowHashes").size());
    assertEquals(lists,CsvLists.collect(new LotJournal(directory,64L<<20),hash,sample.asset,q->fail(),()->{}));
  }

  private long size()throws Exception{
    try(var files=Files.list(directory)){return files.mapToLong(f->f.toFile().length()).sum();}
  }
  private static void reset(){
    System.gc();
    for(var pool:ManagementFactory.getMemoryPoolMXBeans())if(pool.getType()==MemoryType.HEAP)pool.resetPeakUsage();
  }
  private static long peak(){
    return ManagementFactory.getMemoryPoolMXBeans().stream().filter(p->p.getType()==MemoryType.HEAP)
        .mapToLong(p->p.getPeakUsage().getUsed()).sum()>>20;
  }

  @EnabledIfEnvironmentVariable(named="OUF_CSV_VOLUME",matches="true")
  @Test void twoSourcesThenTenChanges()throws Exception{
    var journal=new LotJournal(directory,64L<<20);
    for(int changed:List.of(0,10)){
      var files=List.of(file("a",changed,ROWS),file("b",changed,ROWS));
      reset();
      long before=size(),start=System.nanoTime();
      try(var pool=Executors.newFixedThreadPool(2)){
        var tasks=new ArrayList<Future<ObjectNode>>();
        for(var f:files)tasks.add(pool.submit(()->
            CsvLists.collect(journal,h(f.asset),f.asset,q->f.pages.get(q.required("groupNo").intValue()-1),()->{})));
        for(var task:tasks)assertEquals(ROWS,task.get().path("rowHashes").size());
      }
      System.out.printf("OUF_VOLUME changed=%d first ms=%d heapPeakMiB=%d writtenMiB=%d%n",changed,
          (System.nanoTime()-start)/1_000_000,peak(),size()-before>>20);
      reset();
      start=System.nanoTime();
      for(var f:files)CsvLists.collect(new LotJournal(directory,64L<<20),h(f.asset),f.asset,q->fail(),()->{});
      System.out.printf("OUF_VOLUME changed=%d resumed ms=%d heapPeakMiB=%d%n",changed,(System.nanoTime()-start)/1_000_000,peak());
    }
  }
}
