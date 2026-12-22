package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LotAppendTest {
  @TempDir Path dir;
  final ObjectNode lot=obj().put("partitionKey","p").set("scope",
      obj().put("tenant","t").put("sourceId","s").put("typeCode","c"));
  final String id=LotJournal.partition(lot);
  static final long LIMIT=32L<<20;
  Path head(){return dir.resolve(id+".lot");}
  Path log(){return dir.resolve(id+".lot.log");}
  LotJournal open(){return new LotJournal(dir,LIMIT);}
  void start(LotJournal journal){
    journal.update(id,s->{s.set("lot",lot);s.putArray("rows");return null;});
  }
  void step(LotJournal journal,int index){
    journal.update(id,s->{
      var rows=s.withArray("rows");
      assertEquals(index,rows.size());
      rows.addObject().put("item",index);
      return null;
    });
  }

  @Test void boundedWritesAndBytes()throws Exception{
    var writes=new IntSummaryStatistics();
    var journal=new LotJournal(dir,LIMIT,writes::accept);
    start(journal);
    long prefix=Files.size(log());
    long heads=0;
    long initial=writes.getSum(),calls=writes.getCount();
    for(int i=0;i<10000;i++){
      long before=writes.getSum();
      step(journal,i);
      heads+=Files.size(head());
      assertTrue(writes.getSum()-before<512);
      int n=i+1;
      if(n==10 || n==1000 || n==10000){
        assertEquals(2L*n,writes.getCount()-calls);
        assertEquals(Files.size(log())-prefix+heads,writes.getSum()-initial);
        var rows=open().read(id).required("rows");
        assertEquals(n,rows.size());
        for(int j=0;j<n;j++)assertEquals(j,rows.required(j).required("item").intValue());
      }
    }
  }

  @Test void missingHeadPreservesCompleteAndTornLogs()throws Exception{
    var j=open();
    start(j);
    step(j,0);
    var full=Files.readAllBytes(log());
    Files.delete(head());
    for(var data:List.of(full,Arrays.copyOf(full,full.length-1))){
      if(data!=full)Files.write(log(),data);
      for(var journal:List.of(j,open())){
        var error=assertThrows(IllegalStateException.class,()->start(journal));
        assertEquals("ING_LOT_HEAD_MISSING_WITH_NONEMPTY_LOG",error.getMessage());
        assertThrows(IllegalStateException.class,()->journal.read(id));
        assertArrayEquals(data,Files.readAllBytes(log()));
        assertTrue(Files.notExists(head()));
      }
    }
  }

  @Test void matchingHeadResumesAfterMissingHead()throws Exception{
    var j=open();
    start(j);
    step(j,0);
    var saved=Files.readAllBytes(head());
    var prefix=Files.readAllBytes(log());
    Files.delete(head());
    assertThrows(IllegalStateException.class,()->j.read(id));
    Files.write(head(),saved);
    step(j,1);
    assertArrayEquals(prefix,Arrays.copyOf(Files.readAllBytes(log()),prefix.length));
    assertEquals(2,open().read(id).required("rows").size());
  }

  @Test void tornFrameAndUnpublishedCompleteFrame()throws Exception{
    var j=open();
    start(j);
    step(j,0);
    var committed=Files.readAllBytes(head());
    long end=Files.size(log());
    step(j,1);
    var full=Files.readAllBytes(log());
    for(int length:new int[]{(int)end+2,full.length-1,full.length}){
      Files.write(head(),committed);
      Files.write(log(),Arrays.copyOf(full,length));
      Files.write(dir.resolve(id+".lot.pending"),new byte[]{123});
      step(open(),1);
      assertArrayEquals(full,Files.readAllBytes(log()));
      assertEquals(2,open().read(id).required("rows").size());
    }
  }

  @Test void rejectsEditedReorderedAndTruncatedCommittedData()throws Exception{
    var j=open();
    start(j);
    long first=Files.size(log());
    step(j,0);
    long second=Files.size(log());
    step(j,1);
    byte[] data=Files.readAllBytes(log());
    assertEquals(second-first,data.length-second);
    var edited=data.clone();
    edited[(int)first+4]^=1;
    var reordered=data.clone();
    System.arraycopy(data,(int)second,reordered,(int)first,data.length-(int)second);
    System.arraycopy(data,(int)first,reordered,(int)second,data.length-(int)second);
    for(var bad:List.of(edited,reordered,Arrays.copyOf(data,data.length-1))){
      Files.write(log(),bad);
      assertThrows(IllegalArgumentException.class,()->open().read(id));
    }
  }

  @Test void migrationRestartsFromVerifiedLegacyHead()throws Exception{
    var old=obj();
    old.set("lot",lot);
    old.putArray("rows").addObject().put("item",0);
    var legacy=canonical(old.deepCopy().put("checksum",h(old)));
    Files.write(head(),legacy);
    assertEquals(old,open().read(id));
    var once=Files.readAllBytes(log());
    Files.write(head(),legacy);
    assertEquals(old,open().read(id));
    assertEquals(old,open().read(id));
    assertArrayEquals(once,Files.readAllBytes(log()));
    step(open(),1);
    assertEquals(2,open().read(id).required("rows").size());
  }

  @Test void competingWriterCannotEnterAndStaleCacheCatchesUp(){
    var first=open();
    var second=open();
    start(first);
    first.update(id,s->{
      java.util.concurrent.CompletableFuture.runAsync(()->
          assertThrows(LotRuntime.Transient.class,()->second.update(id,t->fail("entered")))).join();
      return null;
    });
    step(second,0);
    step(first,1);
    assertThrows(IllegalStateException.class,()->first.update(id,s->{
      s.withArray("rows").remove(0);
      throw new IllegalStateException();
    }));
    second.update(id,s->{
      ((ObjectNode)s.at("/rows/1")).put("done",true);
      return null;
    });
    assertTrue(open().read(id).at("/rows/1/done").booleanValue());
  }
}
