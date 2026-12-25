package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A file delivered one element at a time that does not fit in a limit of the installation: nothing is written, and it says why. */
class LotLimitsTest {
  @TempDir Path dir;

  static LotBulkSettings outcome(int bytes){
    return new LotBulkSettings(false,100_000,10_485_760,1000,2_097_152,4,0,2,bytes,16_777_216,40);
  }
  static CsvDispatchTest file(Path dir,int rows,LotBulkSettings settings,int unique)throws Exception{
    var csv=LotBulkRuntimeTest.file(dir,rows,settings,LotBulkRuntimeTest.Shape.unique(unique));
    csv.lifecycle=csv.new Lifecycle();
    csv.lifecycle.block=LotBlock.STANDARD.effects();
    return csv;
  }
  /** Each poll is a new process with the limits of now. */
  static void poll(CsvDispatchTest csv,long second,int times){
    var clock=Clock.fixed(csv.now.plusSeconds(second),ZoneOffset.UTC);
    var worker=new MappingWorker(csv.replica(),csv.execution,null,false,clock,16,5000);
    for(int i=0;i<times && !(csv.owners.grant!=null && state(csv).has("finished"));i++)worker.pollWithTimer(()->0L);
  }
  static ObjectNode state(CsvDispatchTest csv){
    return csv.replica().journal.read(LotJournal.partition(csv.owners.grant.required("lot")));
  }
  /** What Onboarding receives, and a person reads. */
  static void waiting(CsvDispatchTest csv){
    var notice=parse(LotNotice.header(csv.installation.journal,csv.scope).orElseThrow().getBytes());
    assertEquals("WAITING",str(notice,"state"),notice::toString);
    assertEquals("CONFIGURATION",str(notice,"reason"));
    assertEquals(csv.owners.grant.at("/lot/lotId"),notice.get("lotId"));
    var state=state(csv);
    assertFalse(state.has("hold") || state.has("finished") || state.has("revoked"));
    for(var job:state.required("jobs"))assertFalse(job.has("token") || job.has("stop"),job::toString);
  }

  @Test void aLotLargerThanItsJournalWaitsWithNothingWritten()throws Exception{
    var csv=file(dir,150,LotBulkSettings.OFF,1);
    csv.journalBytes=1<<20;
    poll(csv,0,20);
    assertTrue(csv.lifecycle.effects.isEmpty(),()->csv.lifecycle.effects.size()+" effects");
    waiting(csv);
    // Nobody restarts it: the larger limit is enough.
    csv.journalBytes=33554432;
    poll(csv,120,400);
    var state=state(csv);
    assertTrue(state.has("finished"),()->state.path("jobs")+"");
    assertEquals(1,csv.lifecycle.promotions);
    assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
  }

  @Test void anOutcomeLargerThanTheServicesAcceptWaitsWithNothingWritten()throws Exception{
    var csv=file(dir,4500,outcome(2_097_152),5);
    csv.journalBytes=1L<<30;
    poll(csv,0,20);
    assertTrue(csv.lifecycle.effects.isEmpty(),()->csv.lifecycle.effects.size()+" effects");
    waiting(csv);
    csv.bulk=outcome(4_194_304);
    poll(csv,120,1);
    assertFalse(csv.lifecycle.effects.isEmpty());
    assertEquals(512,state(csv).required("rows").size());
  }

  @Test void aSmallFileIsReadOnce()throws Exception{
    var csv=file(dir,10,LotBulkSettings.OFF,1);
    poll(csv,0,60);
    assertTrue(state(csv).has("finished"));
    assertEquals(1,csv.downloads);
  }
}
