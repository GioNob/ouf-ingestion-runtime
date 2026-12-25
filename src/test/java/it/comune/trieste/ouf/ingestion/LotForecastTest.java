package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.LotLimitsTest.*;
import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.*;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The forecast against the lot that really ends, and what happens when the forecast was too low. */
class LotForecastTest {
  @TempDir Path dir;
  private static final int ROWS=60;

  private static long[] weigh(CsvDispatchTest csv,long journal){
    var lot=csv.owners.grant.required("lot");
    var plan=csv.installation.verify(lot);
    byte[] bytes=csv.execution.lotCsv(plan.execution,null,"");
    return new LotForecast(plan,journal,2_097_152).weigh(lot,bytes,Map.of(),csv.installation.evidence(lot),
        csv.now.plusSeconds(30),Clock.fixed(csv.now,ZoneOffset.UTC));
  }

  @Test void theForecastIsNeverMoreThanTheTruth()throws Exception{
    var csv=file(dir,ROWS,LotBulkSettings.OFF,2);
    poll(csv,0,1);
    boolean promoting=csv.lifecycle.promoting;
    csv.lifecycle.rereads=true;
    csv.lifecycle.promoting=false;
    var forecast=weigh(csv,Long.MAX_VALUE);
    var early=weigh(csv,forecast[0]/4);
    csv.lifecycle.rereads=false;
    csv.lifecycle.promoting=promoting;
    poll(csv,0,200);
    var state=state(csv);
    assertTrue(state.has("finished"));
    long real=canonical(state).length;
    System.out.println("FORECAST journal="+forecast[0]+" real="+real+" elements="+state.required("handoffs").size()
        +" outcome="+forecast[1]);
    assertEquals(canonical(state.required("outcome")).length,forecast[1]);
    assertTrue(forecast[0]<=real,forecast[0]+" "+real);
    assertTrue(forecast[0]>=real*9/10,forecast[0]+" "+real);
    // It stops reading as soon as the answer is known.
    assertTrue(early[0]>forecast[0]/4 && early[0]<forecast[0]/2);
  }

  @Test void aJournalFilledHalfwayWaitsAndResumesFromThere()throws Exception{
    var csv=file(dir,ROWS,LotBulkSettings.OFF,1);
    poll(csv,0,1);
    csv.journalBytes=canonical(state(csv)).length+20_000L;
    // The forecast has already passed: the first page is staged.
    assertFalse(csv.lifecycle.effects.isEmpty());
    poll(csv,0,40);
    waiting(csv);
    // The whole lot waits: no other operation sends what could not be recorded.
    int written=csv.lifecycle.effects.size();
    var before=state(csv);
    csv.lifecycle.expectedReceipt=null;
    poll(csv,0,5);
    assertEquals(before,state(csv));
    // The next attempt repeats the same effects only.
    poll(csv,60,5);
    waiting(csv);
    assertEquals(written,csv.lifecycle.effects.size());
    assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n<=2));
    csv.lifecycle.expectedReceipt=null;
    csv.journalBytes=33554432;
    poll(csv,600,400);
    assertTrue(state(csv).has("finished"),()->state(csv).path("jobs")+"");
    assertFalse(state(csv).has("full"));
    assertEquals(1,csv.lifecycle.promotions);
  }

  @Test void aWithdrawalIsRecordedAlsoInAFullJournal()throws Exception{
    var csv=file(dir,ROWS,LotBulkSettings.OFF,1);
    poll(csv,0,1);
    csv.journalBytes=canonical(state(csv)).length+20_000L;
    poll(csv,0,40);
    waiting(csv);
    csv.worker(1).revoke(csv.owners.grant.required("lot"));
    var state=state(csv);
    assertTrue(state.has("revoked"));
    assertEquals("REVOKED",state.at("/hold/reason").textValue());
  }

  @Test void whatIsTooLargeSaysWhichLimit(){
    LotForecast.outcome(10,10);
    var refused=assertThrows(RuntimePorts.GatewayFailure.class,()->LotForecast.outcome(11,10));
    assertEquals("ING_LOT_OUTCOME_TOO_LARGE",refused.safeCode());
    for(var failure:new RuntimeException[]{refused,new LotLog.Full()}){
      assertEquals(LotFailure.Reason.CONFIGURATION,LotFailure.of(failure).reason());
      assertFalse(LotFailure.of(failure).definitive());
    }
  }
}
