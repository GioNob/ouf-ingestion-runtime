package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class CodelistLotTest {
  @Test void spentOperationWaitsFifteenMinutesEvenAfterProcessLoss(){
    long now=90000;
    for(var job:List.of(obj().put("attempts",128).put("start",now-1),
                         obj().put("attempts",3).put("start",1))){
      job.put("codelistV1",true);
      assertTrue(LotRetry.claim(job,"worker",now,90));
      var restarted=(ObjectNode)parse(canonical(job));
      assertNotEquals(LotRetry.State.READY,LotRetry.state(restarted,now+899));
      assertEquals(LotRetry.State.READY,LotRetry.state(restarted,now+900));
      LotRetry.pause(job,new LotFailure(LotFailure.Reason.SERVICE,null),now+1);
      assertEquals(now+901,job.required("due").longValue());
    }
  }
  @Test void V05_V08_unknownAndCollisionAreComplete()throws Exception{
    var v=CodelistResolverTest.vector(2);
    var lot=v.at("/outcome/lot");
    var bundle=obj().put("bundleHash",str(lot,"bundleHash"));
    bundle.set("scope",lot.get("scope"));
    bundle.putObject("model").set("revision",lot.get("revision"));
    bundle.putObject("source").put("mode","SCHEMA");
    bundle.putArray("include").addObject().put("field","f1").set("codelist",v.required("published"));
    bundle.putArray("obligations").addObject().put("owner","INGESTION").put("code","VALUE_COVERAGE");
    var rows=arr();
    for(int number:new int[]{2,2,4}){
      var proof=CodelistResolverTest.vector(number).at("/cases/0/expected");
      var cell=rows.addObject().put("cardinality",true).putArray("cells").addObject().put("field","f1");
      cell.set("resolution",proof);
      cell.set("comparison",proof.required("original"));
      cell.putArray("warnings").add("UNRESOLVED_CODE");
    }
    String ref=v.at("/outcome/anomalies/0/evidenceRef").asText();
    var out=LotQuality.measure(bundle,lot,rows,arr(),new LotQuality.Evidence(ref,ref,ref,ref,ref),obj());
    assertEquals("COMPLETE",out.path("status").asText());
    assertEquals("PASS",out.at("/results/0/status").asText());
    assertEquals(2,out.at("/pendingSummary/codes").asInt());
    assertEquals(3,out.at("/pendingSummary/occurrences").asInt());
    assertEquals(1,out.at("/measures/0/coverage/ambiguousRows").asInt());
    assertTrue(out.path("reviews").isEmpty());
  }
  @Test void V29_V30_noImplicitRenewalAfterRestart()throws Exception{
    for(var test:CodelistResolverTest.vector(17).required("restart")){
      var job=obj().put("codelistV1",true).put("attempts",test.path("attempts").asInt()).put("start",1);
      long now=test.required("elapsedSeconds").asLong()+1;
      if(!test.path("authorized").asBoolean())LotRetry.close(job,LotFailure.Reason.REVOKED,now);
      job=(ObjectNode)parse(canonical(job));
      if("REVOKED".equals(str(test,"expected"))){
        assertEquals(LotRetry.State.CLOSED,LotRetry.state(job,now));
        continue;
      }
      boolean spent="OPEN".equals(str(test,"expected"));
      assertEquals(spent,LotRetry.claim(job,"worker",now,90));
      assertEquals(test.path("attempts").asLong()+1,job.path("attempts").asLong());
      LotRetry.pause(job,new LotFailure(LotFailure.Reason.NETWORK,Duration.ofHours(26)),now);
      assertTrue(job.path("due").asLong()>=now+26*3600);
      assertEquals(spent,LotRetry.spent(job));
    }
  }
}
