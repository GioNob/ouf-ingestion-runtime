package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.*;

/** An incident of a publication that has no run, in the same registry as the others. */
@SpringBootTest
class CsvIssuePostgresTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){Postgres17RuntimeTest.db(r);}
  @Autowired VerticalCursorRepository cursors;
  @Autowired RuntimeIssueService issues;
  @Autowired JdbcClient db;
  @TempDir Path dir;

  private static TrustedAuthorizationContext.Context actor(String tenant){
    return new TrustedAuthorizationContext.Context("human:operator","HUMAN_USER",tenant,Set.of(),"decision:1");
  }
  private void deliver(LotJournal journal,Instant now){
    for(var scope:LotNotice.waitingIssues(journal)){
      LotNotice.deliverIssue(journal,scope,Clock.fixed(now,ZoneOffset.UTC),event->cursors.csvIssue(scope,event));
      LotNotice.issuesDelivered(journal,scope);
    }
  }

  @Test void aPublicationThatClosesIsNoLongerWaiting(){
    var scope=obj().put("tenant","tenant-a").put("sourceId","s");
    var journal=new LotJournal(dir,1<<20);
    for(var state:List.of(LotRetry.State.WAITING,LotRetry.State.CLOSED))
      LotNotice.csvIncident(journal,scope,LotNotice.notice(state,obj()),true,10);
    JsonNode saved=journal.control(arr().add("lot-state").add(scope),s->s.required("incident").<JsonNode>deepCopy());
    assertEquals("RESOLVED",saved.path("state").asText());
  }

  @Test void oneIssueForEachOutageAcrossRestartsAndLostReplies(){
    String source="csv-"+UUID.randomUUID();
    JsonNode scope=obj().put("tenant","tenant-a").put("sourceId",source).put("typeCode","T").put("bundleRef","b").put("bundleVersion","1");
    var now=Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    long at=now.getEpochSecond();
    for(int restart=0;restart<3;restart++)LotNotice.csvIncident(new LotJournal(dir,1<<20),scope,true,at+restart);
    var journal=new LotJournal(dir,1<<20);
    // The database committed, and the reply was lost.
    LotNotice.deliverIssue(journal,scope,Clock.fixed(now,ZoneOffset.UTC),event->{
      cursors.csvIssue(scope,event);
      throw new IllegalStateException("lost");
    });
    LotNotice.issuesDelivered(journal,scope);
    assertEquals(List.of(scope),LotNotice.waitingIssues(journal));
    deliver(journal,now.plusSeconds(3600));
    assertEquals(List.of(),LotNotice.waitingIssues(new LotJournal(dir,1<<20)));
    var open=issues.search("OPEN",null,source,null,10,actor("tenant-a"));
    assertEquals(1,open.size());
    var id=(UUID)open.getFirst().get("issue_id");
    assertEquals("ING_CSV_RETRY_EXHAUSTED",open.getFirst().get("issue_code"));
    assertNull(open.getFirst().get("run_id"));
    assertEquals("WAIT_FOR_AUTOMATIC_RESTART",issues.explain(id,actor("tenant-a")).get("recommendedAction"));
    assertEquals(List.of(),issues.search(null,null,source,null,10,actor("tenant-b")));

    LotNotice.csvIncident(journal,scope,false,at+7200);
    deliver(journal,now.plusSeconds(7200));
    assertEquals("RESOLVED",issues.get(id,actor("tenant-a")).get("status"));
    // The next outage is another issue.
    LotNotice.csvIncident(journal,scope,true,at+9000);
    deliver(journal,now.plusSeconds(9000));
    assertEquals(2,issues.search(null,null,source,null,10,actor("tenant-a")).size());
    var next=issues.search("OPEN",null,source,null,10,actor("tenant-a")).getFirst();
    issues.close((UUID)next.get("issue_id"),"DISMISSED","known",((Number)next.get("lock_version")).longValue(),actor("tenant-a"),"c");
    assertEquals(4,db.sql("select count(*) from ouf_ingestion.incident_transition where tenant_id='tenant-a' and source_id=:s")
        .param("s",source).query(Integer.class).single());
    assertThrows(RuntimeException.class,()->db.sql("update ouf_ingestion.runtime_issue set tenant_id='tenant-b' where issue_id=:i")
        .param("i",id).update());
  }
}
