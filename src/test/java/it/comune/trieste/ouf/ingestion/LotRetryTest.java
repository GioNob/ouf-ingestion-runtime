package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.time.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LotRetryTest {
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"401,TOKEN","403,ACCESS","409,PENDING","422,PENDING"})
  void interruptedErrorBodyCannotProveARefusal(int status,LotFailure.Reason reason){
    var info=mock(java.net.http.HttpResponse.ResponseInfo.class);
    when(info.statusCode()).thenReturn(status);
    when(info.headers()).thenReturn(java.net.http.HttpHeaders.of(
        java.util.Map.of("Retry-After",java.util.List.of("600")),(k,v)->true));
    var body=ExecutionGatewayClient.errorBody(4096,info);
    body.onError(new java.io.IOException());
    var failure=assertThrows(java.util.concurrent.CompletionException.class,
        ()->body.getBody().toCompletableFuture().join()).getCause();
    var wait=assertInstanceOf(LotRuntime.Transient.class,failure);
    assertEquals(Duration.ofSeconds(600),wait.after);
    assertEquals(reason,LotFailure.of(wait).reason());
    assertEquals(reason==LotFailure.Reason.PENDING?0:status,wait.status);
    assertFalse(LotFailure.of(wait).definitive());
  }

  @Test void onlyTheRegisteredOutcomeCanBeAcknowledged(){
    var body=canonical(obj().put("code","ONB_LOT_OUTCOME_CONFLICT").put("receiptRef","registered").put("outcomeHash","ours"));
    var receipt=LotBulkContract.onboardingConflict("ours",body,null);
    assertEquals("registered",receipt.required("receiptRef").asText());
    assertTrue(receipt.required("duplicate").asBoolean());
    var conflict=assertThrows(LotBulkContract.Refused.class,()->LotBulkContract.onboardingConflict("other",body,null));
    assertEquals("ONB_LOT_OUTCOME_CONFLICT",conflict.code);
    assertTrue(LotFailure.of(conflict).definitive());
  }

  @Test void onboardingProvesItsOwnOutcomeConflict(){
    var body=canonical(obj().put("code","ONB_LOT_OUTCOME_CONFLICT"));
    assertTrue(LotFailure.of(LotFailure.csvHttp("outcome","Onboarding",409,body,null)).definitive());
    assertTrue(LotFailure.of(LotBulkContract.refused(LotBulkContract.Route.ONBOARDING,409,body,null)).definitive());
    assertFalse(LotFailure.of(LotFailure.csvHttp("outcome","UDP",409,body,null)).definitive());
    assertFalse(LotFailure.of(LotBulkContract.refused(LotBulkContract.Route.UDP,409,body,null)).definitive());
  }

  @Test void onlyUdpProvesItsOutcomeConflict(){
    var conflict=canonical(obj().put("code","UDP_LOT_CONFLICT"));
    assertTrue(LotFailure.of(LotFailure.csvHttp("outcome","UDP",409,conflict,null)).definitive());
    for(var body:java.util.List.of(conflict,new byte[0])){
      assertFalse(LotFailure.of(LotFailure.csvHttp("outcome","Onboarding",409,body,null)).definitive());
      assertFalse(LotFailure.of(LotBulkContract.refused(LotBulkContract.Route.ONBOARDING,409,body,null)).definitive());
    }
  }

  @Test void noticePrefersThePermissionWait(){
    var state=obj();
    var jobs=state.putObject("jobs");
    jobs.putObject("a").put("reason","SERVICE").put("since",1).put("due",900);
    jobs.putObject("b").put("reason","ACCESS").put("since",2).put("due",60);
    assertEquals("ACCESS",LotNotice.of(state).path("reason").asText());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"400,CONFIGURATION","401,TOKEN","403,ACCESS","404,CONFIGURATION",
      "409,CONFIGURATION","413,INVALID","422,INVALID","429,SERVICE","500,SERVICE"})
  void csvRefusalAcrossPhases(int status,LotFailure.Reason expected){
    byte[] unknown=canonical(obj().put("code","UNKNOWN"));
    assertEquals(expected,LotFailure.of(CsvLists.refusal(status,unknown,unknown)).reason());
    for(var route:LotBulkContract.Route.values()){
      var failure=LotBulkContract.refused(route,status,unknown,null);
      if(route==LotBulkContract.Route.GROUP && status==413)
        assertEquals(LotBulkContract.Action.SPLIT,failure.action);
      else assertEquals(expected,LotFailure.of(failure).reason(),route.name());
    }
    for(String phase:java.util.List.of("publication","mapping","evidence","decision","mandate","file","handoff")){
      var verdict=LotFailure.of(LotFailure.csvHttp(phase,"UDP",status,unknown,null));
      assertEquals(expected,verdict.reason(),phase);
      if(verdict.definitive())continue;
      var job=obj().put("csv",true);
      LotRetry.initialize(job);
      long start=now();
      for(int i=0;i<12;i++){
        LotRetry.pause(job,verdict,now());
        assertEquals(start,job.required("since").asLong());
        if(expected.administrative())delay(job,i+1,i==0?5:i==1?15:60);
        resume(job);
      }
      assertEquals(expected.name(),LotNotice.notice(LotRetry.State.WAITING,job).path("reason").asText());
      LotRetry.progress(job);
      assertFalse(job.has("reason"));
    }
  }

  @Test void unreadableSuccessIsTemporaryAndUntrustedCodesStayOutOfTheJournal(){
    var malformed=new RuntimePorts.GatewayFailure(LotFailure.ILLEGIBLE,AdapterSpi.ErrorClass.TRANSIENT_SOURCE);
    assertEquals(LotFailure.Reason.SERVICE,LotFailure.of(malformed).reason());
    for(var route:LotBulkContract.Route.values()){
      var error=LotBulkContract.refused(route,409,canonical(obj().put("code","PRIVATE_CELL")),null);
      assertNull(error.code);
      assertEquals(LotFailure.Reason.CONFIGURATION,error.reason());
    }
  }

  @TempDir Path dir;
  private LotJournal journal(){return new LotJournal(dir,2000000);}
  private Clock clock=LotRecovery.clock(4);
  private long now(){return clock.instant().getEpochSecond();}
  private void resume(JsonNode job){
    clock=Clock.fixed(Instant.ofEpochSecond(job.required("due").asLong()),ZoneOffset.UTC);
  }
  private void delay(JsonNode job,int step,int seconds){
    long wait=job.required("due").asLong()-now();
    // The random part never exceeds the maximum wait of 15 minutes.
    assertTrue(seconds==900?wait>=720 && wait<=900:wait>=seconds && wait<=seconds+seconds/5,"delay "+wait);
    assertEquals(step,job.required("consecutiveFailures").asInt());
  }

  private static final LotFailure NOT_YET=LotFailure.of(CodelistExchange.failure(503,java.util.List.of(),"test"));
  private static ObjectNode job(){
    var job=obj();
    LotRetry.initialize(job);
    return job;
  }
  /** One attempt that ends with this failure. Returns the time of the next one. */
  private static long fail(ObjectNode job,LotFailure failure,long at){
    assertEquals(LotRetry.State.READY,LotRetry.state(job,at));
    LotRetry.claim(job,"token",at,90);
    LotRetry.pause(job,failure,at);
    assertEquals(LotRetry.State.WAITING,LotRetry.state(job,at));
    return Math.max(job.path("due").asLong(),job.path("notBefore").asLong());
  }

  /** Repeating cannot change a difference from the approval. Outages of a CSV keep one window until progress. */
  @Test void aCsvKeepsOneWindowUntilProgress(){
    assertTrue(LotFailure.of(new CsvKeys.Difference()).definitive());
    var job=job();
    job.put("csv",true);
    long at=1000;
    for(int i=0;i<RetryPolicy.ATTEMPTS;i++)at=fail(job,NOT_YET,at);
    while(job.path("attempts").asInt()<RetryPolicy.ATTEMPTS)at=fail(job,NOT_YET,at);
    int attempts=job.path("attempts").asInt();
    for(int i=0;i<5;i++){
      long next=fail(job,NOT_YET,at);
      assertEquals("EXHAUSTED",str(job,"alert"));
      assertEquals(1000,job.path("start").asLong());
      assertEquals(++attempts,job.path("attempts").asInt());
      assertEquals(900,next-at);
      at=next;
    }
    LotRetry.progress(job);
    assertFalse(job.has("alert") || job.has("probeAfter"));
    // An operation outside a CSV opens its second window, as before.
    var other=job();
    other.put("attempts",RetryPolicy.ATTEMPTS).put("start",1000);
    fail(other,NOT_YET,2000);
    assertEquals(2000,other.path("start").asLong());
  }

  @Test void aSourceThatIsNotReadyYetIsAskedAgainSoon(){
    var job=job();
    long at=1000;
    int[][] waits={{1,2},{2,3},{4,6},{8,12},{15,18},{60,72},{300,360},{720,900}};
    for(int i=0;i<waits.length;i++){
      long next=fail(job,NOT_YET,at);
      assertTrue(next-at>=waits[i][0] && next-at<=waits[i][1],"wait "+i+" "+(next-at));
      // The short waits leave the attempts of the window, but the next one stays a replay.
      assertEquals(Math.max(1,i-2),job.path("attempts").asInt());
      at=next;
    }
    assertFalse(job.has("stop"));
    // Only progress gives the short waits back.
    LotRetry.progress(job);
    assertTrue(fail(job,NOT_YET,at)-at<=2);
  }

  @Test void onlyAnAnswerOfNotYetShortensTheWait(){
    long at=1000;
    for(int status:new int[]{429,504,408,401})
      assertTrue(fail(job(),LotFailure.of(CodelistExchange.failure(status,java.util.List.of(),"test")),at)-at>=5,"status "+status);
    for(var silent:java.util.List.<RuntimeException>of(new LotRuntime.Transient(null),
        new RuntimePorts.GatewayFailure("ING_ACTIVATION_TIMEOUT",AdapterSpi.ErrorClass.TRANSIENT_SOURCE)))
      assertTrue(fail(job(),LotFailure.of(silent),at)-at>=5);
    // The same answer outside the exchanges, where the client always adds its own second.
    var plain=RuntimePorts.GatewayFailure.http("HTTP_",503,Duration.ofMillis(1100),null);
    for(var failure:java.util.List.of(plain,new LotRuntime.Transient(plain.retryAfter().orElseThrow(),plain)))
      assertTrue(fail(job(),LotFailure.of(failure),at)-at<=3);
    // An operation already on the ladder stays there.
    var old=job().put("attempts",2).put("consecutiveFailures",2);
    assertTrue(fail(old,NOT_YET,at)-at>=60);
  }

  @Test void theTimeAskedByTheSourceIsAlwaysRespected(){
    for(int seconds:new int[]{3,8,9,180}){
      var wait=LotFailure.of(CodelistExchange.failure(503,java.util.List.of(Integer.toString(seconds)),"test"));
      var job=job();
      long at=1000;
      for(int i=0;i<6;i++){
        long next=fail(job,wait,at);
        assertTrue(next-at>=seconds,"asked "+seconds+" waited "+(next-at));
        at=next;
      }
    }
  }

  @Test void aSpentWindowDoesNotStartTheShortWaits(){
    var job=job().put("attempts",RetryPolicy.ATTEMPTS-1).put("start",1000);
    assertTrue(fail(job,NOT_YET,1000)-1000>=5);
    assertEquals(RetryPolicy.ATTEMPTS,job.path("attempts").asInt());
  }

  /** A thousand lots and six hours without an answer: three requests more for each lot, all in the first minute. */
  @Test void aLongOutageDoesNotBecomeAStorm(){
    int lots=1000,hours=6*3600;
    var silent=LotFailure.of(new LotRuntime.Transient(null));
    long[][] asked=new long[2][hours];
    for(int kind=0;kind<2;kind++)for(int i=0;i<lots;i++){
      var job=job();
      for(long at=0;at<hours;at=fail(job,kind==0?silent:NOT_YET,at))asked[kind][(int)at]++;
      assertFalse(job.has("stop"));
    }
    long ladder=java.util.Arrays.stream(asked[0]).sum(),soon=java.util.Arrays.stream(asked[1]).sum();
    assertTrue(soon<=ladder+4*lots,"requests "+soon+" instead of "+ladder);
    long before=java.util.Arrays.stream(asked[0],60,hours).sum(),after=java.util.Arrays.stream(asked[1],60,hours).sum();
    assertTrue(after<=before+lots,"after the first minute "+after+" instead of "+before);
    // The random part spreads the lots that began in the same second.
    for(int second=1;second<hours;second++)assertTrue(asked[1][second]<=lots*3/5,"second "+second+" "+asked[1][second]);
  }

  @Test void checkedItemsResetBackoffWithoutResettingTheFeedBudget(){
    var peer=spy(new LotRecovery.Peer());
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var first=new LotRuntime(journal(),peer,LotRecovery.clock(0),true,true);
    first.activate(lot);
    LotRecovery.drain(first,id);
    var runtime=new LotRuntime(journal(),peer,clock,true,true);
    for(int i=0;i<8 && !journal().read(id).at("/jobs/feed").has("pending");i++)assertTrue(runtime.tick(id));
    assertTrue(journal().read(id).at("/jobs/feed").has("pending"));
    for(int i=0;i<3;i++)assertTrue(runtime.tick(id));
    var feed="/jobs/feed";
    assertEquals(3,journal().read(id).at(feed+"/checked").size());
    var initial=journal().read(id).at(feed);
    doThrow(new LotRuntime.Transient(null)).when(peer).conclusions(any(),anyString());
    int failures=0;
    for(int seconds:new int[]{5,15,60,300,900}){
      var restarted=new LotRuntime(journal(),peer,clock,true,true);
      assertTrue(restarted.tick(id));
      var job=journal().read(id).at(feed);
      delay(job,++failures,seconds);
      assertEquals(initial.required("start"),job.required("start"));
      assertEquals(initial.required("attempts").asInt()+failures,job.required("attempts").asInt());
      assertFalse(restarted.tick(id));
      resume(job);
    }
    doCallRealMethod().when(peer).conclusions(any(),anyString());
    peer.conflict=true;
    // A valid but unresolved status is no progress: the wait stays on the ladder.
    var pending=new LotRuntime(journal(),peer,clock,true,true);
    var state=journal().read(id);
    var status=(ObjectNode)peer.conclusions(lot,state.at("/handoffs/3/item/handoffId").asText());
    status.withArray("conclusions").addObject().put("decisionRef","retry").put("disposition","RETRY_AUTHORIZED")
        .set("occurrenceRef",state.at("/jobs/item-3/occurrenceRef"));
    status.withObject("/conclusions/0").set("itemSha256",state.at("/handoffs/3/payload/apiObservation/itemSha256"));
    doReturn(status).when(peer).conclusions(any(),anyString());
    assertTrue(pending.tick(id));
    var waiting=journal().read(id).at(feed);
    delay(waiting,6,900);
    assertFalse(pending.tick(id));
    resume(waiting);
    peer.conflict=false;
    doCallRealMethod().when(peer).conclusions(any(),anyString());
    assertTrue(new LotRuntime(journal(),peer,clock,true,true).tick(id));
    var checked=journal().read(id).at(feed);
    assertEquals(4,checked.required("checked").size());
    assertEquals(0,checked.required("consecutiveFailures").asInt());
    assertEquals(initial.required("attempts").asInt()+7,checked.required("attempts").asInt());
  }

  @Test void quietFeedSlowsDownAndContinuesAfterTheWholeDay(){
    var peer=new LotRecovery.Peer();
    peer.silent=true;
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var first=new LotRuntime(journal(),peer,LotRecovery.clock(0),true,true);
    first.activate(lot);
    LotRecovery.drain(first,id);
    int[] waits={5,15,60,300,900,900};
    for(int i=1;i<=6;i++){
      var runtime=new LotRuntime(journal(),peer,clock,true,true);
      LotRecovery.drain(runtime,id);
      var job=journal().read(id).at("/jobs/feed");
      assertEquals(i,job.required("attempts").asInt());
      assertEquals(i,peer.lookups);
      delay(job,i,waits[i-1]);
      resume(job);
    }
    // A short fixed cadence would spend the 128 attempts in about eleven minutes.
    long start=journal().read(id).at("/jobs/feed/start").asLong();
    for(int i=0;i<160;i++){
      LotRecovery.drain(new LotRuntime(journal(),peer,clock,true,true),id);
      var job=journal().read(id).at("/jobs/feed");
      assertFalse(job.has("stop"));
      resume(job);
    }
    assertTrue(now()-start>RetryPolicy.SECONDS);
    assertEquals("EXHAUSTED",journal().read(id).at("/jobs/feed/alert").asText());
    assertTrue(journal().read(id).at("/jobs/feed/attempts").asInt()<RetryPolicy.ATTEMPTS);
    assertEquals(166,peer.lookups);
  }

  @Test void legacyPauseKeepsItsDueAndItsNextStep(){
    var lot=LotVectors.fixture("esempi/esito").required("lot");
    var id=LotJournal.partition(lot);
    var peer=spy(new LotRecovery.Peer());
    var runtime=new LotRuntime(journal(),peer,clock,true,true);
    runtime.activate(lot);
    journal().update(id,s->s.withObject("/jobs/verify").put("attempts",3).put("start",now()-100).put("due",now()+25));
    var before=journal().read(id);
    assertFalse(runtime.tick(id));
    assertEquals(before,journal().read(id));
    resume(before.at("/jobs/verify"));
    doThrow(new LotRuntime.Transient(null)).when(peer).verify(any());
    assertTrue(new LotRuntime(journal(),peer,clock,true,true).tick(id));
    delay(journal().read(id).at("/jobs/verify"),4,300);
  }

  @Test void csvReplayAndTakeoverDoNotCountAsProgress(){
    var scope=obj().put("tenant","test");
    var key=arr().add("csv-admission").add(scope);
    var binding=arr().add("proof");
    var intent=obj().put("publicationId","same");
    for(int i=1;i<=3;i++){
      var admission=new CsvAdmission(journal(),scope,clock);
      assertTrue(admission.apply(CsvAdmission.Event.FOUND));
      admission.apply(CsvAdmission.Event.READ,binding);
      if(i==3)admission.apply(CsvAdmission.Event.PUBLISHED,intent);
      admission.failed(new LotRuntime.Transient(null),()->null);
      var job=journal().control(key,ObjectNode::deepCopy);
      delay(job,i==3?1:i,i==2?15:5);
      assertEquals(i,job.required("attempts").asInt());
      resume(job);
    }
    var stale=new CsvAdmission(journal(),scope,clock);
    assertTrue(stale.apply(CsvAdmission.Event.FOUND));
    clock=Clock.offset(clock,Duration.ofSeconds(91));
    var current=new CsvAdmission(journal(),scope,clock);
    assertTrue(current.apply(CsvAdmission.Event.FOUND));
    stale.failed(new LotRuntime.Transient(null),()->null);
    current.apply(CsvAdmission.Event.READ,binding);
    current.apply(CsvAdmission.Event.PUBLISHED,intent);
    current.failed(new LotRuntime.Transient(null),()->null);
    delay(journal().control(key,ObjectNode::deepCopy),2,15);
  }

  // The process died between the write and the rename. The sender had no answer and will repeat.
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"true,true","true,false","false,true","false,false"})
  void interruptedInboxWriteResumesByItself(boolean complete,boolean committed)throws Exception{
    String id=h(arr().add("INGESTION_RUNTIME").add("row-model")).substring(7);
    var target=dir.resolve(id+".control");
    var pending=dir.resolve(id+".control.pending");
    if(committed)journal().inbox(s->s.put("first",1));
    byte[] before=committed?java.nio.file.Files.readAllBytes(target):null;
    journal().inbox(s->s.put("second",2));
    byte[] next=java.nio.file.Files.readAllBytes(target);
    java.nio.file.Files.write(pending,complete?next:java.util.Arrays.copyOf(next,next.length/2));
    if(committed)java.nio.file.Files.write(target,before);else java.nio.file.Files.delete(target);
    // A read alone recovers a complete command, and a torn one leaves no trace.
    assertEquals(complete,journal().inbox(s->s.has("second")).booleanValue());
    assertFalse(java.nio.file.Files.exists(pending));
    // The sender repeats the same command: one effect, nothing lost.
    journal().inbox(s->s.put("second",2));
    var saved=journal().inbox(ObjectNode::deepCopy);
    assertEquals(2,saved.path("second").asInt());
    assertEquals(committed,saved.has("first"));
    assertArrayEquals(next,java.nio.file.Files.readAllBytes(target));
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void interruptedWriteOfAnotherControlDoesNotStopTheFirstIndex(boolean complete)throws Exception{
    var key=arr().add("other");
    journal().control(key,s->s.put("conflict",true));
    var file=dir.resolve(h(key).substring(7)+".control");
    var pending=dir.resolve(h(key).substring(7)+".control.pending");
    java.nio.file.Files.move(file,pending);
    if(!complete)java.nio.file.Files.write(pending,new byte[]{'{'});
    // A complete veto counts even if its rename was lost.
    assertEquals(complete,journal().inbox(s->s.path("legacyBlocked").path(h(key).substring(7)).asBoolean()).booleanValue());
  }

  @Test void repeatedSqlConfirmationIsNotProgress(){
    var scope=obj().put("tenant","test");
    var intent=obj().put("publicationId","same");
    int[] waits={5,15,60};
    for(int i=1;i<=3;i++){
      var admission=new CsvAdmission(journal(),scope,clock);
      assertTrue(admission.apply(CsvAdmission.Event.FOUND));
      admission.apply(CsvAdmission.Event.READ,arr().add("proof"));
      admission.apply(CsvAdmission.Event.PUBLISHED,intent);
      admission.apply(CsvAdmission.Event.ACTIVE,obj().put("request","same"));
      admission.apply(CsvAdmission.Event.CONFIRMED);
      admission.failed(new LotRuntime.Transient(null),()->null);
      var job=journal().control(arr().add("csv-admission").add(scope),ObjectNode::deepCopy);
      delay(job,i,waits[i-1]);
      resume(job);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(ints={401,425,507,599,403,422})
  void periodicGrantDoesNotLosePolicyOrBudgetOnRestart(int code)throws Exception{
    var bootstrap=new PeriodicWorkerFixture(dir);
    ObjectNode extended=bootstrap.proof.body().deepCopy();
    extended.putArray("extensions").add(CodelistResolver.PROFILE);
    var peer=new PeriodicWorkerFixture(dir,bootstrap.request,PeriodicPreflight.of(extended),null);
    var key=peer.control("periodic-start");
    peer.grantStatus=code;
    peer.store.control(key,s->s.put("attempts",127).put("start",peer.clock.instant().getEpochSecond()));
    peer.poll(true);
    var saved=peer.store.control(key,ObjectNode::deepCopy);
    assertEquals(1,peer.grants);
    assertEquals(128,saved.path("attempts").asInt());
    // A grant endpoint's HTTP status alone does not establish a refusal of the mandate.
    assertFalse(saved.has("stop"));
    assertTrue(LotRetry.spent(saved));
    assertEquals(900,saved.path("due").asLong()-saved.path("since").asLong());
    peer.elapsed+=450;
    peer.poll(true);
    assertEquals(1,peer.grants);
    peer.elapsed+=460;
    peer.poll(true);
    assertEquals(2,peer.grants);
    var next=peer.store.control(key,ObjectNode::deepCopy);
    assertEquals(129,next.path("attempts").asInt());
    assertEquals(saved.get("start"),next.get("start"));
    assertTrue(next.path("due").asLong()>=saved.path("due").asLong()+900);
    assertFalse(peer.db().has("starts"));
  }

  @Test void periodicIncidentAndCadenceSurviveSeveralSpentWindows(){
    var scope=obj().put("sourceId","synthetic");
    var lotId=JSON.getNodeFactory().textNode("one");
    var job=obj().put("periodic",true);
    long at=100;
    for(int i=1;i<=260;i++){
      LotRetry.claim(job,"worker",at,90);
      LotRetry.pause(job,LotFailure.of(null),at);
      if(i>=128){
        assertEquals(900,job.path("due").asLong()-at);
        assertEquals(i,job.path("attempts").asInt());
        LotNotice.save(journal(),scope,lotId,LotNotice.notice(LotRetry.State.WAITING,job),at);
      }
      at=job.path("due").asLong();
    }
    var key=arr().add("lot-state").add(scope);
    var state=journal().control(key,ObjectNode::deepCopy);
    assertEquals("OPEN",state.at("/incident/state").asText());
    assertEquals(state.at("/incident/key"),state.at("/notice/incidentKey"));
    LotRetry.progress(job);
    LotNotice.save(journal(),scope,lotId,LotNotice.notice(LotRetry.State.RUNNING,job),at);
    assertEquals("RESOLVED",journal().control(key,s->s.at("/incident/state").asText()));
    assertEquals(2,journal().control(key,s->s.path("issueDelivery").size()).intValue());
    var first=LotRecovery.clock(0);
    LotNotice.deliverIssue(journal(),scope,first,e->{throw new IllegalStateException();});
    LotNotice.deliverIssue(journal(),scope,first,e->org.junit.jupiter.api.Assertions.fail("early retry"));
    var delivered=new java.util.ArrayList<String>();
    for(int i=0;i<3;i++)LotNotice.deliverIssue(journal(),scope,LotRecovery.clock(3),
        event->delivered.add(str(event,"state")));
    assertEquals(java.util.List.of("OPEN","RESOLVED"),delivered);
  }

  @Test void periodicDurationIncludesTheFailedAttempt(){
    var job=obj().put("periodic",true);
    LotRetry.claim(job,"worker",0,90);
    LotRetry.pause(job,new LotFailure(LotFailure.Reason.SERVICE,Duration.ofHours(30)),RetryPolicy.SECONDS);
    assertTrue(LotRetry.spent(job));
    assertEquals(RetryPolicy.SECONDS+108000,job.path("due").asLong());
  }

  @Test void periodicTakeoversChargeAttemptsButOnlyConfirmedFailuresRaiseDelay()throws Exception{
    var f=new PeriodicWorkerFixture(dir);
    f.crashAfterFiles=true;
    assertThrows(PeriodicWorkerFixture.Crash.class,()->f.poll(true));
    f.elapse("periodic-start");
    f.databaseDown=true;
    f.poll(true);
    var job=f.store.control(f.control("periodic-start"),ObjectNode::deepCopy);
    assertEquals(2,job.required("attempts").asInt());
    assertEquals(1,job.required("consecutiveFailures").asInt());
    assertTrue(job.required("due").asLong()-f.clock.instant().getEpochSecond()<=6);
  }
}
