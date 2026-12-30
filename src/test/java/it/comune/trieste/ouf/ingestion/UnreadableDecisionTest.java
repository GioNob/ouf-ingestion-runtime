package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/** One stored decision that this version cannot read never decides for the other sources, and is never a yes. */
class UnreadableDecisionTest {
  private static final Instant START=Instant.parse("2026-01-01T00:00:00Z");
  private static final String TENANT="tenant-test";
  @TempDir Path dir;
  private Instant now=START;
  private final ListAppender<ILoggingEvent> log=new ListAppender<>();
  private final Logger logger=(Logger)LoggerFactory.getLogger(MappingWithdrawals.class);
  @BeforeEach void listen(){log.start();logger.addAppender(log);}
  @AfterEach void leave(){logger.detachAppender(log);}

  /** Another replica, or this one after a restart: only the directory is common. */
  private MappingWithdrawals replica(){
    return new MappingWithdrawals(new LotJournal(dir,8000000),Clock.fixed(now,ZoneOffset.UTC),TENANT,"reader-i","reader-u");
  }
  private static ObjectNode scope(String source,String bundle){
    return obj().put("tenant",TENANT).put("sourceId",source).put("typeCode","type").put("bundleRef",bundle).put("bundleVersion","1");
  }
  private static ObjectNode scope(String source){return scope(source,"bundle-"+source);}
  private ObjectNode decision(JsonNode scope,int sequence,boolean allowed){
    String bundle=str(scope,"bundleRef");
    var event=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT).put("sourceId",str(scope,"sourceId"))
        .put("bundleRef",bundle).put("sequence",sequence).put("version",UUID.randomUUID().toString())
        .put("effectiveAt",now.toString()).put("producer","AUTHORIZATION").put("allowed",allowed)
        .put("authorityVersion",sequence).put("configRevision",1).put("withdrawalHead",0).put("decisionRef","decision")
        .put("operation","MAPPING_READ").put("freshUntil",now.plusSeconds(600).toString());
    return event.put("scope",arr().add("MAPPING_READ").add(bundle).add("INGESTION_RUNTIME").toString());
  }
  private JsonNode send(JsonNode event){return replica().exchange("AUTHORIZATION",true,false,event,str(event,"eventId"));}
  /** As another version of this module left it: this one would not have accepted it. */
  private void leave(JsonNode event){
    new LotJournal(dir,8000000).inbox(root->root.withObject("/AUTHORIZATION").set(str(event,"eventId"),event.deepCopy()));
  }
  private static ObjectNode spoiled(ObjectNode event,String how){
    var other=event.deepCopy();
    switch(how){
      case "OLD_READER" -> other.put("scope",arr().add("MAPPING_READ").add(str(event,"bundleRef")).add("client-of-ingestion").toString());
      case "OTHER_OWNER" -> other.put("producer","SOMEONE");
      case "NEW_FIELD" -> other.put("added","later");
      case "NO_OUTCOME" -> other.remove("allowed");
      case "NO_PRODUCER" -> other.remove("producer");
      case "NO_PLACE" -> other.remove("sequence");
      case "NO_BUNDLE" -> other.remove("bundleRef");
      case "NO_SOURCE" -> other.remove("sourceId");
      case "NO_TENANT" -> other.remove("tenant");
      default -> throw new AssertionError(how);
    }
    return other;
  }
  private static void unreadable(org.junit.jupiter.api.function.Executable action){
    var waiting=assertThrows(RuntimeException.class,action);
    assertEquals("ING_DECISION_UNREADABLE",waiting.getMessage());
    var verdict=LotFailure.of(waiting);
    assertFalse(verdict.definitive());
    assertEquals(LotFailure.Reason.CONFIGURATION,verdict.reason());
  }

  @ParameterizedTest
  @ValueSource(strings={"OLD_READER","OTHER_OWNER","NEW_FIELD","NO_OUTCOME","NO_PRODUCER","NO_PLACE","NO_BUNDLE","NO_TENANT"})
  void oneAmongAHundredClosesOnlyItsSource(String how){
    var good=new ArrayList<JsonNode>();
    for(int i=0;i<100;i++){
      var scope=scope("source-"+i);
      good.add(scope);
      send(decision(scope,1,true));
    }
    var bad=scope("source-bad");
    var right=decision(bad,1,true);
    leave(spoiled(right,how));
    var all=new ArrayList<>(good);
    all.add(bad);
    all.add(scope("source-without-decisions"));

    var decided=replica().decided(all);
    assertTrue(decided.containsAll(good));
    assertTrue(decided.contains(bad)); // Its admission begins, and says why it waits.
    assertEquals(101,decided.size());
    for(var scope:good)replica().check(scope,0);
    unreadable(()->replica().check(bad,0));
    assertEquals(Set.of(),replica().withdrawn(all));
    // A new decision of another source is accepted meanwhile.
    var late=scope("source-late");
    send(decision(late,1,true));
    replica().check(late,0);
    // One warning for all these replicas and restarts.
    now=now.plusSeconds(3600);
    unreadable(()->replica().check(bad,0));
    assertEquals(1,log.list.size());

    now=now.plusSeconds(60);
    assertEquals(h(right),str(send(right),"bodyHash"));
    replica().check(bad,0);
    assertTrue(replica().decided(List.of(bad)).contains(bad));
    var kept=new LotJournal(dir,8000000).inbox(ObjectNode::deepCopy);
    assertEquals(1,kept.path("superseded").size()); // Nothing received is lost.
    assertTrue(kept.at("/unreadable/AUTHORIZATION").isEmpty());
    assertEquals(1,log.list.size());
  }

  /** Nobody can say whom it concerns: it is recorded, and no source is closed. */
  @Test void withoutASourceItIsAnIncidentAndNothingStops(){
    var one=scope("source-1");
    send(decision(one,1,true));
    leave(spoiled(decision(scope("source-2"),1,true),"NO_SOURCE"));
    assertEquals(Set.of(one),replica().decided(List.of(one,scope("source-2"))));
    replica().check(one,0);
    assertFalse(replica().withdrawn(one));
    assertEquals(1,log.list.size());
    assertEquals(1,new LotJournal(dir,8000000).inbox(root->root.at("/unreadable/AUTHORIZATION").size()).intValue());
  }

  @Test void onlyAnAuthenticatedDeliveryCanPauseAndOnlyItsCorrectionCanResume()throws Exception{
    var identity=spy(new MappingServiceIdentity(null,"owner","issuer","certificate",TENANT));
    var reservations=mock(PeriodicReservationRepository.class);
    var api=new MappingControlApi(identity,reservations,PeriodicProfile.empty(),dir.toString(),8000000,"reader-i","reader-u");
    var scope=scope("source");
    send(decision(scope,1,true));
    var right=decision(scope,2,true);
    var bad=spoiled(right,"NEW_FIELD");
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST",
        "/api/internal/v1/ingestion/row-model/authorization/decisions");
    request.addHeader("Idempotency-Key",str(right,"eventId"));
    doThrow(new SecurityException()).doReturn(MappingServiceIdentity.Profile.API)
        .when(identity).verify(eq(request),eq(bad),eq("ouf.ingestion.authorization.decisions.write"),anyMap(),eq(true));
    request.setContent(canonical(bad));
    assertThrows(SecurityException.class,()->api.control(request));
    replica().check(scope,0);
    when(reservations.csvSource(TENANT,"source")).thenReturn(true,false);
    request.setContent(canonical(bad));
    assertThrows(IllegalArgumentException.class,()->api.control(request));
    replica().check(scope,0);
    request.setContent(canonical(bad));
    var wait=assertThrows(MappingWithdrawals.Unreadable.class,()->api.control(request));
    assertEquals(503,api.refused(wait,request).getStatusCode().value());
    unreadable(()->replica().check(scope,0));
    replica().check(scope("other"),0);
    unreadable(()->send(bad));
    assertEquals(1,log.list.size());
    send(right);
    replica().check(scope,0);
  }

  /** The sender asks before it repeats: an answer other than ABSENT would keep the withdrawal out for ever. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aWithdrawalWithALostReplyEntersWhileADecisionWaits(boolean replaced){
    var scope=scope("source");
    var right=decision(scope,1,true);
    if(replaced)send(right);
    unreadable(()->send(spoiled(right,"NEW_FIELD")));
    var withdrawal=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT).put("sourceId","source")
        .put("bundleRef",str(scope,"bundleRef")).put("version",UUID.randomUUID().toString()).put("sequence",1)
        .put("effectiveAt",now.toString());
    String id=str(withdrawal,"eventId");
    var question=obj().put("eventId",id).put("tenant",TENANT).put("sourceId","source").put("bodyHash",h(withdrawal));
    assertEquals("ABSENT",str(replica().exchange("ONBOARDING",false,true,question,id),"status"));
    replica().receive(withdrawal,id);
    assertTrue(replica().exchange("ONBOARDING",false,true,question,id).required("duplicate").asBoolean());
    assertTrue(replica().withdrawn(scope));
    // Its own reply is found again also through the reading that checks the owner.
    assertEquals(withdrawal,replica().saved("ONBOARDING",question));
  }

  @Test void aPlaceNobodyKnowsIsAWaitAndNotARefusal(){
    var scope=scope("source");
    unreadable(()->send(spoiled(decision(scope,1,true),"NO_PLACE")));
    var other=decision(scope,2,true);
    var question=obj().put("eventId",str(other,"eventId")).put("tenant",TENANT).put("sourceId","source").put("bodyHash",h(other));
    unreadable(()->replica().exchange("AUTHORIZATION",true,true,question,str(other,"eventId")));
  }

  @Test void aDefectOfThisModuleNeverRefusesAWithdrawal(){
    var api=new MappingControlApi(new MappingServiceIdentity(null,"owner","issuer","certificate",TENANT),
        mock(PeriodicReservationRepository.class),PeriodicProfile.empty(),dir.toString(),8000000,"reader-i","reader-u");
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST","/");
    for(var defect:List.of(new ClassCastException(),new NullPointerException(),new IndexOutOfBoundsException()))
      assertEquals(503,api.refused(defect,request).getStatusCode().value());
    assertEquals(403,api.refused(invalid(),request).getStatusCode().value());
  }

  @Test void anUnverifiedOrExpiredSenderCannotLeaveAnyDecision(){
    var scope=scope("source");
    var event=decision(scope,1,false);
    var bad=spoiled(event,"NEW_FIELD");
    assertThrows(SecurityException.class,()->replica().exchange("AUTHORIZATION",true,false,bad,str(bad,"eventId"),
        null,()->{throw new SecurityException();}));
    assertThrows(IllegalArgumentException.class,()->send(bad.put("producer","ONBOARDING")));
    replica().check(scope,0);
    assertTrue(log.list.isEmpty());
  }

  @Test void eachWaitNeedsItsOwnCorrectionEvenAfterRestart(){
    var first=scope("source","one");
    var second=scope("source","two");
    var a=decision(first,1,true);
    var b=decision(second,1,true);
    unreadable(()->send(spoiled(a,"NEW_FIELD")));
    unreadable(()->send(spoiled(b,"NEW_FIELD")));
    send(a);
    now=now.plusSeconds(90000);
    unreadable(()->replica().check(first,0));
    unreadable(()->replica().check(second,0));
    send(b);
    replica().check(first,0);
    replica().check(second,0);
    assertEquals(2,log.list.size());
  }

  @Test void aPreviousYesWithTheSameIdDoesNotHideANewUnreadableDelivery(){
    var scope=scope("source");
    var yes=decision(scope,1,true);
    send(yes);
    var no=yes.deepCopy().put("allowed",false);
    unreadable(()->send(spoiled(no,"NEW_FIELD")));
    unreadable(()->replica().check(scope,0));
    send(no);
    assertTrue(replica().withdrawn(scope));
    assertThrows(MappingWithdrawals.Collision.class,()->send(spoiled(yes,"NEW_FIELD")));
    assertTrue(replica().withdrawn(scope));
  }

  @Test void neitherHashAcknowledgesTheUnreadableForm(){
    var scope=scope("source");
    var right=decision(scope,1,true);
    var old=spoiled(right,"OLD_READER");
    leave(old);
    String id=str(right,"eventId");
    var question=obj().put("eventId",id).put("tenant",TENANT).put("sourceId","source");
    for(var body:List.of(old,right)){
      question.put("bodyHash",h(body));
      assertEquals("ABSENT",str(replica().exchange("AUTHORIZATION",true,true,question,id),"status"));
      unreadable(()->replica().check(scope,0));
    }
    send(right);
    assertTrue(replica().exchange("AUTHORIZATION",true,true,question,id).path("duplicate").asBoolean());
    question.put("bodyHash",h(old));
    assertEquals("ABSENT",str(replica().exchange("AUTHORIZATION",true,true,question,id),"status"));
    replica().check(scope,0);
  }

  @Test void markerWithoutDeliveryIsReportedEvenWhenTheNextReadFindsARefusal(){
    var scope=scope("source");
    send(decision(scope,1,false));
    var old=spoiled(decision(scope,2,true),"NEW_FIELD");
    leave(old);
    new LotJournal(dir,8000000).inbox(root->root.withObject("/unreadable/AUTHORIZATION")
        .putObject(str(old,"eventId")).put("since",now.toString()));
    for(int i=0;i<2;i++)assertThrows(IllegalArgumentException.class,()->replica().open(scope));
    assertEquals(1,log.list.size());
  }

  @Test void sameIdentifierCannotChangeTheBundleSequenceOrReader(){
    var scope=scope("source");
    send(decision(scope,1,true));
    var no=decision(scope,2,false);
    leave(spoiled(no,"NEW_FIELD"));
    for(var wrong:List.of(decision(scope("source","another"),2,true),decision(scope,3,true),
        decision(scope,2,true).put("scope",arr().add("MAPPING_READ").add(str(scope,"bundleRef")).add("UDP").toString()))){
      wrong.put("eventId",str(no,"eventId"));
      assertThrows(MappingWithdrawals.Collision.class,()->send(wrong));
      unreadable(()->replica().check(scope,0));
    }
    send(no);
    assertTrue(replica().withdrawn(scope));
  }

  @Test void aWithdrawalCannotBecomeAPublication(){
    var scope=scope("source");
    var yes=decision(scope,1,true).put("producer","ONBOARDING").put("operation","PUBLISH")
        .put("scope","PUBLISH:"+str(scope,"bundleRef"));
    var withdrawal=yes.deepCopy();
    withdrawal.retain("eventId","sequence","version","bundleRef","tenant","sourceId","effectiveAt");
    var id=str(yes,"eventId");
    new LotJournal(dir,8000000).inbox(root->root.withObject("/ONBOARDING").set(id,spoiled(withdrawal,"NEW_FIELD")));
    assertThrows(MappingWithdrawals.Collision.class,()->replica().exchange("ONBOARDING",true,false,yes,id));
    unreadable(()->replica().open(scope));
    replica().receive(withdrawal,id);
    assertThrows(IllegalArgumentException.class,()->replica().open(scope));
  }

  @Test void anotherIdentifierAtTheSameNumberCannotClearAPossibleRefusal(){
    var scope=scope("source");
    var no=decision(scope,1,false);
    leave(spoiled(no,"NEW_FIELD"));
    var yes=decision(scope,1,true);
    assertThrows(MappingWithdrawals.Collision.class,()->send(yes));
    unreadable(()->replica().check(scope,0));
    send(no);
    assertTrue(replica().withdrawn(scope));
  }

  /** A decision that is not the missing one does not open: the unreadable one could have been a refusal. */
  @Test void anotherDecisionOfTheSameStreamDoesNotReplaceIt(){
    var scope=scope("source");
    send(decision(scope,1,true));
    replica().check(scope,0);
    var refusal=decision(scope,2,false);
    leave(spoiled(refusal,"OLD_READER"));
    unreadable(()->replica().check(scope,0));
    send(decision(scope,3,true));
    unreadable(()->replica().check(scope,0));
    send(refusal);
    assertTrue(replica().withdrawn(scope));
    assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,()->replica().check(scope,0)).getMessage());
  }

  @Test void laterDecisionsNeverClearTheWaitEvenWithoutASequence(){
    var scope=scope("source");
    var right=decision(scope,1,true);
    leave(spoiled(right,"NO_PLACE"));
    unreadable(()->replica().check(scope,0));
    now=now.plusSeconds(90000);
    send(decision(scope,2,true));
    unreadable(()->replica().check(scope,0));
    send(right);
    replica().check(scope,0);
  }

  @Test void everyBundleWaitsUntilTheExactCorrection(){
    var one=scope("source","bundle-1");
    var two=scope("source","bundle-2");
    var right=decision(two,1,true);
    leave(spoiled(right,"NEW_FIELD"));
    send(decision(one,1,true));
    unreadable(()->replica().check(one,0));
    unreadable(()->replica().check(two,0));
    send(right);
    replica().check(one,0);
    replica().check(two,0);
  }

  @Test void withdrawalsVisitOneHundredThousandPracticesOnlyOnce(){
    var journal=new LotJournal(dir,16000000);
    journal.inbox(root->{
      var events=root.withObject("/AUTHORIZATION");
      for(int i=0;i<10000;i++){
        var no=decision(scope("source-"+i),1,false);
        events.set(str(no,"eventId"),no);
      }
      return null;
    });
    var comparisons=new java.util.concurrent.atomic.AtomicInteger();
    var practices=new AbstractList<JsonNode>(){
      public int size(){return 100000;}
      public JsonNode get(int i){
        var practice=new ObjectNode(JSON.getNodeFactory()){
          @Override public JsonNode path(String field){
            if("sourceId".equals(field) && comparisons.incrementAndGet()>100000)fail("Repeated comparison");
            return super.path(field);
          }
        };
        if(i==10000)return practice.setAll(scope("source-0","other"));
        if(i==10001)return practice.setAll(scope("source-0").put("tenant","other"));
        return practice.setAll(scope("source-"+i));
      }
    };
    var inbox=new MappingWithdrawals(journal,Clock.systemUTC(),TENANT,"reader-i","reader-u");
    var gone=inbox.withdrawn(practices);
    assertEquals(10000,gone.size());
    assertEquals(practices.size(),comparisons.get());
  }

  @Test void aReadableRefusalCountsBesideAnUnreadableDecision(){
    var scope=scope("source");
    send(decision(scope,1,true));
    leave(spoiled(decision(scope,3,true),"OLD_READER"));
    assertFalse(replica().withdrawn(scope));
    send(decision(scope,2,false));
    assertTrue(replica().withdrawn(scope));
    assertEquals(Set.of(scope),replica().withdrawn(List.of(scope,scope("other"))));
    assertThrows(IllegalArgumentException.class,()->replica().check(scope,0));
    // Nor does the readable form of the other one undo it.
    var withdrawal=obj().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT).put("sourceId","source-w")
        .put("bundleRef","bundle-source-w").put("sequence",1).put("version",UUID.randomUUID().toString()).put("effectiveAt",now.toString());
    var gone=scope("source-w");
    leave(spoiled(decision(gone,1,true),"NEW_FIELD"));
    replica().receive(withdrawal,str(withdrawal,"eventId"));
    assertTrue(replica().withdrawn(gone));
  }

  /** The same event cannot move to another source: neither opens. */
  @Test void theSameEventCannotTakeThePlaceOfOneOfAnotherSource(){
    var old=spoiled(decision(scope("source-1"),1,true),"OLD_READER");
    leave(old);
    var moved=decision(scope("source-2"),1,true).put("eventId",str(old,"eventId"));
    assertThrows(MappingWithdrawals.Collision.class,()->send(moved));
    unreadable(()->replica().check(scope("source-1"),0));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void periodicDispatchHonorsAVetoEvenDuringAWait(boolean withdrawal){
    var scope=scope("source");
    var installation=spy(CodelistV2ExchangeTest.installation(dir,TENANT));
    doReturn(true).when(installation).periodicEnabled();
    var providers=new org.springframework.beans.factory.support.StaticListableBeanFactory();
    providers.addBean("installation",installation);
    var profile=mock(PeriodicProfile.class);
    var slots=mock(PeriodicSlotRepository.class);
    var attempt=mock(PeriodicSlotRepository.Attempt.class);
    var activation=mock(PublishedActivation.class);
    when(activation.sourceId()).thenReturn("source");
    when(activation.tenantId()).thenReturn(TENANT);
    when(profile.contains(TENANT,"source")).thenReturn(true);
    when(profile.scope(activation)).thenReturn(scope);
    when(profile.matches(activation,scope)).thenReturn(true);
    when(slots.claim("worker")).thenReturn(Optional.of(attempt));
    when(slots.publication(attempt)).thenReturn(activation);
    var gateway=mock(PublicationGatewayClient.class);
    var dispatcher=new PeriodicSlotDispatcher(profile,mock(PeriodicReservationRepository.class),slots,gateway,
        providers.getBeanProvider(MappingInstallation.class));
    leave(spoiled(decision(scope,2,true),"NEW_FIELD"));
    assertTrue(dispatcher.dispatch("worker").isEmpty());
    verify(slots).failed(eq(attempt),isA(MappingWithdrawals.Unreadable.class));
    var veto=decision(scope,1,false);
    if(withdrawal){
      veto.retain("eventId","sequence","version","bundleRef","tenant","sourceId","effectiveAt");
      replica().receive(veto,str(veto,"eventId"));
    }else send(veto);
    assertTrue(dispatcher.dispatch("worker").isEmpty());
    verify(slots).failed(eq(attempt),isA(IllegalArgumentException.class));
    verifyNoInteractions(gateway);
  }

  @Test void theEvidenceOfAnotherSourceDoesNotReadIt(){
    var scope=scope("source");
    leave(spoiled(decision(scope("other"),1,true),"NO_TENANT"));
    leave(spoiled(decision(scope("other"),1,true),"NO_SOURCE"));
    var journal=new LotJournal(dir,8000000);
    String before=journal.inbox(root->PeriodicSlotDispatcher.sourceEvidence(root,scope));
    send(decision(scope,1,true));
    assertNotEquals(before,journal.inbox(root->PeriodicSlotDispatcher.sourceEvidence(root,scope)));
  }

  /** The first index of the inbox reads the controls that were there before: a damaged one stops only its source. */
  @Test void aDamagedControlDoesNotStopTheFirstIndex()throws Exception{
    var journal=new LotJournal(dir,8000000);
    var key=arr().add("V61").add(TENANT).add("source-damaged");
    journal.control(key,s->s.put("withdrawn",true));
    Files.write(dir.resolve(h(key).substring(7)+".control"),new byte[]{'{'});
    var one=scope("source-1");
    send(decision(one,1,true));
    replica().check(one,0);
    assertThrows(IllegalArgumentException.class,()->replica().check(scope("source-damaged"),0));
  }

  @Test void aCopyThatCannotBeDeletedNowDoesNotKeepTheOthers(){
    var cursors=mock(VerticalCursorRepository.class);
    var first=UUID.randomUUID();
    var second=UUID.randomUUID();
    when(cursors.withdrawnCopies()).thenReturn(List.of(first,second));
    doThrow(new org.springframework.dao.DataIntegrityViolationException("fixture")).when(cursors).withdrawCopies(first);
    new VerticalCopyCleaner(cursors).clean();
    verify(cursors).withdrawCopies(second);
    verify(cursors).expireCopies();
  }

  @ParameterizedTest @ValueSource(longs={0,-1})
  void anIntervalThatWouldStopEveryLotIsRefusedAtTheStart(long wrong){
    var installation=mock(MappingInstallation.class);
    installation.bulk=LotBulkSettings.OFF;
    for(String field:List.of("withdrawalMs","pollMs")){
      var worker=new MappingWorker(installation,null,null,false,Clock.systemUTC(),16,5000);
      org.springframework.test.util.ReflectionTestUtils.setField(worker,field,wrong);
      var refused=assertThrows(IllegalArgumentException.class,
          ()->worker.configureTasks(new org.springframework.scheduling.config.ScheduledTaskRegistrar()));
      assertTrue(refused.getMessage().contains(field.equals("pollMs")?"mapping-bundle.poll-ms":"vertical.copy.withdrawal-ms"),
          refused.getMessage());
      assertTrue(refused.getMessage().endsWith("found "+wrong));
    }
    assertTrue(assertThrows(IllegalArgumentException.class,
        ()->new MappingWorker(installation,null,null,false,Clock.systemUTC(),16,wrong)).getMessage().contains("max-work-ms"));
    assertTrue(assertThrows(IllegalArgumentException.class,
        ()->new MappingWorker(installation,null,null,false,Clock.systemUTC(),(int)wrong,5000)).getMessage().contains("max-ticks-per-poll"));
  }
}
