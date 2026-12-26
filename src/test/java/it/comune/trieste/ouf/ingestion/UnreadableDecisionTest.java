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

  /** The owner may write it again with another identifier, and may ask first what has arrived. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void theRightDecisionMayComeWithAnotherIdentifier(boolean same){
    var scope=scope("source");
    var old=spoiled(decision(scope,1,true),"OLD_READER");
    leave(old);
    unreadable(()->replica().check(scope,0));
    var right=decision(scope,1,true);
    if(same)right.put("eventId",str(old,"eventId"));
    var question=obj().put("eventId",str(right,"eventId")).put("tenant",TENANT).put("sourceId","source").put("bodyHash",h(right));
    assertEquals("ABSENT",str(replica().exchange("AUTHORIZATION",true,true,question,str(right,"eventId")),"status"));
    unreadable(()->replica().check(scope,0));
    send(right);
    assertTrue(replica().exchange("AUTHORIZATION",true,true,question,str(right,"eventId")).path("duplicate").asBoolean());
    replica().check(scope,0);
    assertEquals(1,log.list.size());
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

  /** What it concerned cannot be read at all: only a decision taken after it was found is surely a later one. */
  @Test void withoutAPlaceOnlyALaterDecisionOpens(){
    var scope=scope("source");
    leave(spoiled(decision(scope,1,false),"NO_PLACE"));
    var before=decision(scope,1,true);
    now=now.plusSeconds(5);
    unreadable(()->replica().check(scope,0));
    send(before);
    unreadable(()->replica().check(scope,0));
    now=now.plusSeconds(5);
    send(decision(scope,2,true));
    replica().check(scope,0);
  }

  @Test void theWholeSourceWaitsForOneReadableDecisionAndARefusalIsNotOne(){
    var one=scope("source","bundle-1");
    var two=scope("source","bundle-2");
    var three=scope("source","bundle-3");
    send(decision(one,1,true));
    send(decision(two,1,true));
    leave(spoiled(decision(two,2,true),"NEW_FIELD"));
    unreadable(()->replica().check(one,0));
    unreadable(()->replica().check(two,0));
    send(decision(three,1,false));
    unreadable(()->replica().check(one,0));
    send(decision(one,2,true));
    replica().check(one,0);
    unreadable(()->replica().check(two,0)); // Its own decision is still missing.
    // Nor does the gap it leaves in its stream stop the others.
    send(decision(two,3,true));
    replica().check(one,0);
    unreadable(()->replica().check(two,0));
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
