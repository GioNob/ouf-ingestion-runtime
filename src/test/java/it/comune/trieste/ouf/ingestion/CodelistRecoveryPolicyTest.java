package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class CodelistRecoveryPolicyTest {
  private static final Instant START=Instant.parse("2026-03-01T10:00:00Z");
  private static CodelistRecovery running(){return CodelistRecovery.ready(START).reserve(START);}
  private static CodelistRecovery probing(){
    return new CodelistRecovery(State.EXHAUSTED,128,START,START.plusSeconds(3600)).reserve(START.plusSeconds(3600));
  }
  @Test void limitsIncludeDurationAndLeaseLoss()throws Exception{
    for(var row:CodelistResolverTest.vector(17).required("restart")){
      if(!row.path("authorized").asBoolean())continue;
      long attempts=row.path("attempts").asLong();
      var restart=new CodelistRecovery(State.RUNNING,attempts,START,START);
      var now=START.plusSeconds(row.path("elapsedSeconds").asLong());
      var next=restart.reserve(now);
      boolean spent="OPEN".equals(str(row,"expected"));
      assertEquals(spent?State.EXHAUSTED:State.RUNNING,next.state());
      assertEquals(spent?attempts:attempts+1,next.attempts());
    }
    var last=new CodelistRecovery(State.WAITING,127,START,START).reserve(START);
    assertEquals(128,last.attempts());
    assertEquals(State.RUNNING,last.state());
    assertEquals(State.EXHAUSTED,last.failed(START,START).state());
    var late=START.plusSeconds(86400);
    assertEquals(State.EXHAUSTED,running().failed(late,late).state());
  }
  @Test void crashDuringProbeConsumesHourAndRetryAfterCanExtendIt(){
    var probe=probing();
    assertEquals(State.PROBING,probe.state());
    assertEquals(128,probe.attempts());
    assertEquals(START.plusSeconds(7200),probe.due());
    assertSame(probe,probe.reserve(probe.due().minusSeconds(1)));
    var second=probe.reserve(probe.due());
    assertEquals(128,second.attempts());
    var later=START.plusSeconds(18000);
    var suspended=second.failed(probe.due(),later);
    assertEquals(State.EXHAUSTED,suspended.state());
    assertSame(suspended,suspended.reserve(later.minusSeconds(1)));
    assertEquals(State.PROBING,suspended.reserve(later).state());
  }
  @Test void onlyExactSuccessRenewsAndFreshWindowIsFinite(){
    var at=START.plusSeconds(3601);
    var failed=Target.of(Operation.APPLY);
    assertThrows(IllegalArgumentException.class,()->running().renewed(at,failed,failed));
    assertThrows(IllegalArgumentException.class,()->probing().renewed(at,failed,Target.of(Operation.RECONCILE)));
    var window=probing().renewed(at,failed,failed);
    var now=at;
    assertEquals(State.READY,window.state());
    assertEquals(0,window.attempts());
    for(int i=1;i<=128;i++){
      window=window.reserve(now);
      assertEquals(State.RUNNING,window.state());
      assertEquals(i,window.attempts());
      now=now.plusSeconds(90); // Reclaim expired leases to hit 128 before the 24-hour limit.
    }
    window=window.failed(now,now);
    assertEquals(State.EXHAUSTED,window.state());
    assertEquals(128,window.reserve(window.due()).attempts());
  }
  private final CodelistRecoveryRepository db=mock(CodelistRecoveryRepository.class);
  private final CodelistRecoveryWorker.Owner owner=mock(CodelistRecoveryWorker.Owner.class);
  private final CodelistIndexCache indexes=mock(CodelistIndexCache.class);

  @org.junit.jupiter.api.BeforeEach void permit(){
    when(db.dispatch(any())).thenReturn(true);
  }

  @Test void unavailableIndexRetainsServerWait(){
    var wait=Duration.ofHours(2);
    var cause=RunCoordinator.classify(new LotRuntime.Transient(wait));
    assertEquals(AdapterSpi.ErrorClass.TRANSIENT_SOURCE,cause.errorClass());
    assertEquals(wait,cause.retryAfter());
  }

  @Test void crashOnLastAttemptNeverReplaysAndIndependentWorkContinues()throws Exception{
    var r=CodelistResolverTest.vector(13).required("request");
    var key=CodelistRecoveryWorker.key(r);
    var spent=new CodelistRecoveryRepository.Claim(str(r,"tenant"),str(r,"sourceId"),key,129,r,null,null,
        probing(),Target.of(Operation.READ));
    ObjectNode another=r.deepCopy();
    another.put("tenant","independent");
    var other=new CodelistRecoveryRepository.Claim("independent",str(r,"sourceId"),key,1,another,null,null,running(),null);
    when(db.claim("RECOVERY")).thenReturn(Optional.of(spent),Optional.of(other));
    when(owner.status(another,1)).thenReturn("DELETED");
    new CodelistRecoveryWorker(db,indexes,owner).tick();
    new CodelistRecoveryWorker(db,indexes,owner).tick();
    verify(db).finish(eq(other),any());
    verify(owner).probe(spent);
    verify(db).pause(eq(spent),any());
    verify(owner,never()).authorizedRead(any(),anyLong());
    verify(owner,never()).apply(any(),any(),anyLong());
  }

  @Test void udpChangeCannotHealSemantic()throws Exception{
    var r=CodelistResolverTest.vector(13).required("request");
    var spent=new CodelistRecoveryRepository.Claim(str(r,"tenant"),str(r,"sourceId"),
        CodelistRecoveryWorker.key(r),128,r,null,null,probing(),Target.of(Operation.MANIFEST));
    when(owner.status(r,128)).thenReturn("CURRENT");
    when(indexes.probe(spent)).thenReturn(Optional.of(Target.of(Operation.STATUS)),
        Optional.of(Target.of(Operation.PAGE)),Optional.of(spent.target()));
    new CodelistRecoveryWorker(db,indexes,owner).run(spent);
    new CodelistRecoveryWorker(db,indexes,owner).run(spent);
    verify(db,never()).resume(any(),any());
    verify(db,times(2)).pause(eq(spent),any());
    new CodelistRecoveryWorker(db,indexes,owner).run(spent);
    verify(db).resume(spent,spent.target());
    verify(owner).status(r,128);
    verifyNoMoreInteractions(owner);
  }

  @Test void negativeProbeDoesNotReadPageAndPositiveReopensWithoutReading()throws Exception{
    var source=mock(CodelistPrepublicationReader.Source.class);
    var m=obj().put("tenant","t").put("sourceId","s").put("basis","FIRST_API_LOT")
        .put("expiresAt",Instant.now().plusSeconds(120).toString());
    var spent=new CodelistRecoveryRepository.Claim("t","s","k",129,m,null,null,probing(),Target.of(Operation.SNAPSHOT));
    when(source.probe(spent)).thenReturn(Optional.empty(),Optional.of(spent.target()));
    var reader=new CodelistPrepublicationReader(db,source);
    reader.read(spent);
    verify(db,never()).resume(any(),any());
    verify(db).pause(eq(spent),any());
    reader.read(spent);
    verify(db).resume(eq(spent),any());
    verify(source,never()).authorizedSnapshot(any(),any(),anyLong());
    verify(source,never()).authorized(any());
  }

  @Test void probeRequiresSameOperationAndCursorAndRejectsChangeAlone(){
    var pin=obj().put("cursor","page-7");
    var target=new Target(Operation.SNAPSHOT,pin);
    var reply=obj().put("dependency","SOURCE").put("operation","SNAPSHOT").put("status","CURRENT")
        .put("healthy",true);
    reply.set("pin",pin);
    assertEquals(Optional.of(target),CodelistGateway.evidence(target,reply));
    assertTrue(CodelistGateway.evidence(target,reply.deepCopy().put("operation","MANDATE")).isEmpty());
    assertTrue(CodelistGateway.evidence(target,reply.deepCopy().put("dependency","UDP")).isEmpty());
    assertTrue(CodelistGateway.evidence(target,reply.deepCopy().set("pin",obj().putNull("cursor"))).isEmpty());
    assertTrue(CodelistGateway.evidence(target,obj().put("changeRef","different")).isEmpty());
  }

  @Test void revokedMandateDuringSuspensionClosesWithoutReading(){
    var source=mock(CodelistPrepublicationReader.Source.class);
    var m=obj().put("tenant","t").put("sourceId","s").put("basis","FIRST_API_LOT")
        .put("expiresAt",Instant.now().plusSeconds(120).toString());
    var target=Target.of(Operation.MANDATE);
    var claim=new CodelistRecoveryRepository.Claim("t","s","k",129,m,null,null,probing(),target);
    var reply=obj().put("dependency","SOURCE").put("operation","MANDATE").put("status","REVOKED");
    reply.set("pin",target.pin());
    when(source.probe(claim)).thenAnswer(i->CodelistGateway.evidence(target,reply));
    new CodelistPrepublicationReader(db,source).read(claim);
    verify(db).finish(claim,obj().put("status","REVOKED"));
    verify(db,never()).resume(any(),any());
    verify(source,never()).authorizedSnapshot(any(),any(),anyLong());
  }

  @Test void semanticProbeFetchesOnlyFailedOrdinalAndChecksDigest()throws Exception{
    var v=CodelistResolverTest.vector(13);
    var pin=v.at("/published/rule/vocabulary");
    var items=arr().add(v.at("/index/concepts/0"));
    var db=mock(org.springframework.jdbc.core.JdbcTemplate.class);
    var client=spy(new CodelistSemanticClient(db,"tenant","",""));
    var resource=obj().put("indexRef",str(pin,"indexRef")).put("indexHash",str(pin,"indexHash"))
        .put("ordinal",7).put("count",items.size()).put("digest",h(items));
    var target=new Target(Operation.PAGE,resource);
    var claim=new CodelistRecoveryRepository.Claim("tenant","s","k",2,v.required("request"),null,null,probing(),target);
    doReturn(obj().set("concepts",items),obj().set("concepts",arr().add(obj()))).when(client).post(any(),eq(claim));
    assertTrue(client.probe(claim));
    assertThrows(IllegalArgumentException.class,()->client.probe(claim));
    verify(client,times(2)).post(argThat(p->p.path("ordinal").asInt()==7
        && p.required("indexRef").equals(pin.required("indexRef")) && p.required("indexHash").equals(pin.required("indexHash"))),eq(claim));
    verify(client,times(2)).post(any(),eq(claim));
    verifyNoInteractions(db);
  }

  @Test void terminalVerdictWithAmbiguousEffectRequiresReceipt()throws Exception{
    var v=CodelistResolverTest.vector(13);
    var r=v.required("request");
    var prepared=v.required("completion");
    var target=Target.of(Operation.APPLY);
    var claim=new CodelistRecoveryRepository.Claim(str(r,"tenant"),str(r,"sourceId"),
        CodelistRecoveryWorker.key(r),129,r,null,prepared,probing(),target);
    var reply=obj().put("dependency","UDP").put("operation","APPLY").put("status","REVOKED");
    reply.set("pin",target.pin());
    when(owner.probe(claim)).thenAnswer(i->CodelistGateway.evidence(target,reply));
    var worker=new CodelistRecoveryWorker(db,indexes,owner);
    worker.run(claim);
    verify(db).pause(eq(claim),any());
    verify(db,never()).finish(any(),any());
    reply.put("effect","APPLIED").set("receipt",prepared);
    worker.run(claim);
    verify(db).finish(claim,prepared);
    verify(owner,never()).apply(any(),any(),anyLong());
  }

  @Test void failedSemanticFetchRecordsExactPageBeforeIo()throws Exception{
    var v=CodelistResolverTest.vector(13);
    var index=v.required("index");
    var pin=v.at("/published/rule/vocabulary");
    var manifest=without(index,"concepts").put("indexHash",h(index)).put("order","IRI_UTF16");
    var items=index.required("concepts");
    manifest.putArray("pages").addObject().put("ordinal",0).put("hash",h(items)).put("count",items.size());
    var client=spy(new CodelistSemanticClient(mock(org.springframework.jdbc.core.JdbcTemplate.class),"t","",""));
    var routes=new ArrayList<Target>();
    doReturn(manifest).doAnswer(invocation->{
      assertEquals(Operation.PAGE,routes.getLast().operation());
      throw new LotRuntime.Transient(Duration.ofHours(2));
    }).when(client).post(any());
    var failure=assertThrows(LotRuntime.Transient.class,()->client.read("t","src",pin,routes::add));
    assertEquals(Duration.ofHours(2),failure.after);
    assertEquals(List.of(Operation.MANIFEST,Operation.PAGE_LOOKUP,Operation.PAGE),
        routes.stream().map(Target::operation).toList());
    var saved=routes.getLast().pin();
    assertEquals(h(items),str(saved,"digest"));
    assertEquals(0,saved.required("ordinal").asInt());
    assertEquals(pin.required("indexHash"),saved.required("indexHash"));
  }
}
