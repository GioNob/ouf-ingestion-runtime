package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static it.comune.trieste.ouf.ingestion.CodelistRecovery.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class CodelistRecoveryRegressionTest {
  private final Instant start=Instant.parse("2099-01-01T00:00:00Z");
  private final AtomicReference<Instant> clock=new AtomicReference<>(start);
  private final AtomicBoolean sent=new AtomicBoolean();
  private final List<String> writes=new ArrayList<>();
  private final JdbcTemplate jdbc=mock(JdbcTemplate.class,call->{
    String sql=call.getArgument(0);
    return switch(call.getMethod().getName()){
      case "queryForObject" -> sql.contains("clock_timestamp()") ? Timestamp.from(clock.get()) : true;
      case "query" -> List.of(canonical(obj().put("different",true)));
      case "update" -> {
        writes.add(sql);
        if(sql.contains("codelist_probe") && sent.getAndSet(true))yield 0;
        yield 1;
      }
      default -> RETURNS_DEFAULTS.answer(call);
    };
  });
  private final CodelistRecoveryRepository db=spy(new CodelistRecoveryRepository(jdbc,null,5));
  private CodelistRecoveryRepository.Claim probe(String key,Target target){
    var request=obj().put("tenant","t").put("sourceId","s").put("basis","FIRST_API_LOT")
        .put("expiresAt",start.plusSeconds(1).toString());
    return new CodelistRecoveryRepository.Claim("t","s",key,2,request,null,null,
        new CodelistRecovery(State.PROBING,128,start,start.plusSeconds(3600)),target);
  }

  @Test void routesRenewLeaseOver4096WarmPages(){
    var c=new CodelistRecoveryRepository.Claim("t","s","a",1,obj(),null,null,
        CodelistRecovery.ready(start).reserve(start),null);
    long lease=90000;
    for(int page=0;page<4096;page++){
      long elapsed=24L*page;
      assertTrue(elapsed<lease,"expired at page "+page);
      db.route(c,new Target(Operation.PAGE_LOOKUP,obj().put("digest","p"+page)));
      if(writes.getLast().split("where")[0].contains("lease_until"))lease=elapsed+90000;
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"warm","missing","truncated","wrongDigest","badOrigin"})
  void restartContinuesAt3750AndRehydratesPrefixInBatches(String scenario) throws Exception {
    var index=obj().put("schemeIri","urn:test").put("edition","1").put("revisionId","r");
    var concepts=index.putArray("concepts");
    var pages=arr();
    var rows=new HashMap<String,JsonNode>();
    long bytes=0;
    for(int i=0;i<4096;i++){
      var item=obj().put("iri","urn:test:"+i);
      concepts.add(item);
      var items=arr().add(item);
      String digest=h(items);
      rows.put(digest,items);
      pages.addObject().put("ordinal",i).put("hash",digest).put("count",1);
      if(i<3750)bytes+=canonical(items).length;
    }
    String snapshot=h(index);
    index.put("indexRef","idx").put("conceptCount",4096).put("complete",true);
    var pin=obj().put("indexRef","idx").put("indexHash",h(index)).put("snapshotHash",snapshot);
    var manifest=without(index,"concepts").put("indexHash",h(index)).put("order","IRI_UTF16");
    manifest.set("pages",pages);
    var progress=mock(CodelistSemanticClient.Progress.class);
    when(progress.saved()).thenReturn(obj().put("next",3750).put("bytes",bytes).set("manifest",manifest));
    var lookups=new ArrayList<String>();
    var batches=new AtomicInteger();
    String key=str(pages.get(100),"hash");
    var original=rows.get(key);
    var rs=mock(java.sql.ResultSet.class);
    when(rs.getString(1)).thenReturn(key);
    when(rs.getBytes(2)).thenReturn(scenario.equals("truncated")?new byte[]{'['}:canonical(rows.get(str(pages.get(101),"hash"))));
    var stored=new ArrayList<JsonNode>();
    var staging=mock(JdbcTemplate.class,call->{
      if(call.getMethod().getName().equals("update")){
        assertEquals(key,call.getArgument(3,String.class));
        stored.add(parse(call.getArgument(4,byte[].class)));
        return 1;
      }
      assertEquals("query",call.getMethod().getName());
      String param=call.getArgument(4);
      if(param.startsWith("[")){
        batches.incrementAndGet();
        var values=new ArrayList<Map.Entry<String,JsonNode>>();
        for(var page:JSON.readTree(param)){
          String digest=str(page,"hash");
          if(key.equals(digest) && !scenario.equals("warm")){
            if(scenario.equals("truncated") || scenario.equals("wrongDigest")){
              org.springframework.jdbc.core.RowMapper<Map.Entry<String,JsonNode>> mapper=call.getArgument(1);
              values.add(mapper.mapRow(rs,0));
            }
          }else values.add(Map.entry(digest,rows.get(digest)));
        }
        return values;
      }
      lookups.add(param);
      return List.of(rows.get(param));
    });
    var client=spy(new CodelistSemanticClient(staging,"t","",""));
    var response=obj().set("concepts",scenario.equals("badOrigin")?arr():original);
    doReturn(response).when(client).post(any());
    if(scenario.equals("badOrigin")){
      var error=assertThrows(IllegalArgumentException.class,()->client.read("t","s",pin,progress));
      assertTrue(LotFailure.of(error).definitive());
      verify(client).post(argThat(body->body.required("ordinal").asInt()==100));
      assertTrue(stored.isEmpty());
      return;
    }
    assertEquals(index,client.read("t","s",pin,progress));
    assertEquals(str(pages.get(3750),"hash"),lookups.getFirst());
    assertEquals(346,lookups.size());
    assertEquals(118,batches.get());
    verify(progress).save(eq(manifest),eq(4096),anyLong());
    verify(progress,times(346)).save(any(),anyInt(),anyLong());
    if(scenario.equals("warm"))verify(client,never()).post(any());
    else {
      verify(client).post(argThat(body->body.required("ordinal").asInt()==100));
      assertEquals(List.of(original),stored);
    }
  }

  @Test void staleLeaseCannotCloseOrRenew(){
    var claim=probe("a",Target.of(Operation.MANDATE));
    var lost=new CodelistRecoveryRepository.LostLease();
    assertFalse(LotFailure.of(lost).definitive());
    db.pause(claim,lost);
    assertTrue(writes.isEmpty());
    sent.set(true);
    CodelistRecovery.probe(db,claim,()->fail("expired probe"));
    verify(db,never()).resume(any(),any());
    verify(db,never()).finish(any(),any());
  }

  @Test void expirationBetweenAuthorizationAndSendIsRetryable(){
    var claim=probe("a",Target.of(Operation.MANDATE));
    assertTrue(db.dispatch(claim));
    var failure=assertThrows(CodelistRecoveryRepository.LostLease.class,
        ()->CodelistRecoveryRepository.beforeSend(jdbc,claim));
    assertFalse(LotFailure.of(failure).definitive());
    db.pause(claim,failure);
    assertTrue(writes.stream().noneMatch(sql->sql.contains("finished_at")));
  }

  @Test void secondOccurrenceWithoutSharedPermitNeverSends(){
    var calls=new AtomicInteger();
    doNothing().when(db).pause(any(),any());
    for(String key:List.of("a","b")){
      var claim=probe(key,Target.of(Operation.MANIFEST));
      CodelistRecovery.probe(db,claim,()->{calls.incrementAndGet();return Optional.empty();});
    }
    assertEquals(1,calls.get());
  }

  @Test void differentContentIsTerminalEvenOnLastAttempt(){
    var c=new CodelistRecoveryRepository.Claim("t","s","a",1,obj(),null,null,
        new CodelistRecovery(State.RUNNING,128,start,start),Target.of(Operation.INDEX));
    db.pause(c,invalid());
    assertTrue(writes.getLast().contains("finished_at"));
  }

  @Test void availabilityAloneCannotProveDigest(){
    var claim=probe("a",new Target(Operation.INDEX,obj().put("digest",h(obj()))));
    var cache=new CodelistIndexCache(jdbc,true);
    assertThrows(IllegalArgumentException.class,()->cache.probe(claim));
  }

  @Test void positiveIndexProbeWithRevokedAuthorityCannotResume()throws Exception{
    var request=CodelistResolverTest.vector(13).required("request");
    var target=Target.of(Operation.INDEX);
    var c=new CodelistRecoveryRepository.Claim(str(request,"tenant"),str(request,"sourceId"),
        CodelistRecoveryWorker.key(request),3,request,null,null,probe("a",target).window(),target);
    var repo=mock(CodelistRecoveryRepository.class);
    var owner=mock(CodelistRecoveryWorker.Owner.class);
    var cache=mock(CodelistIndexCache.class);
    when(repo.dispatch(c)).thenReturn(true);
    when(cache.probe(c)).thenReturn(Optional.of(target));
    when(owner.status(request,3)).thenReturn("REVOKED");
    new CodelistRecoveryWorker(repo,cache,owner).run(c);
    verify(repo).finish(eq(c),argThat(r->"REVOKED".equals(r.path("result").textValue())));
    verify(repo,never()).resume(any(),any());
  }

  @Test void mandateExpiresDuringSuccessfulProbe(){
    var claim=probe("a",Target.of(Operation.MANDATE));
    doNothing().when(db).resume(any(),any());
    var source=mock(CodelistPrepublicationReader.Source.class);
    when(source.probe(claim)).thenAnswer(i->{
      clock.set(start.plusSeconds(2));
      return Optional.of(claim.target());
    });
    new CodelistPrepublicationReader(db,source).read(claim);
    verify(source).probe(claim);
    verify(db,never()).resume(any(),any());
    verify(db).finish(claim,obj().put("status","REVOKED"));
  }
}
