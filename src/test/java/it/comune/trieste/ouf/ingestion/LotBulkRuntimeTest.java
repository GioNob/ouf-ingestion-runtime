package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.EOFException;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.test.util.ReflectionTestUtils;

/** A whole lot in groups through the real worker, disk and client. The receiver applies the rules of ouf.lot-bulk.v1. */
class LotBulkRuntimeTest {
  private static final String ORIGINALS="/api/internal/v1/lake/originals/",MANIFEST="/api/internal/v1/udp/lot-manifests",
      GROUP="/api/internal/v1/udp/lot-handoff-groups";
  static final int NODES=3;
  @TempDir Path dir;

  static LotBulkSettings settings(int elements){
    return new LotBulkSettings(true,1_000_000,10_485_760,elements,2_097_152,4,4,2,2_097_152,67_108_864,40);
  }

  /** The approved V1 file with other linked objects: an element for the record and one for each of them. */
  static CsvDispatchTest file(Path dir,int rows,LotBulkSettings settings)throws Exception{return file(dir,rows,settings,Shape.PLAIN);}
  /** @param unnamed the row without its key, or -1
   *  @param misread the row that Onboarding read in another way, or -1
   *  @param unique how many columns, from the first, have a different value in every row */
  record Shape(int unnamed,int misread,int unique){
    static final Shape PLAIN=new Shape(-1,-1,1);
    static Shape unique(int columns){return new Shape(-1,-1,columns);}
  }
  static CsvDispatchTest file(Path dir,int rows,LotBulkSettings settings,Shape shape)throws Exception{
    return file(dir,rows,settings,shape,i->null);
  }
  static CsvDispatchTest file(Path dir,int rows,LotBulkSettings settings,Shape shape,IntFunction<String> code)throws Exception{
    var c=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector("V1").required("revision2"));
    var publication=c.withObject("/publication");
    var model=c.withObject("/evidence/model");
    var title=(ObjectNode)model.at("/plan/leaves/1");
    var materialized=publication.withArray("/extractionProfile/runtime/udp/materialization/properties");
    var refs=new TreeSet<String>();
    publication.required("semanticRefs").forEach(r->refs.add(r.textValue()));
    for(int n=1;n<=NODES;n++){
      String node="luogo"+n,property="urn:fixture:prisma:nome"+n,column="nome"+n;
      var place=obj().put("id",node).put("parent","record").put("portion","").put("reason","Oggetto collegato.");
      place.putArray("evidenceRefs").add("file");
      place.putArray("path").addObject().put("classIri","urn:fixture:prisma:Luogo").put("direction","FORWARD")
          .put("optionalKey",false).put("propertyIri","urn:fixture:"+node).putArray("key");
      model.withArray("/plan/nodes").add(place);
      c.withArray("/mapping/nodes").add(place);
      c.withArray("/mapping/projections").addObject().put("classIri","urn:fixture:prisma:Luogo").put("node",node)
          .put("onNoMatch","NONE").put("resolutionStrategy","OCCURRENCE").put("step",1)
          .put("typeCode",str(c.at("/mapping/scope"),"typeCode")+"_"+n);
      var leaf=title.deepCopy().put("field",column).put("dataAccessLabel","RESTRICTED").put("accessReason","Riservata per difetto.");
      leaf.withObject("/target").put("node",node).put("propertyIri",property);
      model.withArray("/plan/leaves").add(leaf);
      publication.withArray("dataAccessPolicies").addObject().put("label","RESTRICTED").put("scope","PROPERTY").put("target",property);
      publication.withArray("dataAccessPolicies").addObject().put("label","RESTRICTED").put("scope","RELATIONSHIP").put("target","urn:fixture:"+node);
      materialized.add(((ObjectNode)materialized.get(0)).deepCopy().put("accessLabel","RESTRICTED")
          .put("propertyIri",property).put("sourceField",property));
      publication.withArray("/semanticMapping/propertyMappings").addObject().put("sourceField",column)
          .put("targetPropertyIri",property).put("transform","IDENTITY");
      ((ArrayNode)publication.at("/extractionProfile/projection").elements().next()).add(column);
      refs.addAll(List.of(property+"@1","urn:fixture:"+node+"@1","urn:fixture:prisma:Luogo@1"));
      model.withArray("/source/projection/header").add(column);
      for(String k:List.of("/source/projection/columns","/source/observed/columns"))
        model.withObject(k).set(column,model.at(k+"/titolo").deepCopy());
      model.withObject("/source/projection/columns/"+column).put("description",column);
    }
    var schema=obj().put("schemaVersion",model.at("/source/schemaVersion").textValue());
    schema.set("projection",model.at("/source/projection"));
    model.withObject("/source").put("schemaHash",h(schema));
    c.withObject("/mapping/source").put("schemaHash",h(schema));
    var classes=publication.withObject("/semanticMapping").putArray("targetClasses");
    classes.addObject().put("classIri","urn:fixture:prisma:Luogo");
    classes.addObject().put("classIri","urn:fixture:prisma:Modulo");
    var bindings=publication.withArray("semanticReferenceBindings");
    var binding=(ObjectNode)bindings.get(0).deepCopy();
    bindings.removeAll();
    for(String ref:refs)bindings.add(binding.deepCopy().put("semanticId",ref.substring(0,ref.length()-2))
        .put("revisionId",UUID.nameUUIDFromBytes(ref.getBytes(StandardCharsets.UTF_8)).toString()));
    for(var k:List.of(publication,publication.withObject("/semanticMapping"))){
      var list=k.putArray("semanticRefs");
      refs.forEach(list::add);
    }

    String header="id_sede;titolo;nome1;nome2;nome3\n";
    var input=new StringBuilder(header);
    var hashes=arr();
    var groups=arr();
    for(int i=0;i<rows;i++){
      String label=code.apply(i);
      int value="!IDENTICAL_COPY".equals(label)?1:i;
      String id="!KEY_REPEATED".equals(label)?"collision":"S"+value;
      var row=obj().put("id_sede",i==shape.unnamed?"":id).put("titolo","Modulo "+(shape.unique>1?value:value%1000));
      for(int n=1;n<=NODES;n++)row.put("nome"+n,"Luogo "+(shape.unique>n+1?value:value%(100*n)));
      if("!KEY_MISSING".equals(label) && i!=shape.unnamed)row.put("id_sede","x".repeat(1_000_001));
      if("oversized".equals(label)){
        label=null;
        row.put("titolo","x".repeat(1_000_001));
      }
      if("!COLUMN_COUNT".equals(label) || "!HEADER_REPEATED".equals(label)){
        input.append("!COLUMN_COUNT".equals(label)?"short\n":header);
        for(String field:row.properties().stream().map(Map.Entry::getKey).toList())row.putNull(field);
      }else input.append(String.join(";",row.valueStream().map(JsonNode::textValue).toList())).append('\n');
      if(i==shape.unnamed)row.putNull("id_sede");
      for(var entry:row.properties())if(entry.getValue().isTextual() && entry.getValue().textValue().length()>1_000_000)
        row.putObject(entry.getKey()).put("cellType","OVERSIZED_TEXT");
      hashes.add(i==shape.misread?h(obj()):h(row));
      groups.add(label==null?"all":label);
    }
    byte[] bytes=input.toString().getBytes(StandardCharsets.UTF_8);
    String hash=digest(bytes);
    model.withObject("/source/observed").put("fileHash",hash).put("rowCount",rows);
    ((ObjectNode)model.at("/evidence/0")).put("detail",hash);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    var runtime=c.withObject("/publication/extractionProfile/runtime").put("contentHash",hash);
    runtime.withObject("/execution").put("expectedSize",bytes.length).put("maxRows",Math.max(10_000,rows));
    var asset=c.withObject("/asset").put("fileHash",hash);
    asset.set("rowHashes",hashes);
    asset.set("rowGroups",groups);
    CsvColumnAccessTest.bind(c);
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.localKeyEnabled=true;
    csv.bulk=settings;
    csv.setupCandidate(c,bytes);
    ReflectionTestUtils.setField(csv.execution,"pacing",
        new GatewayPacing(k->k.endsWith("-per-minute")?"1000000":null,()->0L,delay->fail("Unexpected wait "+delay)));
    return csv;
  }

  /** What Onboarding and UDP keep, and the answers that the contract gives them. */
  static final class Services extends CsvDispatchTest.Lifecycle {
    final CsvDispatchTest csv;
    final List<String> calls=Collections.synchronizedList(new ArrayList<>());
    final Map<String,String> bodies=new ConcurrentHashMap<>();
    final Set<String> received=ConcurrentHashMap.newKeySet();
    final Map<Long,List<JsonNode>> elements=new ConcurrentSkipListMap<>();
    boolean keep=true;
    /** For the measures: the outcome is not kept whole, and the time of this receiver is counted apart. */
    boolean light;
    long nanos,outcomeBytes;
    String original,reference;
    byte[] file;
    JsonNode manifest;
    int count;
    /** Answers in place of the service. Null lets it answer. */
    Function<String,Reply> before=call->null;
    /** Runs once the effect is recorded. True loses the answer. */
    Predicate<String> after=call->false;
    Function<JsonNode,Reply> refuse=group->null;
    int reject=-1,rejectFirst;
    boolean delayPromotion;
    String incomplete;
    final Set<String> quarantined=new HashSet<>();
    CompletableFuture<Void> pendingRevocation;
    record Reply(int status,String code,Map<String,List<String>> headers){
      Reply(int status,String code){this(status,code,Map.of());}
    }
    Services(CsvDispatchTest csv){
      csv.super();
      this.csv=csv;
      rereads=true;
      csv.lifecycle=this;
    }
    private static String name(String route){
      return switch(route){
        case MANIFEST -> "manifest";
        case GROUP -> "group";
        case LotRuntime.UDP -> "udp";
        case LotRuntime.ONBOARDING -> "onboarding";
        default -> route.startsWith(ORIGINALS)?"original":fail("Unexpected route "+route);
      };
    }
    @Override synchronized ObjectNode decision(ObjectNode answer){
      if(unavailable)throw new RuntimePorts.GatewayFailure("HTTP_503",AdapterSpi.ErrorClass.TRANSIENT_SOURCE,Duration.ofSeconds(180));
      return answer.put("allowed",!str(answer,"producer").equals(veto));
    }
    @Override synchronized CompletableFuture<HttpResponse<byte[]>> receive(HttpRequest request){
      long started=System.nanoTime();
      try{return answered(request);}
      finally{nanos+=System.nanoTime()-started;}
    }
    private CompletableFuture<HttpResponse<byte[]>> answered(HttpRequest request){
      csv.fresh.clear();
      // The mock remembers its calls, and every call has the body of its request.
      if(light)clearInvocations(csv.http);
      String route=request.uri().getPath(),call=name(route);
      byte[] body=CsvDispatchTest.requestBody(request);
      Function<String,String> header=k->request.headers().firstValue(k).orElse(null);
      String key=header.apply("Idempotency-Key");
      calls.add(call);
      assertTrue(header.apply("Authorization").startsWith("Bearer "));
      var forced=before.apply(call);
      if(forced!=null)return answer(forced.status,forced.code==null?"<html>".getBytes():canonical(obj().put("code",forced.code)),forced.headers);
      // The same key always carries the same bytes.
      String hash=digest(body),known=bodies.putIfAbsent(key,hash);
      assertTrue(known==null || known.equals(hash),"other content for "+key);
      boolean bulk=!Set.of("udp","onboarding").contains(call);
      if(bulk){
        assertEquals(hash,header.apply("X-OUF-Content-Hash"));
        assertEquals(str(csv.owners.grant.required("lot"),"ingestionRunId"),header.apply("X-OUF-Run-Id"));
      }
      ObjectNode ack;
      try{
        ack=switch(call){
          case "original" -> original(request,body,hash);
          case "manifest" -> manifest(parse(body),hash);
          case "group" -> group(parse(body));
          default -> {
            outcomeBytes=body.length;
            var doc=(ObjectNode)parse(body);
            if(!light)assertEquals(h(without(doc,"outcomeHash")),key);
            else doc.remove("measures");
            yield outcome(call,doc,key);
          }
        };
      }catch(Refusal refused){return answer(refused.status,refused.getMessage()==null?new byte[0]:canonical(obj().put("code",refused.getMessage())),Map.of());}
      ack.put("duplicate",known!=null);
      if(call.equals(incomplete))ack.remove("duplicate");
      if(after.test(call))return CompletableFuture.failedFuture(new EOFException());
      return answer(200,canonical(ack),Map.of());
    }
    private static final class Refusal extends RuntimeException {
      final int status;
      Refusal(int status,String code){super(code);this.status=status;}
    }
    private ObjectNode original(HttpRequest request,byte[] body,String hash){
      assertEquals("PUT",request.method());
      assertEquals("text/csv",request.headers().firstValue("X-OUF-Media-Type").orElseThrow());
      file=body;
      original=hash;
      reference="lake://"+UUID.nameUUIDFromBytes(hash.getBytes());
      return obj().put("objectRef",reference).put("part",1).put("contentHash",hash).put("bytes",body.length).put("durable",true);
    }
    private ObjectNode outcome(String call,JsonNode doc,String key){
      assertEquals(key,str(doc,"outcomeHash"));
      if(outcome==null)outcome=doc;
      assertEquals(outcome,doc);
      if("onboarding".equals(call))promoting=true;
      return obj().put("receiptRef","ack:"+call).put("outcomeHash",key);
    }
    private ObjectNode manifest(JsonNode m,String hash){
      if(outcome==null || !promoting)throw new Refusal(409,"UDP_LOT_OUTCOME_REQUIRED");
      if(original==null)throw new Refusal(409,"UDP_LOT_ORIGINAL_REQUIRED");
      if(promoted!=null && !m.equals(manifest))throw new Refusal(409,"UDP_LOT_CLOSED");
      CONTRACTS.validate("/contracts/ouf.lot-bulk.v1/ouf.lot-manifest.v1.schema.json",m);
      assertEquals(reference,m.at("/originals/0/ref").textValue());
      assertEquals(outcome.path("outcomeHash"),m.path("outcomeHash"));
      long total=0;
      for(var g:m.required("groups"))total+=g.required("elements").longValue();
      assertEquals(outcome.path("handoffCount").longValue(),total);
      manifest=m;
      return obj().put("manifestHash",hash).put("declared",total).put("received",count);
    }
    private ObjectNode group(JsonNode g){
      var refusal=refuse.apply(g);
      if(refusal!=null)throw new Refusal(refusal.status,refusal.code);
      String hash=str(g,"itemsHash");
      var ack=obj().put("receiptRef",UUID.nameUUIDFromBytes(hash.getBytes()).toString()).put("itemsHash",hash);
      var rejected=ack.putArray("rejected");
      var ids=new HashSet<String>();
      for(var e:g.required("elements"))if(rejected.size()<rejectFirst || e.required("row").intValue()==reject && rejected.isEmpty()){
        String handoff=str(e.required("item"),"handoffId");
        ids.add(handoff);
        rejected.addObject().put("handoffId",handoff).put("row",e.required("row").intValue()).put("code","UDP_ELEMENT_INVALID");
      }
      ack.put("received",g.required("elements").size()-rejected.size());
      if(!rejected.isEmpty())ack.put("rejectionPolicy","ouf.lot-quarantine.v1");
      if(!received.contains(hash)){
        if(promoted!=null)throw new Refusal(409,"UDP_LOT_CLOSED");
        if(manifest==null)throw new Refusal(409,"UDP_LOT_MANIFEST_REQUIRED");
        var declared=manifest.required("groups").valueStream().filter(d->hash.equals(str(d,"itemsHash"))).findFirst()
            .orElseThrow(()->new Refusal(409,"UDP_LOT_GROUP_UNKNOWN"));
        var items=new TreeMap<String,JsonNode>();
        for(var e:g.required("elements")){
          items.put(str(e.required("item"),"handoffId"),e.required("item"));
          if(!keep || ids.contains(str(e.required("item"),"handoffId")))continue;
          // As UDP does: the announcement, the element and the original give the payload of the single delivery.
          var payload=obj();
          payload.setAll((ObjectNode)manifest.required("common"));
          payload.setAll((ObjectNode)e.required("payload"));
          payload.put("rawObjectRef",reference);
          assertEquals(h(payload),e.at("/item/payloadHash").textValue());
          elements.computeIfAbsent(e.required("row").longValue(),r->new ArrayList<>()).add(payload);
        }
        assertEquals(declared.required("elements").intValue(),items.size());
        assertEquals(hash,h(JSON.valueToTree(items.values())));
        received.add(hash);
        quarantined.addAll(ids);
        count+=items.size()-ids.size();
        if(!delayPromotion && count+quarantined.size()==outcome.path("handoffCount").intValue()){
          promoted=PeriodicAssent.result(outcome.required("lot"),str(outcome,"outcomeHash"));
          promotions++;
        }
      }
      return ack;
    }
    @SuppressWarnings("unchecked")
    private CompletableFuture<HttpResponse<byte[]>> answer(int status,byte[] body,Map<String,List<String>> headers){
      var response=(HttpResponse<byte[]>)mock(HttpResponse.class,withSettings().stubOnly());
      when(response.sslSession()).thenReturn(Optional.of(csv.session));
      when(response.statusCode()).thenReturn(status);
      when(response.headers()).thenReturn(HttpHeaders.of(headers,(k,v)->true));
      when(response.body()).thenReturn(body);
      return CompletableFuture.completedFuture(response);
    }
    int times(String call){return Collections.frequency(calls,call);}
  }

  /** A time that moves only when the test says so. The files of the authority still see the real one. */
  static final class Time extends Clock {
    Instant now;
    Time(Instant now){this.now=now;}
    @Override public ZoneId getZone(){return ZoneOffset.UTC;}
    @Override public Clock withZone(ZoneId zone){return this;}
    @Override public Instant instant(){return now;}
  }

  static MappingWorker worker(CsvDispatchTest csv,Clock clock,int ticks){
    return new MappingWorker(csv.replica(),csv.execution,null,false,clock,ticks,5000);
  }
  static boolean finished(CsvDispatchTest csv){return csv.owners.grant!=null && csv.lifecycle.state().has("finished");}
  static void run(CsvDispatchTest csv,Supplier<MappingWorker> workers,int polls){
    workers.get().pollWithTimer(()->0L);
    for(int i=0;i<polls && !finished(csv);i++)workers.get().pollWithTimer(()->0L);
  }
  private static void complete(CsvDispatchTest csv,Services udp,int rows){
    var state=csv.lifecycle.state();
    assertTrue(state.has("finished"),()->state.path("jobs")+" "+state.path("hold"));
    assertEquals(1,udp.promotions);
    assertEquals(rows*(NODES+1),udp.count);
    if(udp.keep){
      assertEquals(rows,udp.elements.size());
      assertTrue(udp.elements.values().stream().allMatch(e->e.size()==NODES+1));
    }
    assertEquals("COMPLETE",state.at("/outcome/status").textValue());
    assertFalse(state.has("rows") || state.has("handoffs"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aPageWithNoElementsBetweenTwoGoodRowsSurvivesRestart(boolean bulk)throws Exception{
    int total=1026;
    var csv=file(dir,total,bulk?settings(4):LotBulkSettings.OFF,new Shape(2,-1,1),i->switch(i){
      case 0 -> "!COLUMN_COUNT";
      case 1,1024 -> null;
      case 2 -> "!KEY_MISSING";
      case 511,1025 -> "!HEADER_REPEATED";
      case 510,513 -> "!KEY_REPEATED";
      case 515 -> "!IDENTICAL_COPY";
      default -> "!NOT_A_RECORD";
    });
    var clock=Clock.fixed(csv.now,ZoneOffset.UTC);
    if(bulk){
      var udp=new Services(csv);
      run(csv,()->worker(csv,clock,1),50);
      complete(csv,udp,2);
      assertEquals(Set.of(1L,1024L),udp.elements.keySet());
    }else{
      csv.lifecycle=csv.new Lifecycle();
      csv.lifecycle.block=LotBlock.STANDARD.effects();
      csv.lifecycle.rereads=true;
      // Reopen the journal on every transition, including both sides of the empty page.
      run(csv,()->worker(csv,clock,1),80);
      var state=csv.lifecycle.state();
      assertTrue(state.has("finished"),()->state.path("jobs")+" "+state.path("hold"));
      assertEquals(total,state.required("prefix").intValue());
      assertEquals(3,state.required("pages").size());
      var manifest=new LotBulkItems();
      for(var message:state.required("handoffs")){
        assertTrue(Set.of(1,1024).contains(message.at("/payload/lotOccurrence/ordinal").intValue()));
        manifest.add(message.required("item"));
      }
      assertEquals(manifest.hash(),state.at("/outcome/handoffsHash").textValue());
      for(var row:state.required("rows"))if(row.has("excluded")){
        assertEquals(row.required("group"),row.required("excluded"));
        assertTrue(row.required("items").isEmpty());
        assertFalse(row.has("contributions") || row.has("block"));
        assertEquals(h(row.required("original")),str(row,"rawHash"));
      }
      assertTrue(csv.lifecycle.attempts.values().stream().allMatch(n->n==1));
    }
    var out=csv.lifecycle.outcome;
    assertEquals(total,out.required("rows").intValue());
    assertEquals(2,out.required("represented").intValue());
    assertEquals(8,out.required("handoffCount").intValue());
    assertEquals(6,out.required("excluded").size());
    assertEquals(total-2,out.required("excluded").valueStream().mapToInt(e->e.required("count").intValue()).sum());
    var lot=csv.lifecycle.state().required("lot");
    var scope=lot.required("scope");
    var q=new AcquisitionEvidenceApi.Query(str(scope,"sourceId"),UUID.fromString(str(lot,"ingestionRunId")),50,null);
    var evidence=new AcquisitionLotEvidence(dir,csv.journalBytes).read(q,str(scope,"tenant"),null);
    assertEquals(6L,evidence.counts().get("held_rows"));
    assertFalse(AcquisitionLotEvidenceTest.csvCounts(q,evidence,"OPEN").containsKey("held_rows"));
    assertEquals(6L,AcquisitionLotEvidenceTest.csvCounts(q,evidence,"OPEN","RESTRICTED").get("held_rows"));
  }

  @Test void forecastCountsExcludedTracesWithoutInventingElements()throws Exception{
    var csv=file(dir,60,LotBulkSettings.OFF,Shape.PLAIN,i->i%10==1?null:"!NOT_A_RECORD");
    csv.lifecycle=csv.new Lifecycle();
    csv.lifecycle.block=LotBlock.STANDARD.effects();
    var clock=Clock.fixed(csv.now,ZoneOffset.UTC);
    worker(csv,clock,1).pollWithTimer(()->0L);
    var grant=csv.owners.grant;
    var lot=grant.required("lot");
    var plan=csv.installation.verify(lot);
    var asset=csv.installation.authority.checkedAsset(str(grant,"candidateHash"));
    var bytes=csv.execution.lotCsv(plan.execution,null,"");
    var forecast=new ManagedTabularAdapter.Reading(plan,asset,0).run(()->
        new LotForecast(plan,Long.MAX_VALUE,2_097_152).weigh(lot,bytes,MappingInput.listChanges(grant),
            csv.installation.evidence(lot),csv.now.plusSeconds(30),clock));
    assertNull(ManagedTabularAdapter.Reading.current(plan));
    var worker=worker(csv,clock,16);
    run(csv,()->worker,50);
    var state=csv.lifecycle.state();
    assertTrue(state.has("finished"),()->state.path("jobs").toString());
    assertEquals(24,state.required("handoffs").size());
    assertEquals(canonical(state.required("outcome")).length,forecast[1]);
    assertTrue(forecast[0]<=canonical(state).length);
    assertTrue(forecast[0]>=state.required("rows").valueStream().filter(r->r.has("excluded"))
        .mapToLong(r->canonical(r).length).sum());
  }

  @Test void alternatingWorkersResumeAtTheFirstMissingGroup()throws Exception{
    var csv=file(dir,100,settings(40));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.before=call->{
      if("group".equals(call))time.now=time.now.plusSeconds(6);
      return null;
    };
    var a=worker(csv,time,1);
    var b=worker(csv,time,1);
    for(int i=0;i<12 && udp.times("group")==0;i++)a.pollWithTimer(()->0L);
    assertEquals(1,udp.times("group"));
    b.pollWithTimer(()->0L);
    assertEquals(2,udp.times("group"));
    run(csv,()->a,14);
    complete(csv,udp,100);
    assertEquals(10,udp.times("group"));
  }

  @ParameterizedTest @ValueSource(strings={"udp","onboarding","manifest","original"})
  void incompleteReceiptAfterEffectIsReplayed(String route)throws Exception{
    var csv=file(dir,20,settings(40));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.incomplete=route;
    worker(csv,time,16).pollWithTimer(()->0L);
    assertEquals(1,udp.times(route));
    assertFalse(csv.lifecycle.state().has("hold"),()->csv.lifecycle.state().path("jobs").toString());
    var keys=Map.copyOf(udp.bodies);
    udp.incomplete=null;
    time.now=time.now.plusSeconds(901);
    var next=worker(csv,time,16);
    run(csv,()->next,4);
    complete(csv,udp,20);
    assertEquals(2,udp.times(route));
    assertTrue(udp.bodies.entrySet().containsAll(keys.entrySet()));
    assertEquals(udp.calls.size()-1,udp.bodies.size());
  }

  @Test void failedCleanupIsRetriedWithoutAnotherCommit()throws Exception{
    var csv=file(dir,20,settings(40));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    var worker=worker(csv,time,16);
    worker.pollWithTimer(()->0L);
    complete(csv,udp,20);
    var file=source(csv);
    var bytes=Files.readAllBytes(file);
    Files.delete(file);
    Files.createDirectory(file);
    var held=Files.write(file.resolve("held"),bytes);
    worker.pollWithTimer(()->0L);
    assertTrue(Files.exists(held));
    Files.delete(held);
    Files.delete(file);
    Files.write(file,bytes);
    time.now=time.now.plusSeconds(901);
    worker.pollWithTimer(()->0L);
    assertTrue(Files.notExists(file));
  }

  @Test void reviewedListMustFitSingleDelivery()throws Exception{
    reviewedList(Files.createDirectory(dir.resolve("small")),20);
    assertThrows(IllegalArgumentException.class,()->reviewedList(Files.createDirectory(dir.resolve("large")),10_001));
  }

  private static void reviewedList(Path root,int rows)throws Exception{
    var csv=new CsvDispatchTest();
    csv.dir=root;
    csv.bulk=LotBulkRuntimeTest.settings(1000);
    var input=new StringBuilder("sigla;lista;voce\n");
    var hashes=arr();
    var groups=arr();
    for(int i=0;i<rows;i++){
      String id="M"+i,list=i%2==0?"R":"B";
      input.append(id).append(';').append(list).append(";X\n");
      hashes.add(h(obj().put("sigla",id).put("lista",list).put("voce","X")));
      groups.add("all");
    }
    byte[] bytes=input.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var c=CsvWorkersPostgresTest.candidate(bytes);
    var model=c.withObject("/evidence/model");
    var observed=model.withObject("/source/observed").put("fileHash",digest(bytes)).put("rowCount",rows);
    observed.withObject("/columns/sigla").put("distinctCount",rows);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    var runtime=c.withObject("/publication/extractionProfile/runtime").put("contentHash",digest(bytes));
    runtime.withObject("/execution").put("maxRows",rows+1);
    for(var node:c.findParents("propertyIri"))
      if("urn:ns:dcterms:identifier".equals(node.path("propertyIri").asText()))
        ((ObjectNode)node).put("propertyIri","http://purl.org/dc/terms/identifier");
    var asset=c.withObject("/asset").put("fileHash",digest(bytes));
    asset.set("rowHashes",hashes);
    asset.set("rowGroups",groups);
    var template=LotVectors.fixture("esempi/bundle-attesa");
    var pin=template.at("/valueMaps/0");
    model.withArray("/plan/valueMaps").add(pin);
    c.withArray("/mapping/valueMaps").add(pin);
    var list=(ObjectNode)model.at("/plan/leaves/1");
    list.remove("nativeList");
    list.put("reader","VALUE_MAP_V2").set("valueMapRef",pin.required("valueMapRef"));
    var reviewed=template.required("include").valueStream().filter(l->l.has("codelist")).findFirst().orElseThrow();
    ObjectNode rule=reviewed.required("codelist").deepCopy();
    rule.put("basis","DISTINCT").put("evidenceRef","file").set("propertyIri",list.at("/target/propertyIri"));
    rule.putObject("rows").put("matched",rows).put("ambiguous",0).put("unmatched",0);
    list.set("codelist",rule);
    ((ObjectNode)model.at("/plan/leaves/2")).remove("nativeList");
    CsvColumnAccessTest.bind(c);
    csv.setupCandidate(c,bytes);
  }

  @Test void oversizedManifestWaitsBeforeEitherOutcome()throws Exception{
    var csv=file(dir,15_000,settings(1));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    var worker=worker(csv,time,16);
    worker.pollWithTimer(()->0L);
    var state=csv.lifecycle.state();
    assertEquals(List.of("original"),udp.calls,()->state.path("jobs").toString());
    assertEquals("CONFIGURATION",state.at("/jobs/measure/reason").asText());
    assertFalse(state.has("hold"));
    csv.bulk=settings(1000);
    time.now=time.now.plusSeconds(901);
    udp.keep=false;
    var next=worker(csv,time,16);
    run(csv,()->next,10);
    complete(csv,udp,15_000);
  }

  @Test void rebuildingOutcomeAcrossSlicesKeepsRemoteWait()throws Exception{
    var csv=file(dir,150,settings(100));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.before=c->c.equals("onboarding")?new Services.Reply(503,null):null;
    worker(csv,time,16).pollWithTimer(()->0L);
    var first=csv.lifecycle.state().at("/jobs/onboarding");
    assertEquals(1,udp.times("onboarding"));
    time.now=time.now.plusSeconds(901);
    var slow=new Clock(){
      @Override public ZoneId getZone(){return ZoneOffset.UTC;}
      @Override public Clock withZone(ZoneId zone){return this;}
      @Override public Instant instant(){return time.now;}
      @Override public long millis(){time.now=time.now.plusSeconds(6);return time.millis();}
    };
    var worker=worker(csv,slow,1);
    worker.pollWithTimer(()->0L);
    assertEquals(1,udp.times("onboarding"));
    var paused=csv.lifecycle.state().at("/jobs/onboarding");
    assertEquals(first.required("since"),paused.path("since"),paused::toString);
    assertEquals(first.required("start"),paused.path("start"));
    for(int i=0;i<5 && udp.times("onboarding")==1;i++)worker.pollWithTimer(()->0L);
    assertEquals(2,udp.times("onboarding"));
    assertEquals(2,csv.lifecycle.state().at("/jobs/onboarding/earlyWaits").asInt());
    udp.before=c->null;
    time.now=time.now.plusSeconds(901);
    var next=worker(csv,time,16);
    run(csv,()->next,10);
    complete(csv,udp,150);
  }

  @Test void retryAfterSurvivesManifestRecoveryAndRestart()throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.before=c->!c.equals("group")?null:udp.times(c)==1
        ?new Services.Reply(409,"UDP_LOT_GROUP_UNKNOWN"):new Services.Reply(503,null,Map.of("Retry-After",List.of("600")));
    worker(csv,time,16).pollWithTimer(()->0L);
    int sent=udp.times("group");
    assertTrue(sent>=2);
    udp.before=c->null;
    time.now=time.now.plusSeconds(599);
    var next=worker(csv,time,16);
    next.pollWithTimer(()->0L);
    assertEquals(sent,udp.times("group"));
    time.now=time.now.plusSeconds(1);
    run(csv,()->next,5);
    complete(csv,udp,120);
  }

  @Test void checkBoundsSortMemoryAcrossOpenLots(){
    var many=new LotBulkSettings(true,100_000,10_485_760,1000,2_097_152,4,4,16,2_097_152,67_108_864,40);
    var failure=assertThrows(IllegalArgumentException.class,()->file(dir,20_000,many));
    assertEquals("ING_LOT_ITEM_MEMORY_LIMIT",failure.getMessage());
  }

  @Test void aFileGoesInAFewRequestsAndInOrder()throws Exception{
    var csv=file(dir,300,settings(100));
    var udp=new Services(csv);
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,20);
    complete(csv,udp,300);
    assertEquals(List.of("original","udp","onboarding","manifest"),udp.calls.subList(0,4));
    assertEquals(12,udp.times("group"));
    assertEquals(16,udp.calls.size());
    assertEquals(1,csv.downloads);
  }

  @Test void aNewReaderFinishesTheGroupsOfTheOldOneWithoutRepeatingThem()throws Exception{
    var csv=file(dir,300,settings(100));
    var udp=new Services(csv);
    var next=UUID.randomUUID().toString();
    // The old client leaves the role while the third group is on its way.
    udp.before=call->{
      if("group".equals(call) && udp.times("group")==3)
        try{csv.policy(next);}catch(Exception failure){throw new AssertionError(failure);}
      return null;
    };
    int second=0;
    while(udp.times("group")<3 && second<40)worker(csv,Clock.fixed(csv.now.plusSeconds(second++),ZoneOffset.UTC),1).pollWithTimer(()->0L);
    int sent=udp.calls.size();
    assertTrue(udp.times("group")>=3 && udp.times("group")<12,udp.calls::toString);
    for(int i=0;i<6;i++)worker(csv,Clock.fixed(csv.now.plusSeconds(second+=60),ZoneOffset.UTC),1).pollWithTimer(()->0L);
    assertEquals(sent,udp.calls.size());
    assertFalse(csv.lifecycle.state().has("hold"));
    csv.project(next);
    for(int i=0;i<40 && !finished(csv);i++)worker(csv,Clock.fixed(csv.now.plusSeconds(second+=60),ZoneOffset.UTC),1).pollWithTimer(()->0L);
    complete(csv,udp,300);
    assertEquals(12,udp.times("group"));
    assertEquals(16,udp.calls.size());
  }

  /** Every element is the one of the single delivery: only the reference of the original, and what depends on it, changes. */
  @Test void theSameFileGivesTheSameElementsOneByOne()throws Exception{
    var csv=file(Files.createDirectory(dir.resolve("groups")),40,settings(25));
    var udp=new Services(csv);
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,20);
    complete(csv,udp,40);
    var outcome=csv.lifecycle.outcome;

    var single=file(Files.createDirectory(dir.resolve("single")),40,LotBulkSettings.OFF);
    single.lifecycle=single.new Lifecycle();
    single.lifecycle.block=LotBlock.STANDARD.effects();
    var other=new MappingWorker(single.replica(),single.execution,null,false,Clock.fixed(single.now,ZoneOffset.UTC),16,5000);
    run(single,()->other,40);
    var state=single.lifecycle.state();
    assertTrue(state.has("finished") && !state.has("transport"));
    var messages=state.required("handoffs");
    assertEquals(160,messages.size());
    int n=0;
    for(var row:udp.elements.values())for(var element:row){
      // The two runs have their own lot, run and time. Compare what comes from the file.
      var expected=messages.get(n++).required("payload");
      for(String k:List.of("canonicalPayload","lotOccurrence","objectType","sourceAssertions","operation","changeRepresentation"))
        assertEquals(expected.path(k),element.path(k),k);
      assertEquals(names(expected),names(element));
    }
    // No column has a codelist: the outcome counts the different values and does not list them.
    for(var measure:single.lifecycle.outcome.required("measures")){
      assertEquals(measure.required("distinct").intValue(),measure.required("distribution").size());
      ((ObjectNode)measure).putArray("distribution");
    }
    for(String k:List.of("measures","anomalies","blocks","status","represented","rows","handoffCount")){
      var a=outcome.required(k).toString().replaceAll("ingestion:[0-9a-f]{64}","").replaceAll("sha256:[0-9a-f]{64}","");
      assertEquals(single.lifecycle.outcome.required(k).toString().replaceAll("ingestion:[0-9a-f]{64}","")
          .replaceAll("sha256:[0-9a-f]{64}",""),a,k);
    }
  }
  private static Set<String> names(JsonNode node){
    var names=new TreeSet<String>();
    node.fieldNames().forEachRemaining(names::add);
    return names;
  }

  static Stream<Arguments> crashes(){
    return Stream.of("original","udp","onboarding","manifest","group").flatMap(call->Stream.of(true,false).map(lost->Arguments.of(call,lost)));
  }
  /** The process ends at that call, before or after its effect, and nothing of its memory is left. */
  @ParameterizedTest @MethodSource("crashes")
  void anotherProcessGoesOnFromEveryRequest(String call,boolean effect)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    var once=new HashSet<String>();
    Predicate<String> crash=c->{
      if(!c.equals(call) || !once.add(c))return false;
      // Whoever was waiting for this answer is gone: its claim stays until the lease ends.
      throw new ProcessEnded();
    };
    if(effect)udp.after=crash;
    else udp.before=c->{crash.test(c);return null;};
    var first=worker(csv,time,16);
    try{first.pollWithTimer(()->0L);}catch(ProcessEnded expected){/* */}
    assertFalse(finished(csv));
    assertEquals(Set.of(call),once);
    time.now=time.now.plusSeconds(91);
    var second=worker(csv,time,16);
    run(csv,()->second,20);
    complete(csv,udp,120);
    assertEquals(1,csv.downloads);
  }
  private static final class ProcessEnded extends Error {}

  @ParameterizedTest @ValueSource(strings={"original","udp","onboarding","manifest","group"})
  void aLostAnswerIsAskedAgainWithTheSameBytes(String call)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    var once=new HashSet<String>();
    udp.after=c->c.equals(call) && once.add(c);
    var worker=worker(csv,time,16);
    worker.pollWithTimer(()->0L);
    assertFalse(finished(csv));
    for(int i=0;i<20 && !finished(csv);i++){
      time.now=time.now.plusSeconds(60);
      worker.pollWithTimer(()->0L);
    }
    complete(csv,udp,120);
    if("group".equals(call))assertEquals(9,udp.times("group"));
    else assertEquals(2,udp.times(call));
  }

  /** D-155: none of these is a verdict. The lot waits, says why, and finishes by itself. */
  @ParameterizedTest @CsvSource(nullValues="-",value={"original,502,-","udp,503,-","udp,409,-","onboarding,400,-","manifest,401,-","onboarding,429,1","manifest,500,-","manifest,403,-",
      "group,502,-","group,503,not-a-date","group,429,600","group,429,-5","group,404,-","group,401,-"})
  void aServiceThatCannotAnswerIsAWait(String call,int status,String after)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    boolean[] down={true};
    udp.before=c->down[0] && c.equals(call)?new Services.Reply(status,null,after==null?Map.of():Map.of("Retry-After",List.of(after))):null;
    var worker=worker(csv,time,16);
    worker.pollWithTimer(()->0L);
    var state=csv.lifecycle.state();
    assertFalse(state.has("finished") || state.has("hold") || state.has("revoked"));
    var job=state.at("/jobs/"+("group".equals(call)?"groups":call));
    assertTrue(job.has("reason") && !job.has("stop"),job::toString);
    long due=job.required("due").asLong()-csv.now.getEpochSecond();
    assertTrue("600".equals(after)?due>=600:due>0 && due<=120,job::toString);
    // Nothing that depends on the missing answer has left.
    if(!call.equals("group"))assertEquals(0,udp.times("group"));
    if(!Set.of("group","manifest").contains(call))assertEquals(0,udp.times("manifest"));
    int calls=udp.times(call);
    worker.pollWithTimer(()->0L);
    assertEquals(calls,udp.times(call));
    down[0]=false;
    for(int i=0;i<4 && !finished(csv);i++){
      time.now=time.now.plusSeconds(601);
      worker.pollWithTimer(()->0L);
    }
    complete(csv,udp,120);
  }

  @Test void aLongOutageNeverClosesTheLot()throws Exception{
    var csv=file(dir,20,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    boolean[] down={true};
    udp.before=c->down[0] && c.equals("group")?new Services.Reply(503,null):null;
    var worker=worker(csv,time,16);
    // Most of the hour for which the grant of this fixture is valid.
    for(int i=0;i<60;i++){
      time.now=time.now.plusSeconds(40);
      worker.pollWithTimer(()->0L);
    }
    assertFalse(csv.lifecycle.state().has("hold"));
    down[0]=false;
    time.now=time.now.plusSeconds(901);
    run(csv,()->worker,2);
    complete(csv,udp,20);
  }

  /** UDP lost what it had received, for instance after a restore: the sender goes back to the missing fact. */
  @ParameterizedTest @ValueSource(strings={"manifest","outcome","original"})
  void whatUdpDoesNotKnowIsSentAgain(String lost)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var once=new HashSet<String>();
    String at="manifest".equals(lost)?"group":"manifest";
    udp.before=c->{
      if(!c.equals(at) || !once.add(c))return null;
      return new Services.Reply(409,switch(lost){
        case "manifest" -> "UDP_LOT_GROUP_UNKNOWN";
        case "outcome" -> "UDP_LOT_OUTCOME_REQUIRED";
        default -> "UDP_LOT_ORIGINAL_REQUIRED";
      });
    };
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,10);
    complete(csv,udp,120);
    assertEquals(2,udp.times("manifest"));
    assertEquals("outcome".equals(lost)?2:1,udp.times("udp"));
    assertEquals("original".equals(lost)?2:1,udp.times("original"));
  }

  @Test void aGroupAlwaysUnknownIsAskedLessAndLessOften()throws Exception{
    var csv=file(dir,20,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.before=c->c.equals("group")?new Services.Reply(409,"UDP_LOT_GROUP_UNKNOWN"):null;
    var worker=worker(csv,time,16);
    for(int i=0;i<60;i++){
      worker.pollWithTimer(()->0L);
      time.now=time.now.plusSeconds(10);
    }
    assertTrue(udp.times("manifest")>=3 && udp.times("manifest")<=12,()->"announcements "+udp.times("manifest"));
    assertFalse(csv.lifecycle.state().has("hold"));
    udp.before=c->null;
    for(int i=0;i<4 && !finished(csv);i++){
      time.now=time.now.plusSeconds(1000);
      worker.pollWithTimer(()->0L);
    }
    complete(csv,udp,20);
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"5","600"})
  void simultaneousWaitsKeepPermissionAndLongestDelay(String seconds)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    udp.before=c->!c.equals("group")?null:udp.times(c)==1
        ?new Services.Reply(503,null,Map.of("Retry-After",List.of(seconds))):new Services.Reply(403,null);
    worker(csv,new Time(csv.now),16).pollWithTimer(()->0L);
    var job=csv.lifecycle.state().at("/jobs/groups");
    assertEquals("ACCESS",job.path("reason").asText(),job::toString);
    assertTrue(job.path("due").asLong()>=csv.now.getEpochSecond()+Long.parseLong(seconds));
  }

  @Test void aGroupTooLargeIsDividedAndAnnouncedAgain()throws Exception{
    var csv=file(dir,120,settings(200));
    var udp=new Services(csv);
    var sizes=new ArrayList<Integer>();
    var limited=new Services.Reply(413,null);
    udp.refuse=body->{
      sizes.add(body.required("elements").size());
      return body.required("elements").size()>60?limited:null;
    };
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,40);
    complete(csv,udp,120);
    assertTrue(sizes.contains(200) && udp.times("manifest")>1);
    assertTrue(csv.lifecycle.state().required("groups").valueStream().allMatch(g->g.required("elements").intValue()<=60));
  }

  @Test void anIndivisibleRejectedGroupStopsBeforePromotion()throws Exception{
    var csv=file(dir,3,settings(200));
    var udp=new Services(csv);
    udp.refuse=body->new Services.Reply(413,"UDP_LOT_TOO_LARGE");
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,10);
    var state=csv.lifecycle.state();
    assertEquals("INVALID",state.at("/hold/reason").asText());
    assertNull(udp.promoted);
    assertEquals("ING_LOT_ROW_TOO_LARGE",state.at("/jobs/groups/errorCode").textValue());
  }

  @ParameterizedTest @CsvSource({"udp,413,UDP_LOT_TOO_LARGE","group,409,LOT_INSTALL_HELD","original,409,UDP_ORIGINAL_CONFLICT","manifest,409,UDP_LOT_CONFLICT","manifest,409,UDP_LOT_STALE_BASE",
      "group,422,UDP_LOT_HASH_MISMATCH","group,409,UDP_LOT_CONFLICT","udp,409,UDP_LOT_CONFLICT","onboarding,422,OUTCOME_SCHEMA",
      "onboarding,409,ONB_LOT_OUTCOME_CONFLICT"})
  void aRefusalOfTheContentStopsTheLot(String call,int status,String code)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    udp.before=c->c.equals(call)?new Services.Reply(status,code):null;
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,5);
    var state=csv.lifecycle.state();
    assertEquals(code.equals("LOT_INSTALL_HELD")?code:"INVALID",state.at("/hold/reason").textValue());
    assertEquals(code,state.at("/jobs/"+("group".equals(call)?"groups":call)+"/errorCode").textValue());
    assertTrue(udp.times(call)<=4);
    assertNull(udp.promoted);
  }

  @Test void promotionAloneCannotReplaceTheReceipts()throws Exception{
    var csv=file(dir,120,settings(200));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.after=c->c.equals("group");
    var worker=worker(csv,time,16);
    worker.pollWithTimer(()->0L);
    assertNotNull(udp.promoted);
    assertFalse(finished(csv));
    udp.after=c->false;
    udp.before=c->c.equals("group")?new Services.Reply(409,"UDP_LOT_CLOSED"):null;
    for(int i=0;i<3 && !finished(csv);i++){
      time.now=time.now.plusSeconds(900);
      worker.pollWithTimer(()->0L);
      if(i==0)assertFalse(finished(csv));
      udp.before=c->null;
    }
    complete(csv,udp,120);
  }
  @Test void aClosedLotThatUdpDoesNotShowIsAWait()throws Exception{
    var csv=file(dir,20,settings(60));
    var udp=new Services(csv);
    udp.before=c->c.equals("group")?new Services.Reply(409,"UDP_LOT_CLOSED"):null;
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,5);
    assertFalse(finished(csv) || csv.lifecycle.state().has("hold"));
  }

  @ParameterizedTest @CsvSource({"manifest,revoke","manifest,veto","group,revoke","group,veto"})
  void aWithdrawalStopsWhatHasNotStarted(String at,String how)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    MappingWorker[] worker={null};
    var lot=new AtomicReference<JsonNode>();
    // During the call that precedes: the outcome for the announcement, the first group for the others.
    String during="manifest".equals(at)?"onboarding":"group";
    udp.after=c->{
      if(c.equals(during) && lot.compareAndSet(null,csv.owners.grant.required("lot"))){
        if("veto".equals(how)){
          udp.veto="AUTHORIZATION";
          time.now=time.now.plusSeconds(6);
        }else{
          // The withdrawal arrives in another thread, before the next request leaves.
          var done=CompletableFuture.runAsync(()->{
            for(int i=0;i<500;i++)try{worker[0].revoke(lot.get());return;}
            catch(LotRuntime.Transient busy){sleep();}
          });
          udp.pendingRevocation=done;
        }
      }
      return false;
    };
    worker[0]=worker(csv,time,16);
    worker[0].pollWithTimer(()->0L);
    if(udp.pendingRevocation!=null)udp.pendingRevocation.join();
    for(int i=0;i<4;i++){
      time.now=time.now.plusSeconds(100);
      worker[0].pollWithTimer(()->0L);
    }
    var state=csv.lifecycle.state();
    assertTrue(state.has("revoked"),()->state.path("jobs").toString());
    assertFalse(state.has("finished"));
    assertNull(udp.promoted);
    if("manifest".equals(at))assertEquals(0,udp.times("manifest"));
    else assertTrue(udp.times("group")<=4,()->"groups "+udp.times("group"));
    // What UDP has acknowledged stays written.
    if("group".equals(at))assertEquals(udp.received.size(),
        (int)state.required("groups").valueStream().filter(g->g.has("receipt")).count());
  }
  private static void sleep(){
    try{Thread.sleep(2);}catch(InterruptedException stop){throw new AssertionError(stop);}
  }

  @ParameterizedTest @ValueSource(strings={"file","asset","group"})
  void contentThatIsNotTheApprovedOneNeverLeaves(String change)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    // Up to the announcement, then the process ends.
    udp.before=c->{if(c.equals("group"))throw new ProcessEnded();return null;};
    try{worker(csv,time,16).pollWithTimer(()->0L);}catch(ProcessEnded expected){/* */}
    udp.before=c->null;
    // The copy is not the approved file: it is not used, and Onboarding no longer serves another one.
    if("file".equals(change))Files.write(source(csv),new byte[]{1});
    else if("group".equals(change)){
      csv.installation.journal.update(LotJournal.partition(csv.owners.grant.required("lot")),s->{
        s.withObject("/groups/0").put("itemsHash",h(arr()));
        return null;
      });
    }else csv.installation.journal.control(arr().add("csv-asset").add(str(csv.owners.grant,"candidateHash")),s->{
      s.withObject("/asset").withArray("rowHashes").set(7,h(obj()));
      return null;
    });
    time.now=time.now.plusSeconds(91);
    var next=worker(csv,time,16);
    next.pollWithTimer(()->0L);
    next.pollWithTimer(()->0L);
    assertEquals(0,udp.count);
    assertFalse(finished(csv));
    if("group".equals(change))assertEquals("CSV_APPROVAL_MISMATCH",csv.lifecycle.state().at("/jobs/groups/reason").asText());
  }
  @ParameterizedTest @ValueSource(booleans={false,true})
  void oversizedKeyKeepsBothNeighbours(boolean bulk)throws Exception{
    var csv=file(dir,3,bulk?settings(60):LotBulkSettings.OFF,Shape.PLAIN,i->i==1?"!KEY_MISSING":i==0?"oversized":null);
    var udp=bulk?new Services(csv):null;
    if(!bulk){
      csv.lifecycle=csv.new Lifecycle();
      csv.lifecycle.block=LotBlock.STANDARD.effects();
      csv.lifecycle.rereads=true;
    }
    run(csv,()->worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),1),60);
    var state=csv.lifecycle.state();
    assertTrue(finished(csv),()->state.path("jobs").toString());
    assertEquals(2,state.at("/outcome/represented").asInt());
    if(bulk)assertEquals(Set.of(0L,2L),udp.elements.keySet());
    assertEquals("!KEY_MISSING",csv.lifecycle.state().at("/outcome/excluded/0/reason").asText());
  }

  @Test void anAlteredDownloadNeverLeaves()throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    csv.altered=true;
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,4);
    assertEquals(List.of(),udp.calls);
    assertTrue(Files.notExists(source(csv)) || !csv.lifecycle.state().has("original"));
  }
  @ParameterizedTest @ValueSource(booleans={false,true})
  void mismatchClosesAcrossRestart(boolean bulk)throws Exception{
    var csv=file(dir,120,bulk?settings(60):LotBulkSettings.OFF,new Shape(-1,100,1));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    for(int round=0;round<4;round++){
      run(csv,()->worker(csv,time,16),4);
      assertMismatch(csv.lifecycle.state());
      time.now=time.now.plusSeconds(901);
    }
    assertEquals(List.of(),udp.calls);
  }
  static void assertMismatch(JsonNode state){
    assertEquals("CLOSED",LotNotice.of(state).path("state").asText());
    assertEquals("CSV_APPROVAL_MISMATCH",LotNotice.of(state).path("reason").asText());
    assertFalse(state.has("outcome"));
  }
  private static Path source(CsvDispatchTest csv){
    return csv.dir.resolve(LotJournal.partition(csv.owners.grant.required("lot"))+".source");
  }

  /** The copy of the file lives as long as the lot can move. */
  @ParameterizedTest @ValueSource(strings={"finished","revoked"})
  void theCopyOfTheFileGoesAwayWithTheLot(String end)throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    boolean[] seen={false};
    udp.before=c->{
      if(c.equals("group"))seen[0]=Files.exists(source(csv));
      return c.equals("group") && "revoked".equals(end)?new Services.Reply(503,null):null;
    };
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    worker.pollWithTimer(()->0L);
    assertTrue(seen[0]);
    if("revoked".equals(end)){
      assertTrue(Files.exists(source(csv)));
      worker.revoke(csv.owners.grant.required("lot"));
    }
    worker.pollWithTimer(()->0L);
    worker.pollWithTimer(()->0L);
    assertTrue(csv.lifecycle.state().has(end) && Files.notExists(source(csv)));
  }

  @Test void aRejectedElementIsNamed()throws Exception{
    var csv=file(dir,250,settings(1000));
    var udp=new Services(csv);
    udp.reject=77;
    var time=new Time(csv.now);
    udp.after="group"::equals;
    run(csv,()->worker(csv,time,16),4);
    assertFalse(finished(csv));
    udp.after=c->false;
    time.now=time.now.plusSeconds(901);
    run(csv,()->worker(csv,time,1),12);
    var state=csv.lifecycle.state();
    assertTrue(finished(csv),()->state.path("jobs").toString());
    assertEquals(1,udp.promotions);
    assertEquals(999,state.at("/groups/0/received").asInt());
    assertEquals(1,state.at("/groups/0/quarantine").size());
    var rejected=state.at("/groups/0/quarantine/0");
    assertEquals(77,rejected.required("row").intValue());
    assertEquals("UDP_ELEMENT_INVALID",str(rejected,"code"));
    assertEquals(999,udp.count);
    assertEquals(Set.of(str(rejected,"handoffId")),udp.quarantined);
    assertEquals(2,udp.times("group"));
  }

  @Test void allRefusalsSurviveUntilIndependentPromotion()throws Exception{
    var csv=file(dir,60,settings(120));
    var udp=new Services(csv);
    udp.rejectFirst=101;
    udp.delayPromotion=true;
    var time=new Time(csv.now);
    run(csv,()->worker(csv,time,16),4);
    var waiting=csv.lifecycle.state();
    assertFalse(finished(csv) || waiting.has("hold"));
    assertTrue(waiting.at("/jobs/close").has("due"));
    assertEquals(38,udp.count);
    assertEquals(202,udp.quarantined.size());
    var saved=waiting.required("groups");
    for(var group:saved)assertEquals(101,group.required("quarantine").size());
    udp.promoted=PeriodicAssent.result(udp.outcome.required("lot"),str(udp.outcome,"outcomeHash"));
    time.now=time.now.plusSeconds(901);
    run(csv,()->worker(csv,time,1),6);
    assertTrue(finished(csv));
    assertEquals(saved,csv.lifecycle.state().required("groups"));
    assertEquals(2,udp.times("group"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void approvedAsIncomingButMissingItsKeyClosesAcrossRestart(boolean bulk)throws Exception{
    var csv=file(dir,600,bulk?settings(60):LotBulkSettings.OFF,new Shape(550,-1,1));
    var udp=bulk?new Services(csv):null;
    if(!bulk)csv.lifecycle=csv.new Lifecycle();
    for(int seconds:List.of(0,60,14400)){
      var clock=Clock.fixed(csv.now.plusSeconds(seconds),ZoneOffset.UTC);
      run(csv,()->worker(csv,clock,16),4);
      var state=csv.lifecycle.state();
      assertMismatch(state);
      assertFalse(state.required("jobs").has("manifest"));
      if(bulk)assertEquals(List.of(),udp.calls);
      else assertTrue(csv.lifecycle.attempts.isEmpty());
    }
  }

  @Test void twoLotsShareTheProcess()throws Exception{
    var first=file(Files.createDirectory(dir.resolve("a")),400,settings(100));
    var second=file(Files.createDirectory(dir.resolve("b")),400,settings(100));
    var a=new Services(first);
    var b=new Services(second);
    var one=worker(first,Clock.fixed(first.now,ZoneOffset.UTC),1);
    var two=worker(second,Clock.fixed(second.now,ZoneOffset.UTC),1);
    for(int i=0;i<60 && !(finished(first) && finished(second));i++){
      var other=CompletableFuture.runAsync(()->two.pollWithTimer(()->0L));
      one.pollWithTimer(()->0L);
      other.join();
    }
    complete(first,a,400);
    complete(second,b,400);
  }

  /** Off, nothing changes. A lot that began in groups ends in groups. */
  @Test void theSwitchDecidesOnlyForTheNextLot()throws Exception{
    var csv=file(dir,120,settings(60));
    var udp=new Services(csv);
    var time=new Time(csv.now);
    udp.before=c->c.equals("group")?new Services.Reply(503,null):null;
    worker(csv,time,16).pollWithTimer(()->0L);
    assertEquals("BULK",csv.lifecycle.state().path("transport").textValue());
    udp.before=c->null;
    csv.bulk=LotBulkSettings.OFF;
    time.now=time.now.plusSeconds(100);
    var worker=worker(csv,time,16);
    run(csv,()->worker,10);
    complete(csv,udp,120);
  }
  @Test void theCheckAdmitsMoreRowsOnlyWhenTheGroupsAreOn(){
    assertEquals("ING_MAPPING_BUNDLE_INVALID",assertThrows(IllegalArgumentException.class,
        ()->file(dir,10_001,LotBulkSettings.OFF)).getMessage());
  }
  /** Turned off between the approval and the activation: the lot waits, it is not cut and it does not go row by row. */
  @Test void aLargeFileWaitsForTheGroups()throws Exception{
    var csv=file(dir,10_001,settings(1000));
    var udp=new Services(csv);
    udp.keep=false;
    csv.bulk=LotBulkSettings.OFF;
    var time=new Time(csv.now);
    var off=worker(csv,time,16);
    off.pollWithTimer(()->0L);
    assertTrue(udp.calls.isEmpty());
    csv.bulk=settings(1000);
    time.now=time.now.plusSeconds(120);
    var on=worker(csv,time,16);
    run(csv,()->on,20);
    complete(csv,udp,10_001);
  }

  /** A code and a name different in every row. Listed one by one they would take 4.7 MB: the services admit 2 MiB. */
  @Test void columnsWithoutTwoEqualValuesFitInTheOutcome()throws Exception{
    var csv=file(dir,22_000,settings(1000),Shape.unique(2));
    var udp=new Services(csv);
    udp.keep=false;
    var worker=worker(csv,Clock.fixed(csv.now,ZoneOffset.UTC),16);
    run(csv,()->worker,20);
    complete(csv,udp,22_000);
    for(var measure:udp.outcome.required("measures")){
      assertTrue(measure.required("distribution").isEmpty());
      assertEquals(22_000,measure.required("observations").intValue());
      assertEquals(switch(str(measure,"field")){
        case "id_sede","titolo" -> 22_000;
        case "nome1" -> 100;
        case "nome2" -> 200;
        default -> 300;
      },measure.required("distinct").intValue());
    }
    assertTrue(udp.outcomeBytes<10_000,()->"outcome "+udp.outcomeBytes);
  }
}
