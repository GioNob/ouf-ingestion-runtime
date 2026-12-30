package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import it.comune.trieste.ouf.ingestion.LotBulkContract.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

/** What leaves in bulk is what UDP reads: the vectors of ouf.lot-bulk.v1 come from the same rows, written by UDP. */
class LotBulkGroupTest {
  private static final Path CONTRACT=Path.of("contracts/ouf.lot-bulk.v1");
  private final ExecutorService pool=Executors.newFixedThreadPool(4);
  @AfterEach void stop(){pool.shutdownNow();}

  private static JsonNode vector(String name)throws Exception{return JSON.readTree(Files.readAllBytes(CONTRACT.resolve("vectors/"+name+".json")));}

  /**
   * The approved file of the vectors. Onboarding wrote it with other separators, with the same rows.
   * Its rule carries the engine before the current one: what is already published must leave with the same bytes.
   */
  record Approved(LotBulkFile.Source source,byte[] csv,JsonNode vector){}
  static Approved approved()throws Exception{
    var fixture=parse(Files.readAllBytes(Path.of("src/test/resources/csv-earlier-engine-v3.json")));
    var vector=vector("csv");
    var manifest=vector.at("/manifests/0/body");
    var plan=CsvAgreementV3Test.plan(fixture);
    var lot=fixture.at("/grant/grant/lot");
    assertEquals(manifest.required("lot"),lot);
    var position=MappingInput.position(lot,plan,plan.execution,manifest.at("/common/acquiredAt").textValue());
    return new Approved(new LotBulkFile.Source(lot,plan,position,fixture.at("/candidate/asset"),
        MappingInput.listChanges(fixture.at("/grant/grant")),manifest.at("/originals/0/ref").textValue()),
        str(fixture,"csv").getBytes(StandardCharsets.UTF_8),vector);
  }
  private List<LotBulkFile.Row> rows(Approved a,int from,boolean trace,Set<Integer> wanted){
    var rows=new ArrayList<LotBulkFile.Row>();
    try(var file=new LotBulkFile(a.source,a.csv,from,trace,n->wanted==null || wanted.contains(n),pool,4)){
      for(var row=file.next();row!=null;row=file.next())rows.add(row);
    }
    return rows;
  }
  private static List<LotBulkGroup> groups(List<LotBulkFile.Row> rows,int elements,int bytes){
    var groups=new ArrayList<LotBulkGroup>();
    for(var row:rows){
      if(row.elements().isEmpty())continue;
      if(groups.isEmpty() || !groups.getLast().fits(row,elements,bytes))groups.add(new LotBulkGroup());
      groups.getLast().add(row);
    }
    return groups;
  }

  @Test void groupsAndAnnouncementAreThoseOfTheContract()throws Exception{
    var a=approved();
    String lotId=str(a.source.lot(),"lotId");
    var declared=arr();
    var groups=groups(rows(a,0,true,null),9,8_388_608);
    assertEquals(a.vector.required("groups").size(),groups.size());
    for(int i=0;i<groups.size();i++){
      ObjectNode expected=a.vector.at("/groups/"+i+"/body").deepCopy();
      // Optional: the reader of the file does not keep where a row begins.
      for(var row:expected.required("rows"))((ObjectNode)row).remove("bytes");
      var one=groups.get(i).declared();
      byte[] body=groups.get(i).body(lotId,str(one,"itemsHash"));
      assertEquals(new String(canonical(expected),StandardCharsets.UTF_8),new String(body,StandardCharsets.UTF_8));
      assertEquals(a.vector.at("/groups/"+i+"/headers/Idempotency-Key").textValue(),
          LotBulkContract.group(a.source.lot(),str(one,"itemsHash"),body).headers().get("Idempotency-Key"));
      CONTRACTS.validate("/contracts/ouf.lot-bulk.v1/ouf.lot-handoff-group.v1.schema.json",parse(body));
      declared.add(one);
    }
    var expected=a.vector.at("/manifests/0");
    var original=expected.at("/body/originals/0");
    var manifest=LotBulkContract.manifest(a.source.lot(),LotBulkContract.common(a.source.lot(),a.source.position()),
        original,declared,str(a.vector.required("outcome"),"outcomeHash"));
    assertEquals(new String(canonical(expected.required("body")),StandardCharsets.UTF_8),new String(manifest.body(),StandardCharsets.UTF_8));
    for(var header:manifest.headers().entrySet())
      assertEquals(expected.required("headers").path(header.getKey()).textValue(),header.getValue(),header.getKey());
    byte[] csv=a.vector.at("/originals/0/content").textValue().getBytes(StandardCharsets.UTF_8);
    var first=LotBulkContract.original(a.source.lot(),csv);
    assertEquals(a.vector.at("/originals/0/path").textValue(),first.path());
    for(var header:first.headers().entrySet())
      assertEquals(a.vector.at("/originals/0/headers").path(header.getKey()).textValue(),header.getValue(),header.getKey());
  }

  /** What UDP does with a group: the announcement, the element and the part give the payload of the single delivery. */
  @Test void everyElementIsRebuiltAsTheSingleDelivery()throws Exception{
    var a=approved();
    var common=LotBulkContract.common(a.source.lot(),a.source.position());
    var singles=a.vector.required("singles");
    int n=0;
    for(var row:rows(a,0,false,null))for(var element:row.elements()){
      var e=parse(element.json());
      var payload=obj();
      payload.setAll(common);
      for(var own:e.required("payload").properties())assertNull(payload.replace(own.getKey(),own.getValue()),own.getKey());
      assertNull(payload.replace("rawObjectRef",TextNode.valueOf(a.source.reference())));
      var single=singles.get(n++);
      var message=obj().put("contract","ouf.lot-handoff.v1");
      message.set("lot",a.source.lot());
      message.set("item",e.required("item"));
      message.set("payload",payload);
      assertEquals(str(single,"message"),new String(canonical(message),StandardCharsets.UTF_8));
      assertEquals(str(single,"idempotencyKey"),str(e,"idempotencyKey"));
    }
    assertEquals(singles.size(),n);
  }

  @Test void aPartOfTheFileIsConvertedAsTheWhole()throws Exception{
    var a=approved();
    var all=rows(a,0,true,null);
    var some=rows(a,4,false,Set.of(4,7,9));
    assertEquals(List.of(4,7,9),some.stream().map(LotBulkFile.Row::ordinal).toList());
    for(var row:some){
      assertNull(row.trace());
      assertArrayEquals(all.get(row.ordinal()).json(),row.json());
      for(int i=0;i<row.elements().size();i++)
        assertArrayEquals(all.get(row.ordinal()).elements().get(i).json(),row.elements().get(i).json());
    }
  }

  @ParameterizedTest @ValueSource(strings={"file","row","group"})
  void whatWasNotApprovedIsNotConverted(String change)throws Exception{
    var a=approved();
    ObjectNode asset=a.source.asset().deepCopy();
    byte[] csv=a.csv.clone();
    if("file".equals(change))csv[csv.length-3]^=1;
    if("row".equals(change))asset.withArray("rowHashes").set(6,h(obj()));
    if("group".equals(change))asset.withArray("rowGroups").set(6,"other");
    var s=a.source;
    var altered=new Approved(new LotBulkFile.Source(s.lot(),s.plan(),s.position(),asset,s.changes(),s.reference()),csv,a.vector);
    assertThrows(RuntimeException.class,()->rows(altered,0,true,null));
  }

  @Test void codesLeaveNoPartAndResumingAcrossThemRebuildsTheSameManifest()throws Exception{
    var a=approved();
    var s=a.source;
    var asset=(ObjectNode)s.asset().deepCopy();
    var labels=asset.withArray("rowGroups");
    var codes=List.of("!NOT_A_RECORD","!NO_GROUP","!KEY_MISSING","!KEY_REPEATED","!NODE_KEY_MISSING","!IDENTICAL_COPY");
    int last=labels.size()-1;
    for(int i:List.of(0,3,4,5,6,last))labels.set(i,"!NOT_A_RECORD");
    var changed=new Approved(new LotBulkFile.Source(s.lot(),s.plan(),s.position(),asset,s.changes(),s.reference()),a.csv,a.vector);
    var all=rows(changed,0,true,null);
    var expected=groups(all,9,8_388_608).stream().map(LotBulkGroup::declared).toList();
    assertFalse(expected.isEmpty());
    for(var row:all){
      var label=labels.get(row.ordinal());
      assertEquals(label,row.trace().required("group"));
      assertEquals(asset.required("rowHashes").get(row.ordinal()).textValue(),h(row.trace().required("original")));
      if(!codes.contains(label.textValue()))continue;
      assertEquals(label,row.trace().required("excluded"));
      assertTrue(row.elements().isEmpty());
      assertEquals(0,row.json().length);
      assertTrue(row.trace().required("cells").isEmpty());
      assertFalse(row.trace().has("block") || row.trace().has("contributions"));
    }
    for(int from:List.of(0,3,4,7,last,last+1)){
      var resumed=new ArrayList<>(all.subList(0,from));
      resumed.addAll(rows(changed,from,false,null));
      assertEquals(expected,groups(resumed,9,8_388_608).stream().map(LotBulkGroup::declared).toList());
    }
    // An approved exclusion is a human choice. A mechanical verdict must be reproducible,
    // even if the altered row precedes the requested restart position.
    for(String code:codes.subList(1,codes.size())){
      labels.set(3,code);
      assertThrows(CsvKeys.Difference.class,()->rows(changed,last,false,null),code);
    }
    labels.set(3,"!COLUMN_COUNT");
    var mismatch=assertThrows(IllegalStateException.class,()->rows(changed,0,true,null));
    assertEquals("ING_LOT_CONVERSION_DIFFERS",mismatch.getMessage());
    assertTrue(LotFailure.of(mismatch).definitive());
  }

  /** The measure one row at a time is that of the single delivery, and so is the hash of all the items. */
  @Test void measureAndItemsAreThoseOfTheSingleDelivery()throws Exception{
    var a=approved();
    var measured=new LotQuality.Rows(a.source.plan().bundle,a.source.lot());
    var items=new LotBulkItems();
    for(var row:rows(a,0,true,null)){
      measured.add(row.trace());
      for(var element:row.elements())items.add(element.item());
    }
    var expected=a.vector.required("outcome");
    var outcome=measured.finish(items.size(),items.hash(),new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    assertEquals(expected.required("handoffsHash"),outcome.required("handoffsHash"));
    assertEquals(new String(canonical(expected)),new String(canonical(outcome)));
    // The bulk delivery sends the same counts without the list of the values, for the columns that have no codelist.
    var counted=new LotQuality.Rows(a.source.plan().bundle,a.source.lot(),true);
    for(var row:rows(a,0,true,null))counted.add(row.trace());
    var brief=counted.finish(items.size(),items.hash(),new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    long listed=0;
    for(var measure:outcome.required("measures")){
      if(!a.source.plan().fields.get(str(measure,"field")).has("codelist"))((ObjectNode)measure).putArray("distribution");
      listed+=measure.required("distribution").size();
    }
    assertEquals(listed,counted.listed());
    assertEquals(without(outcome,"outcomeHash"),without(brief,"outcomeHash"));
  }

  static java.util.stream.Stream<String> files()throws Exception{return CsvAgreementV3Test.cases();}
  /** UDP counts again the cells of the rows: empty, only spaces, unreadable, with a codelist or without. */
  @ParameterizedTest @MethodSource("files")
  void countsAreThoseOfTheSingleDeliveryAndOfTheCells(String name)throws Exception{
    var fixture=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve(name+".json")));
    var single=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve("lots/"+name+".json")));
    var plan=CsvAgreementV3Test.plan(fixture);
    var lot=single.required("lot");
    var position=MappingInput.position(lot,plan,plan.execution,"2026-01-02T00:01:00Z");
    var a=new Approved(new LotBulkFile.Source(lot,plan,position,fixture.at("/candidate/asset"),
        MappingInput.listChanges(fixture.at("/grant/grant")),"lake://"+new UUID(1,1)),
        str(fixture,"csv").getBytes(StandardCharsets.UTF_8),null);
    var measured=new LotQuality.Rows(plan.bundle,lot,true);
    int elements=0;
    for(var row:rows(a,0,true,null)){
      measured.add(row.trace());
      elements+=row.elements().size();
    }
    assertEquals(single.required("handoffs").size(),elements);
    ObjectNode expected=single.required("outcome").deepCopy();
    var outcome=measured.finish(elements,str(expected,"handoffsHash"),
        new LotQuality.Evidence("trace","measure","duplicate","raw","distinct"),obj());
    for(var measure:expected.required("measures")){
      var field=str(measure,"field");
      if(plan.fields.get(field).has("codelist"))continue;
      // What UDP verified in the list: every value once, all the observations.
      var listed=measure.required("distribution");
      assertEquals(listed.size(),measure.required("distinct").intValue(),field);
      if(expected.required("excluded").isEmpty()){
        var cells=single.required("rows").valueStream().map(r->r.path(field)).filter(c->c.isTextual()
            && !CellWhitespace.trim(c.textValue()).isEmpty()).toList();
        assertEquals(cells.size(),measure.required("observations").intValue(),field);
        assertEquals(single.required("rows").size()-cells.size(),measure.required("missing").intValue(),field);
      }
      ((ObjectNode)measure).putArray("distribution");
    }
    // Everything else, counts and anomalies included, is the same.
    assertEquals(new String(canonical(without(expected,"outcomeHash"))),new String(canonical(without(outcome,"outcomeHash"))));
  }

  @ParameterizedTest @ValueSource(strings={"keyed","nested","local-nested","open-local-nested"})
  void onlyAnActualLinkedKeyCollisionInvalidatesTheApproval(String name)throws Exception{
    var fixture=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve(name+".json")));
    var plan=CsvAgreementV3Test.plan(fixture);
    var asset=fixture.at("/candidate/asset");
    assertFalse(asset.has("version"));
    var labels=asset.required("rowGroups");
    var rows=parse(Files.readAllBytes(CsvAgreementV3Test.ROOT.resolve("lots/"+name+".json"))).required("rows");
    String field="keyed".equals(name)?"sede":"voce";
    var first=rows.get(0);
    var last=(ObjectNode)rows.get(rows.size()-1);
    assertNotEquals(first.required("id_sede"),last.required("id_sede"));
    assertNotEquals(first.required(field),last.required(field));
    // Restore the old collision without altering a file hash or the two record keys.
    last.set(field,first.required(field));
    var keys=plan.csvKeys(asset);
    for(int i=0;i<rows.size();i++)keys.add(i,rows.get(i),null,labels.get(i).textValue());
    var result=keys.finish();
    assertEquals("NODE_KEY_REPEATED",result.code());
    var failure=assertThrows(CsvKeys.Difference.class,()->result.verify(labels));
    assertTrue(LotFailure.of(failure).definitive());
  }

  @Test void generatedOutcomeMatchesOnboarding775()throws Exception{
    var random=new Random(775);
    var lot=approved().source.lot();
    var bundle=obj();
    bundle.set("scope",lot.required("scope"));
    bundle.set("bundleHash",lot.required("bundleHash"));
    bundle.putObject("model").set("revision",lot.required("revision"));
    bundle.putObject("source").put("mode","CSV");
    bundle.putArray("groups").addObject().put("id","all").putArray("key");
    bundle.putArray("obligations");
    var refs=new LotQuality.Evidence("trace","measure","duplicate","raw","distinct");
    for(String kind:List.of("baseline","title","cell","row")){
      var cases=switch(kind){
        case "title" -> List.of("Città","姓名","costo\u2003€","📦","Basic rate");
        case "cell" -> List.of("","\u2003","29/02/2023","1,50","007","a\nb","9".repeat(257));
        case "row" -> List.of("!COLUMN_COUNT","!HEADER_REPEATED","!IDENTICAL_COPY","!KEY_MISSING");
        default -> List.of("ordinary");
      };
      for(String sample:cases)for(boolean brief:List.of(false,true)){
        String field=kind.equals("title")?sample:"value";
        bundle.putArray("include").addObject().put("field",field);
        var measured=new LotQuality.Rows(bundle,lot,brief);
        int target=1+random.nextInt(5);
        var expected=new TreeMap<String,Integer>();
        int represented=0,observations=0;
        for(int i=0;i<7;i++){
          if(i==target && kind.equals("row")){
            measured.add(obj().put("excluded",sample));
            continue;
          }
          represented++;
          var row=obj().put("group","all");
          var cell=row.putArray("cells").addObject().put("field",field);
          String value=i==target && kind.equals("cell")?sample:"v"+(i%3);
          if(!CellWhitespace.trim(value).isEmpty()){
            cell.put("comparison",value).put("value",value);
            expected.merge(h(TextNode.valueOf(value)),1,Integer::sum);
            observations++;
          }
          measured.add(row);
        }
        var event=measured.finish(represented,h(arr()),refs,obj());
        assertEquals(h(without(event,"outcomeHash")),str(event,"outcomeHash"));
        assertEquals(lot,event.required("lot"));
        assertEquals("COMPLETE",str(event,"status"));
        assertEquals(7,event.required("rows").intValue());
        assertEquals(represented,event.required("represented").intValue());
        if(represented<7)assertEquals(arr().add(obj().put("reason",sample).put("count",1)),event.required("excluded"));
        var measure=event.at("/measures/0");
        assertEquals(field,str(measure,"field"));
        assertEquals(observations,measure.required("observations").intValue());
        assertEquals(represented-observations,measure.required("missing").intValue());
        assertEquals(expected.size(),measure.required("distinct").intValue());
        assertEquals(expected.size(),measure.at("/coverage/matched").intValue());
        assertEquals(observations,measure.at("/coverage/matchedRows").intValue());
        var distribution=arr();
        if(!brief)expected.forEach((hash,count)->distribution.addObject().put("bucketHash",hash).put("count",count));
        assertEquals(distribution,measure.required("distribution"));
        // wt-763 SourceApiService.checkRowMetadata still rejects this legitimate mapping title.
        assertEquals(field.equals("Basic rate"),str(measure,"field").matches("(?i)basic\\s+\\S.*"));
      }
    }
  }

  @Test void itemsAreHashedAsTheirJson(){
    var random=new Random(445);
    for(int size:new int[]{0,1,2,5000,20_000}){
      var items=new LotBulkItems();
      var sorted=new TreeMap<String,JsonNode>();
      while(items.size()<size){
        // Half of the ids begin with the same twelve bytes: the order is decided by the last ones.
        var id=random.nextBoolean()?new UUID(0x1234567890abcdefL,0xfedcba9800000000L|random.nextInt()&0xffffffffL)
            :new UUID(random.nextLong(),random.nextLong());
        var item=obj().put("handoffId",id.toString()).put("lineageId",new UUID(random.nextLong(),random.nextLong()).toString())
            .put("payloadHash",h(TextNode.valueOf("p"+items.size()))).put("sourceObjectId",h(TextNode.valueOf("s"+items.size())))
            .put("typeCode","TYPE_\u00e0\""+random.nextInt(3));
        if(sorted.putIfAbsent(id.toString(),item)==null)items.add(item);
      }
      assertEquals(h(JSON.valueToTree(sorted.values())),items.hash());
      if(size>0){
        items.add(sorted.firstEntry().getValue());
        assertThrows(IllegalArgumentException.class,items::hash);
      }
    }
  }

  private static LotBulkFile.Row row(int ordinal,int elements,int bytes){
    var list=new ArrayList<LotBulkFile.Element>();
    for(int i=0;i<elements;i++){
      var id=TextNode.valueOf(ordinal+"."+i);
      list.add(new LotBulkFile.Element(obj().put("handoffId",UUID.nameUUIDFromBytes(canonical(id)).toString())
          .put("lineageId",new UUID(0,i).toString()).put("payloadHash",h(id)).put("sourceObjectId",h(id)).put("typeCode","T"),
          ("\""+"x".repeat(bytes/elements)+"\"").getBytes(StandardCharsets.UTF_8)));
    }
    return new LotBulkFile.Row(ordinal,null,("{\"ordinal\":"+ordinal+"}").getBytes(StandardCharsets.UTF_8),list);
  }

  @Test void groupsKeepWholeRowsWithinBothLimits(){
    var rows=new ArrayList<LotBulkFile.Row>();
    for(int i=0;i<100;i++)rows.add(row(i,1+i%4,2000));
    for(var limits:List.of(new int[]{10,1_000_000},new int[]{5000,20_000})){
      var groups=groups(rows,limits[0],limits[1]);
      int next=0;
      for(var group:groups){
        var one=group.declared();
        assertEquals(next,one.required("firstRow").intValue());
        next=group.last()+1;
        assertTrue(group.elements()<=limits[0]);
        assertTrue(group.body("20000000-0000-4000-8000-000000000006",str(one,"itemsHash")).length<=limits[1]);
      }
      assertEquals(100,next);
    }
    // A row larger than the configured size, but not than the contract, travels alone.
    assertEquals(3,groups(List.of(row(0,4,100),row(1,4,50_000),row(2,4,100)),1000,20_000).size());
  }

  @Test void aRefusedGroupIsDividedUntilOneRow(){
    var group=groups(List.of(row(0,4,100),row(1,1,100),row(2,1,100),row(3,1,100)),1000,1_000_000).getFirst();
    var halves=group.halves();
    assertEquals(List.of(0,1),halves.stream().map(g->g.declared().required("firstRow").intValue()).toList());
    assertEquals(List.of(0,3),halves.stream().map(LotBulkGroup::last).toList());
    assertEquals(0,assertThrows(LotBulkGroup.TooLarge.class,halves.getFirst()::halves).row);
    assertEquals(7,assertThrows(LotBulkGroup.TooLarge.class,()->new LotBulkGroup().add(row(7,1,8_388_608))).row);
    assertThrows(LotBulkGroup.TooLarge.class,()->new LotBulkGroup().add(row(7,5001,8)));
  }

  @Test void everyErrorOfTheContractHasItsAction()throws Exception{
    int found=0;
    for(var e:JSON.readTree(Files.readAllBytes(CONTRACT.resolve("routes.json"))).required("errors")){
      if(e.required("status").isTextual())continue;
      for(var route:e.required("routes")){
        if(Arrays.stream(Route.values()).noneMatch(r->r.name().equals(route.textValue())))continue;
        var refused=LotBulkContract.refused(Route.valueOf(route.textValue()),e.required("status").intValue(),
            canonical(obj().set("code",e.required("code"))),null);
        assertEquals(str(e,"action"),refused.action.name(),e::toString);
        found++;
      }
    }
    assertTrue(found>20);
  }

  @ParameterizedTest @CsvSource(nullValues="-",value={"GROUP,500,-,RETRY_SAME","GROUP,502,-,RETRY_SAME","MANIFEST,503,-,RETRY_SAME",
      "ORIGINAL,504,-,RETRY_SAME","GROUP,429,-,RETRY_SAME","GROUP,408,-,RETRY_SAME","GROUP,413,-,SPLIT",
      "ORIGINAL,409,UNKNOWN_CODE,WAIT_RELEASE","ONBOARDING,409,UNKNOWN_CODE,WAIT_RELEASE","UDP,409,UNKNOWN_CODE,WAIT_RELEASE",
      "GROUP,404,-,WAIT_RELEASE","GROUP,409,UNKNOWN_CODE,WAIT_RELEASE","GROUP,418,-,WAIT_RELEASE","GROUP,503,UDP_LOT_CLOSED,RETRY_SAME"})
  void anyOtherErrorIsAWait(Route route,int status,String code,Action action){
    byte[] body=code==null?"<html>".getBytes(StandardCharsets.UTF_8):canonical(obj().put("code",code));
    var refused=LotBulkContract.refused(route,status,body,Duration.ofSeconds(3));
    assertEquals(action,refused.action);
    assertNotEquals(LotFailure.Reason.INVALID,refused.reason());
    assertEquals(Duration.ofSeconds(3),refused.after);
  }

  @Test void oversizedOriginalCannotBeSplit(){
    var refused=LotBulkContract.refused(Route.ORIGINAL,413,"<html>".getBytes(StandardCharsets.UTF_8),Duration.ofSeconds(3));
    assertEquals(Action.STOP,refused.action);
    assertEquals(LotFailure.Reason.INVALID,refused.reason());
    assertEquals(Duration.ofSeconds(3),refused.after);
  }

  @Test void outcomeRefusalAndMismatchedReceiptAreFinal(){
    for(var route:List.of(Route.UDP,Route.ONBOARDING)){
      assertEquals(Action.RETRY_SAME,LotBulkContract.action(route,503,null));
      var sent=LotBulkContract.outcome(route,canonical(obj()),h(obj()));
      var reply=obj().put("receiptRef","ack").put("duplicate",false).put("outcomeHash",h(arr()));
      var failure=assertThrows(RuntimeException.class,()->LotBulkContract.reply(sent,canonical(reply)));
      assertTrue(LotFailure.of(failure).definitive());
      assertEquals(Action.STOP,LotBulkContract.action(route,422,"LOT_OUTCOME_INVALID"));
      assertFalse(LotFailure.of(assertThrows(RuntimeException.class,()->LotBulkContract.reply(sent,new byte[0]))).definitive());
    }
  }

  @Test void onlyIncompleteAnswersAreAskedAgain()throws Exception{
    var a=approved();
    byte[] body=canonical(a.vector.at("/groups/0/body"));
    String hash=a.vector.at("/groups/0/body/itemsHash").textValue();
    var sent=LotBulkContract.group(a.source.lot(),hash,body);
    var good=obj().put("receiptRef","10000000-0000-4000-8000-000000000001").put("itemsHash",hash).put("received",a.vector.at("/groups/0/body/elements").size()).put("duplicate",false);
    good.putArray("rejected");
    assertEquals(good,LotBulkContract.reply(sent,canonical(good)));
    var element=a.vector.at("/groups/0/body/elements/0");
    var partial=good.deepCopy().put("received",good.path("received").asInt()-1);
    var refused=partial.withArray("rejected").addObject().put("handoffId",element.at("/item/handoffId").asText())
        .put("row",element.path("row").asInt()).put("code","UDP_LOT_INVALID");
    assertEquals(Action.RETRY_SAME,assertThrows(Refused.class,()->LotBulkContract.reply(sent,canonical(partial))).action);
    partial.put("rejectionPolicy","ouf.lot-quarantine.v1");
    assertEquals(partial,LotBulkContract.reply(sent,canonical(partial)));
    for(var bad:List.of(partial.deepCopy().put("other",true),partial.deepCopy().put("rejectionPolicy","unrecognized"),
        good.deepCopy().put("rejectionPolicy","ouf.lot-quarantine.v1")))
      assertThrows(Refused.class,()->LotBulkContract.reply(sent,canonical(bad)));
    for(var field:List.of("row","handoffId","code")){
      var bad=partial.deepCopy();
      var entry=bad.withObject("/rejected/0");
      if(field.equals("row"))entry.put(field,999);
      else entry.put(field,"invalid");
      assertThrows(RuntimeException.class,()->LotBulkContract.reply(sent,canonical(bad)));
    }
    var twice=partial.deepCopy().put("received",partial.path("received").asInt()-1);
    twice.withArray("rejected").add(refused);
    assertThrows(RuntimeException.class,()->LotBulkContract.reply(sent,canonical(twice)));
    assertThrows(RuntimeException.class,()->LotBulkContract.reply(sent,canonical(good.deepCopy().put("received",0))));
    for(var wrong:List.of(good.deepCopy().put("itemsHash",h(obj())),good.deepCopy().put("other",1)))
      assertThrows(Refused.class,()->LotBulkContract.reply(sent,canonical(wrong)));
    assertThrows(RuntimePorts.GatewayFailure.class,()->LotBulkContract.reply(sent,canonical(obj())));
    assertThrows(RuntimePorts.GatewayFailure.class,()->LotBulkContract.reply(sent,Arrays.copyOf(canonical(good),40)));
  }
}
