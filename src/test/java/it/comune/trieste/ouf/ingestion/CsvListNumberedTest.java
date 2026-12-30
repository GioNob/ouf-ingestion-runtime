package it.comune.trieste.ouf.ingestion;

import static it.comune.trieste.ouf.ingestion.LotJson.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

class CsvListNumberedTest {
  private static final String PLAN="/evidence/model/plan";
  private static final String RESOLUTION="/publication/extractionProfile/runtime/udp/resolution";

  static ObjectNode numbered(ObjectNode c){
    c.withObject(PLAN+"/groups/0").putArray("key");
    c.withObject("/mapping").set("groups",c.at(PLAN+"/groups"));
    c.withObject(PLAN+"/leaves/0/target").put("role","PROPERTY");
    c.withObject(RESOLUTION).remove(List.of("canonicalKeyProperty","matchProperty"));
    CsvColumnAccessTest.bind(c);
    return c;
  }

  private static ObjectNode ordinary(){
    return CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector("V3").required("revision2"));
  }

  private static MappingPlan install(ObjectNode c){
    CsvColumnAccessTest.bind(c);
    var archive=MappingAuthority.candidateArchive(c,MappingExchange.grant(c,"2030-01-01T00:00:00Z"));
    var plan=new MappingPlan(c.required("mapping"),archive,null,true,null,true);
    MappingInstallation.checkNative(c.required("publication"),plan);
    return plan;
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void fiveRowsIncludingThreeEqualOnesResumeAfterTwoDeliveries(boolean shortRow,@TempDir Path dir)throws Exception{
    var c=numbered(ordinary());
    var model=c.withObject("/evidence/model");
    var header=model.at("/source/projection/header");
    String first=header.get(0).asText(),second=header.get(1).asText();
    var input=new StringBuilder(first+";"+second+"\n");
    var asset=c.withObject("/asset");
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    var check=new CsvKeys(model.required("plan"),5,true);
    for(int i=0;i<5;i++){
      String value=i%2==0?"A":"B"+i;
      boolean broken=shortRow && i==1;
      var row=broken?obj().putNull(first).putNull(second):obj().put(first,value).put(second,"X");
      input.append(broken?"short":value+";X").append('\n');
      hashes.add(h(row));
      String label=broken?"!COLUMN_COUNT":str(c.at(PLAN+"/groups/0"),"id");
      groups.add(label);
      check.add(i,row,broken?label:null,label);
    }
    int entered=shortRow?4:5;
    var result=check.finish();
    result.verify(groups);
    assertEquals(entered,result.entered());
    assertEquals(0,Arrays.stream(result.labels()).filter("!IDENTICAL_COPY"::equals).count());
    var csv=approved(c,input.toString(),dir);
    var receiver=csv.new Lifecycle();
    csv.lifecycle=receiver;
    var worker=csv.worker(0);
    for(int n=0;n<80 && receiver.handoffs<2;n++)worker.poll();
    assertEquals(2,receiver.handoffs);
    var restarted=csv.worker(0);
    for(int n=0;n<80 && !receiver.state().has("finished");n++)restarted.poll();
    assertTrue(receiver.state().path("finished").asBoolean());
    if(shortRow)assertEquals("!COLUMN_COUNT",receiver.state().at("/rows/1/excluded").textValue());
    assertEquals(entered,receiver.handoffs);
    assertEquals(entered,receiver.outcome.required("represented").intValue());
    assertEquals(0,receiver.outcome.required("duplicateRows").intValue());
    assertTrue(receiver.attempts.values().stream().allMatch(n->n==1));
    var ordinals=new TreeSet<Integer>();
    for(var doc:receiver.effects.values())if(doc.has("item"))
      assertTrue(ordinals.add(doc.requiredAt("/payload/lotOccurrence/ordinal").intValue()));
    assertEquals(shortRow?Set.of(0,2,3,4):Set.of(0,1,2,3,4),ordinals);
  }

  private static CsvDispatchTest approved(ObjectNode c,String input,Path dir)throws Exception{
    var model=c.withObject("/evidence/model");
    byte[] bytes=input.getBytes(StandardCharsets.UTF_8);
    String hash=digest(bytes);
    var asset=c.withObject("/asset").put("fileHash",hash);
    model.withObject("/source/observed").put("fileHash",hash).put("rowCount",asset.required("rowGroups").size());
    model.withObject("/evidence/0").put("detail",hash);
    model.withObject("/result/binding").put("profileHash",h(model.required("source")));
    var runtime=c.withObject("/publication/extractionProfile/runtime").put("contentHash",hash);
    runtime.withObject("/execution").put("expectedSize",bytes.length);
    CsvColumnAccessTest.bind(c);
    var csv=new CsvDispatchTest();
    csv.dir=dir;
    csv.setupCandidate(c,bytes);
    return csv;
  }

  /** The labels are written by hand, as Onboarding approves them. Only the two rows that contradict each other wait. */
  @Test void rowsThatShareALinkedObjectAreDelivered(@TempDir Path dir)throws Exception{
    var c=numbered(CsvRepeatedPropertyTest.sample("urn:test:city","urn:test:name","V3"));
    var plan=c.withObject(PLAN);
    plan.withArray("/nodes/0/path/0/key").add(plan.at("/leaves/0/field"));
    c.withObject("/mapping/projections/1").put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    CsvRepeatedPropertyTest.compile(c);
    var header=CsvKeys.names(c.at("/evidence/model/source/projection/header"));
    var input=new StringBuilder(String.join(";",header)+"\n");
    var asset=c.withObject("/asset");
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    String group=str(plan.at("/groups/0"),"id");
    for(var line:List.of("A;X;1","A;Y;1","B;X;2","B;X;3","C;X;")){
      input.append(line).append('\n');
      var cells=line.split(";",-1);
      var row=obj();
      for(int i=0;i<cells.length;i++)row.put(header.get(i),cells[i].isEmpty()?null:cells[i]);
      hashes.add(h(row));
      groups.add(line.startsWith("B")?"!KEY_REPEATED":group);
    }
    var csv=approved(c,input.toString(),dir);
    var receiver=csv.new Lifecycle();
    csv.lifecycle=receiver;
    var worker=csv.worker(0);
    worker.poll();
    for(int n=0;n<80 && !receiver.state().has("finished");n++)worker.poll();
    assertTrue(receiver.state().path("finished").asBoolean());
    // Each row that enters delivers itself and the object that it names.
    var ordinals=new ArrayList<Integer>();
    for(var doc:receiver.effects.values())if(doc.has("item"))
      ordinals.add(doc.requiredAt("/payload/lotOccurrence/ordinal").intValue());
    Collections.sort(ordinals);
    assertEquals(List.of(0,0,1,1,4,4),ordinals);
    assertEquals(3,receiver.outcome.required("represented").intValue());
    assertEquals("!KEY_REPEATED",receiver.state().at("/rows/2/excluded").textValue());
    assertEquals("!KEY_REPEATED",receiver.state().at("/rows/3/excluded").textValue());
  }

  /** Half of the objects are contradicted by their last row, and every object is named by many rows. */
  @Test void hundredThousandRowsWithLinkedObjects()throws Exception{
    int count=100_000,objects=25_000;
    var plan=parse(Files.readAllBytes(Path.of("contracts/ouf.csv-linked-rows.v1/vectors.json"))).at("/plans/two-links");
    assertTimeout(Duration.ofSeconds(20),()->{
      var keys=new CsvKeys(plan,count,true);
      for(int i=0;i<count;i++){
        int k=i%objects;
        String value=i>=count-objects && k%2==0?"other":"same";
        keys.add(i,obj().put("R","row "+i).put("K","A"+k).put("V",value).put("J","B"+k).put("U","same"),null,null);
      }
      var result=keys.finish();
      assertNull(result.code());
      assertEquals(count/2,result.entered());
    });
  }

  /** UDP takes away the outer spaces before it transforms a cell, and refuses the row if the value is another one. */
  @ParameterizedTest @ValueSource(strings={"a b "," a b","a b"})
  void outerSpacesAreNotPartOfATransformedValue(String text){
    var c=numbered(ordinary());
    c.withObject(PLAN+"/leaves/1").putArray("transformations").add("UPPER_ASCII_V1");
    var plan=install(c);
    var header=c.at("/evidence/model/source/projection/header");
    var row=new LotCells(plan,Map.of()).read(canonical(obj().put(header.get(0).asText(),"1").put(header.get(1).asText(),text)));
    assertEquals("A B",row.at("/cells/1/value").textValue());
  }

  @Test void resolutionMatchesTheKindOfPlan(){
    var keyed=ordinary();
    install(keyed);
    var numbered=numbered(ordinary());
    install(numbered);
    for(var extra:List.of(List.of("canonicalKeyProperty"),List.of("matchProperty"),
        List.of("canonicalKeyProperty","matchProperty"))){
      var bad=numbered.deepCopy();
      for(String k:extra)bad.withObject(RESOLUTION).set(k,keyed.at(RESOLUTION).required(k));
      assertThrows(IllegalArgumentException.class,()->install(bad));
    }
    keyed.withObject(RESOLUTION).remove(List.of("canonicalKeyProperty","matchProperty"));
    assertThrows(IllegalArgumentException.class,()->install(keyed));
  }

  @ParameterizedTest @ValueSource(strings={"mixed","IDENTITY","LOCAL_KEY","recordGroup","noProperty"})
  void refusedBeforeDelivery(String kind){
    var c=numbered(CsvColumnAccessTest.linked(true,true,true));
    var plan=c.withObject(PLAN);
    String expected="CSV_ROW_NUMBER_USAGE";
    switch(kind){
      case "mixed" -> {
        var other=plan.withObject("/groups/0").deepCopy().put("id","another");
        other.set("key",ordinary().at(PLAN+"/groups/0/key"));
        plan.withArray("groups").add(other);
        expected="CSV_ROW_NUMBER_MIXED";
      }
      case "recordGroup" -> plan.withObject("/nodes/0/path/0").put("recordGroup",str(plan.at("/groups/0"),"id"));
      case "noProperty" -> {
        plan.withObject("/leaves/0/target").set("node",plan.at("/nodes/0/id"));
        expected="CSV_RECORD_PROPERTY_REQUIRED";
      }
      default -> plan.withObject("/leaves/0/target").put("role",kind);
    }
    var error=assertThrows(CsvLocalKey.Refusal.class,()->install(c));
    assertEquals(expected,error.getMessage());
    assertEquals(expected,MappingApi.versioned(error).getBody().get("code"));
  }

  @Test void onlyIncludedCsvGroupsCount(){
    var model=numbered(ordinary()).withObject("/evidence/model");
    var group=model.withObject("/plan/groups/0");
    var other=group.deepCopy().put("id","other").put("action","EXCLUDE");
    other.set("key",ordinary().at(PLAN+"/groups/0/key"));
    model.withArray("/plan/groups").add(other);
    assertTrue(CsvKeyPlan.numbered(model));
    other.put("action","INCLUDE").putArray("key");
    assertTrue(CsvKeyPlan.numbered(model));
    model.withObject("/source").put("mode","SCHEMA");
    assertFalse(CsvKeyPlan.numbered(model));
    model.withObject("/source").put("mode","CSV");
    group.put("action","EXCLUDE");
    other.put("action","EXCLUDE");
    assertFalse(CsvKeyPlan.numbered(model));
  }

  @ParameterizedTest @CsvSource({
      "true, true, true, OPEN",
      "false,true, true, RESTRICTED",
      "true, false,true, RESTRICTED",
      "true, true, false,RESTRICTED"})
  void publicLinksNeedPublicRowAndLinkedColumnAndConsent(boolean row,boolean linked,boolean choice,String label){
    var c=numbered(CsvColumnAccessTest.linked(row,linked,choice));
    var policy=c.withObject("/publication/dataAccessPolicies/2");
    assertEquals(label,str(policy,"label"));
    install(c);
    policy.put("label",label.equals("OPEN")?"RESTRICTED":"OPEN");
    assertThrows(IllegalArgumentException.class,()->install(c));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void publicRowAndPublicLinkedColumnStillRequireAnOpenLinkKey(boolean openKey){
    var c=numbered(CsvRepeatedPropertyTest.sample("urn:test:city","urn:test:name","V3"));
    c.withObject("/mapping").put("openLinksV1",true);
    c.withObject("/evidence/thsApproval").put("openLinksV1",true);
    var plan=c.withObject(PLAN);
    // Both ends have a public description. The other column of the row supplies the link key.
    for(int i=openKey?0:1;i<3;i++){
      plan.withObject("/leaves/"+i).put("dataAccessLabel","OPEN").put("accessReason","Apertura esplicita in THS.");
      if(i<2){
        c.withObject("/publication/dataAccessPolicies/"+i).put("label","OPEN");
        c.withObject("/publication/extractionProfile/runtime/udp/materialization/properties/"+i).put("accessLabel","OPEN");
      }
    }
    plan.withArray("/nodes/0/path/0/key").add(plan.at("/leaves/0/field"));
    c.withObject("/mapping/projections/1").put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    var policy=c.withObject("/publication/dataAccessPolicies/2");
    policy.put("label",openKey?"OPEN":"RESTRICTED");
    CsvRepeatedPropertyTest.compile(c);
    policy.put("label",openKey?"RESTRICTED":"OPEN");
    assertThrows(IllegalArgumentException.class,()->CsvRepeatedPropertyTest.compile(c));
  }

  /** Shared with Onboarding: the label given here to every row must be the one that was approved. */
  @TestFactory List<DynamicTest> linkedRowsOfTheSharedTable()throws Exception{
    byte[] bytes=Files.readAllBytes(Path.of("contracts/ouf.csv-linked-rows.v1/vectors.json"));
    assertEquals("sha256:4d9d2310db5371f2609a4bd758c6d48e8ebc59961ad4dd17a3dc51fee55b106c",digest(bytes));
    var doc=parse(bytes);
    var tests=new ArrayList<DynamicTest>();
    for(var c:doc.required("cases"))for(boolean reverse:List.of(false,true))
      tests.add(DynamicTest.dynamicTest(str(c,"id")+(reverse?" reversed":""),()->linkedRows(doc,c,reverse)));
    return tests;
  }

  private static void linkedRows(JsonNode doc,JsonNode c,boolean reverse){
    var header=doc.at("/conventions/header");
    var rows=c.required("rows");
    var labels=c.at("/expect/labels");
    var check=new CsvKeys(doc.required("plans").required(str(c,"plan")),rows.size(),false);
    for(int n=0;n<rows.size();n++){
      int i=reverse?rows.size()-1-n:n;
      boolean broken=has(c.path("unreadable"),IntNode.valueOf(i));
      var row=obj();
      for(int j=0;j<header.size();j++)row.put(header.get(j).asText(),broken?null:rows.get(i).path(j).asText(null));
      check.add(i,row,broken?"!COLUMN_COUNT":null,labels.get(i).textValue());
    }
    var result=check.finish();
    assertEquals(labels,JSON.valueToTree(result.labels()));
    assertEquals(c.at("/expect/issues"),JSON.valueToTree(result.issues()));
  }

  private static long measure(ObjectNode plan,int count){
    String field=str(plan.at("/leaves/0"),"field");
    String other=str(plan.at("/leaves/1"),"field");
    long start=System.nanoTime();
    var keys=new CsvKeys(plan,count,false);
    for(int i=0;i<count;i++)keys.add(i,obj().put(field,Integer.toString(i)).put(other,"X"),null,null);
    var result=keys.finish();
    long elapsed=System.nanoTime()-start;
    assertNull(result.code());
    assertEquals(count,result.entered());
    return elapsed;
  }

  @Test void hundredThousandRowsWithoutAKey(){
    var keyed=ordinary().withObject(PLAN);
    var numbered=numbered(ordinary()).withObject(PLAN);
    measure(keyed,10_000);
    measure(numbered,10_000);
    long[] with=new long[3],without=new long[3];
    for(int i=0;i<3;i++){
      if(i%2==0)without[i]=measure(numbered,100_000);
      with[i]=measure(keyed,100_000);
      if(i%2!=0)without[i]=measure(numbered,100_000);
    }
    Arrays.sort(with);
    Arrays.sort(without);
    System.out.printf("CsvKeys 100000 median ns: numbered=%d keyed=%d%n",without[1],with[1]);
    // A shared runner is noisy: this only catches a cost that grows with the rows already read.
    assertTrue(without[1]<=3*with[1],()->without[1]+" ns contro "+with[1]);
  }
}
